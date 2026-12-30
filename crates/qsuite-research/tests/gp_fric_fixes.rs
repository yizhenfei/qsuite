#![expect(
    clippy::float_arithmetic,
    reason = "synthetic RankIC and fitness test fixtures use floating-point arithmetic"
)]

use qsuite_core::MarketDomain;
use qsuite_eval::{
    ConstraintStats, EvalSummaryConfig, ExecPriceMode, FactorEvalReport, FactorFingerprint,
    IcSummary, NeutralizeMode, PortfolioMetrics, SignalHealthSummary,
};
use qsuite_factor_service::{
    ArenaRejectionOrigin, ArenaRejectionQuery, CreateFactorCmd, CreateGpMiningRunInput,
    CreateMiningArenaInput, DuplicatePolicy, EvalReportPayload, FactorCreateOrigin,
    FactorDefinition, FactorService, MinedFactorSource, MiningArenaFactorStatus,
    PreparedRawFingerprint, SaveMinedFactorCmd,
};
use qsuite_factor_types::eval::ResearchMetrics;
use qsuite_factor_types::gate::{DedupGateConfig, WindowProbeConfig};
use qsuite_factor_types::gp::{
    GpEliteOutcome, GpEvolutionConfig, GpFastMetrics, GpMineConfig, GpSeedConfig, GpSeedMode,
    GpSeedSource,
};
use qsuite_research::gp::{GpRunOutcome, compute_split_dates, execute_gp_run};
use qsuite_storage::blobs::blob_path;
use qsuite_worker_proto::{
    BlobAttachmentBuilder, CandidateEvaluation, ComputeRequest, ComputeResponse, ContextMeta,
    CurateScreenOutput, DataEnginePerf, EvalBatchPerf, EvalCandidateResult, EvalCandidatesOutput,
    EvalGpBatchItemResult, EvalGpBatchOutput, ExactDedupBatch, ExactDedupOutput,
    FingerprintEncoding, KernelBackend, ProtoError, QualityFailure, QualityVerdict,
    WireFingerprint,
};
use rusqlite::params;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tempfile::tempdir;

fn rich_report(expr_hash: &str, end_date: &str, rank_ic_mean: f64, ir: f64) -> FactorEvalReport {
    let start = "2020-01-01".parse().unwrap();
    let end = end_date.parse().unwrap();
    let ic = IcSummary {
        periods: 200,
        mean: Some(rank_ic_mean),
        std: Some(0.05),
        ir: Some(rank_ic_mean / 0.05),
        annualized_ir: Some(ir),
        t_stat: Some(4.0 * rank_ic_mean.signum()),
        win_rate: Some(0.65),
    };
    FactorEvalReport {
        scope_coverage: None,
        research: Some(ResearchMetrics {
            corr_vol: Some(-0.18),
            corr_size: Some(0.11),
            corr_liq: Some(-0.07),
            top5_ann_excess_5d: Some(0.24),
            rank_autocorr_1d: Some(0.75),
            ..Default::default()
        }),
        expr_hash: expr_hash.to_owned(),
        eval_config_hash: "gp-fric-eval".into(),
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
            ir: Some(1.65),
            max_drawdown: 0.05,
            max_dd_days: 5,
            calmar: Some(3.0),
            win_days_ratio: 0.6,
            fitness: Some(2.5),
            avg_long_count: 50.0,
            avg_pool_count: 100.0,
            one_sided_turnover: Some(0.22),
            two_sided_turnover: Some(0.44),
            margin_bps: Some(14.5),
        },
        constraints: ConstraintStats::default(),
        monthly_breakdown: Vec::new(),
        yearly_breakdown: Vec::new(),
        quantiles: None,
        daily: Vec::new(),
        ic_series: Vec::new(),
    }
}

const FRIC_TRAIN_FP: &str = "gp-fric-train-fp";

fn fric_fp(tag: &str) -> FactorFingerprint {
    FactorFingerprint {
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
    }
}

fn seed_training_cache(svc: &FactorService, arena_id: i64, cfg: &GpMineConfig) {
    let split = compute_split_dates("2020-01-01", "2024-12-31", cfg.split.evo_train_ratio).unwrap();
    let fp = FactorFingerprint {
        start_date: split.train_start,
        end_date: split.train_end,
        ..fric_fp(FRIC_TRAIN_FP)
    };
    let rows: Vec<_> = svc
        .accepted_factor_ids_in_arena(arena_id)
        .unwrap()
        .into_iter()
        .map(|id| (id, &fp))
        .collect();
    svc.evals().upsert_fingerprints(&rows).unwrap();
}

fn wire_fp(tag: &str, blobs_dir: &Path, builder: &mut BlobAttachmentBuilder) -> WireFingerprint {
    let fp = fric_fp(tag);
    let sha = FactorService::prepare_fingerprint_blob_in(blobs_dir, &fp).unwrap();
    let bytes = std::fs::read(blob_path(blobs_dir, &sha).unwrap()).unwrap();
    let data = builder.attach_bytes(&sha, &bytes).unwrap();
    WireFingerprint {
        fp_config_hash: tag.to_owned(),
        data_latest_date: "2024-12-31".parse().unwrap(),
        start_date: "2020-01-01".parse().unwrap(),
        end_date: "2024-12-31".parse().unwrap(),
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

fn seed_accepted_factor(
    svc: &FactorService,
    arena_id: i64,
    blobs_dir: &Path,
    name: &str,
    expr_toml: &str,
) -> i64 {
    let checked = qsuite_factor::compile_expr(MarketDomain::CnA, expr_toml).unwrap();
    let report = rich_report(&checked.expr_hash, "2024-12-31", 0.05, 2.0);
    let fp = fric_fp("gp-fric-fp");
    let sha = FactorService::prepare_fingerprint_blob_in(blobs_dir, &fp).unwrap();
    let prepared_fp = PreparedRawFingerprint {
        factor_id: 0,
        fp_config_hash: "gp-fric-fp",
        data_latest_date: "2024-12-31",
        start_date: "2020-01-01",
        end_date: "2024-12-31",
        universe: "all-stock",
        neutralize: "sector",
        sample_days: 4,
        security_count: 4,
        coverage_ratio: 1.0,
        blob_sha256: &sha,
    };
    svc.write_tx(|tx| {
        let saved = FactorService::save_mined_factor_in(
            tx,
            SaveMinedFactorCmd {
                arena_id,
                job_id: None,
                factor: CreateFactorCmd {
                    market: MarketDomain::CnA,
                    name: Some(name),
                    description: None,
                    definition: FactorDefinition::Expr {
                        checked: &checked,
                        parents: &[],
                    },
                    origin: FactorCreateOrigin::Mined {
                        source: MinedFactorSource::Llm,
                        source_model: Some("test"),
                        arena_id,
                    },
                    on_duplicate: DuplicatePolicy::ReuseOriented,
                },
                eval: EvalReportPayload::CrossSectional(&report),
                fingerprint: Some(&prepared_fp),
                status: MiningArenaFactorStatus::Accepted,
                status_note: None,
            },
        )?;
        Ok(saved.factor.id)
    })
    .unwrap()
}

#[test]
fn gp_exact_dedup_adapts_warmup_to_250d_history_and_isolates_corrupt_history_and_bad_candidate() {
    let dir = tempdir().unwrap();
    let svc = FactorService::open_pool_default(dir.path().join("qsuite.db")).unwrap();
    let blobs_dir = svc.blobs_dir();
    let arena = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "gp-warmup-arena",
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

    let fid_200 = seed_accepted_factor(
        &svc,
        arena.id,
        &blobs_dir,
        "hist_200d",
        "[steps]\noutput = 'cs_rank(ts_mean(close, 200))'",
    );
    let fid_250 = seed_accepted_factor(
        &svc,
        arena.id,
        &blobs_dir,
        "hist_250d",
        "[steps]\noutput = 'cs_rank(ts_mean(close, 250))'",
    );
    let fid_corrupt = seed_accepted_factor(
        &svc,
        arena.id,
        &blobs_dir,
        "hist_corrupt",
        "[steps]\noutput = 'cs_rank(ts_mean(volume, 20))'",
    );
    // Corrupt stored expr_toml to simulate an over-limit/broken historical factor in DB.
    svc.write_tx(|tx| {
        tx.execute(
            "UPDATE factors SET expr_toml = ?1 WHERE id = ?2",
            params![
                "[steps]\noutput = 'cs_rank(ts_mean(close, 999))'",
                fid_corrupt
            ],
        )?;
        Ok(())
    })
    .unwrap();

    let mut cfg = GpMineConfig {
        name: "gp_warmup_isolation".into(),
        seed: GpSeedConfig {
            mode: GpSeedMode::Random,
            source: GpSeedSource::ArenaAccepted,
            ..Default::default()
        },
        evolution: GpEvolutionConfig {
            population_size: 12,
            generations: 1,
            rng_seed: 31,
            elitism_count: 2,
            tournament_size: 2,
            max_accepted: 5,
            ..Default::default()
        },
        window_probe: WindowProbeConfig {
            enabled: false,
            ..WindowProbeConfig::default_gp()
        },
        dedup_gate: DedupGateConfig {
            max_abs_rank_corr: 0.70,
            coarse_margin: 0.15,
            ..Default::default()
        },
        ..Default::default()
    };
    cfg.space.window_grid = vec![5, 10, 20];

    struct WarmupIsolationBackend {
        blobs_dir: PathBuf,
        suspect_hist_ids: Vec<i64>,
        exact_batches: Vec<ExactDedupBatch>,
        fail_candidate_pos: Option<usize>,
        seq: AtomicUsize,
    }
    impl KernelBackend for WarmupIsolationBackend {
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
                                    ic_periods: 180,
                                    rank_ic_mean: Some(0.05),
                                    rank_ic_std: Some(0.05),
                                    rank_ic_ann_ir: Some(1.5 + (k % 5) as f64 * 0.2),
                                    pos_subperiod_ratio: 0.75,
                                    rank_autocorr_1d: Some(0.7),
                                    viable: true,
                                }),
                                fingerprint: batch.fp.as_ref().map(|_| WireFingerprint {
                                    start_date: batch.eval.start.to_string(),
                                    end_date: batch.eval.end.unwrap().to_string(),
                                    ..wire_fp(FRIC_TRAIN_FP, &self.blobs_dir, &mut builder)
                                }),
                            }
                        })
                        .collect();
                    Ok(ComputeResponse::GpBatchEvaluated(EvalGpBatchOutput {
                        meta: ContextMeta {
                            warmup_days: batch.warmup_days,
                            fp_config_hash: FRIC_TRAIN_FP.into(),
                            panel_scope: "fric_scope".into(),
                            expected_dims: (4, 4),
                        },
                        items,
                        perf: DataEnginePerf::default(),
                        batch: EvalBatchPerf::default(),
                        blobs: builder.into_bytes(),
                    }))
                }
                ComputeRequest::EvalCandidates(batch) => {
                    let mut builder = BlobAttachmentBuilder::new();
                    let items = batch
                        .items
                        .into_iter()
                        .map(|item| {
                            let checked =
                                qsuite_factor::compile_expr(MarketDomain::CnA, &item.expr_toml)
                                    .unwrap();
                            let report = rich_report(&checked.expr_hash, "2024-12-31", 0.05, 2.2);
                            EvalCandidateResult {
                                key_id: item.key_id,
                                expr_toml: item.expr_toml,
                                unflipped_toml: None,
                                raw_rank_ic_mean: Some(0.05),
                                evaluation: Ok(Some(CandidateEvaluation {
                                    report,
                                    verdict: QualityVerdict {
                                        passed: true,
                                        coverage_ratio: 0.9,
                                        positive_period_ratio: 0.8,
                                        positive_month_ratio: None,
                                        max_single_month_pnl_share: None,
                                        max_single_period_share: 0.2,
                                        failures: Vec::new(),
                                    },
                                    health: SignalHealthSummary {
                                        valid_days: 200,
                                        coverage_ratio: 0.9,
                                        max_tie_ratio: 0.05,
                                        rank_autocorr_1d: Some(0.75),
                                        max_pos_rank_ic: 0.06,
                                        max_pos_rank_ic_t_stat: 4.0,
                                        max_abs_rank_ic: 0.06,
                                        max_abs_rank_ic_t_stat: 4.0,
                                    },
                                    universe_avg: 100.0,
                                    fingerprint: Some(wire_fp(
                                        "gp-fric-fp",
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
                            fp_config_hash: "gp-fric-fp".into(),
                            panel_scope: "fric_scope".into(),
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
                    let matches = batch
                        .candidates
                        .iter()
                        .enumerate()
                        .map(|(i, _)| {
                            let mut row: Vec<qsuite_worker_proto::CoarseMatchWire> = self
                                .suspect_hist_ids
                                .iter()
                                .filter(|&&id| {
                                    batch.added_reps.iter().any(|rep| rep.factor_id == id)
                                })
                                .map(|&id| qsuite_worker_proto::CoarseMatchWire {
                                    id,
                                    approx_abs_corr: 0.65,
                                    approx_corr: 0.65,
                                })
                                .collect();
                            if batch.include_intra_candidates && i == 1 {
                                row.push(qsuite_worker_proto::CoarseMatchWire {
                                    id: -1,
                                    approx_abs_corr: 0.65,
                                    approx_corr: 0.65,
                                });
                            }
                            row
                        })
                        .collect();
                    Ok(ComputeResponse::CurationScreened(
                        CurateScreenOutput::Screened {
                            comparisons: (batch.candidates.len() * batch.representative_count)
                                as u64,
                            matches,
                        },
                    ))
                }
                ComputeRequest::ExactDedup(batch) => {
                    self.exact_batches.push(batch.clone());
                    if let Some(bad_pos) = self.fail_candidate_pos
                        && batch.candidates.iter().any(|c| c.candidate_pos == bad_pos)
                    {
                        return Err(ProtoError::Config(format!(
                            "simulated candidate {bad_pos} eval failure"
                        )));
                    }
                    let historical_conflicts_by_pos: BTreeMap<usize, Vec<(i64, f64)>> = batch
                        .candidates
                        .iter()
                        .map(|c| (c.candidate_pos, Vec::new()))
                        .collect();
                    let intra_round_corrs = batch
                        .intra_round_pairs
                        .iter()
                        .map(|&(a, b)| (a, b, 0.10))
                        .collect();
                    Ok(ComputeResponse::DedupCompleted(ExactDedupOutput {
                        historical_conflicts_by_pos,
                        intra_round_corrs,
                        ..Default::default()
                    }))
                }
                _ => Err(ProtoError::Invalid("unexpected request")),
            }
        }
    }

    // Scenario A: 200d + 250d + corrupt historical factor -> warmup_days >= 250, corrupt skipped,
    // valid elites accepted!
    seed_training_cache(&svc, arena.id, &cfg);
    let run_a = svc
        .create_gp_mining_run(CreateGpMiningRunInput {
            mining_arena_id: arena.id,
            name: "gp_warmup_ok",
            config: &cfg,
            submitted_by: None,
        })
        .unwrap();
    let mut backend_a = WarmupIsolationBackend {
        blobs_dir: blobs_dir.clone(),
        suspect_hist_ids: vec![fid_200, fid_250, fid_corrupt],
        exact_batches: Vec::new(),
        fail_candidate_pos: None,
        seq: AtomicUsize::new(0),
    };
    let stop = AtomicBool::new(false);
    let pause = AtomicBool::new(false);
    let out_a = execute_gp_run(
        &svc,
        run_a.task_id,
        &mut backend_a,
        &blobs_dir,
        None,
        &stop,
        &pause,
        |_| Ok(()),
        None,
    )
    .unwrap();
    assert_eq!(out_a, GpRunOutcome::Completed);
    assert_eq!(backend_a.exact_batches.len(), 1);
    let sent = &backend_a.exact_batches[0];
    assert!(
        sent.warmup_days >= 250,
        "ExactDedupBatch.warmup_days must adapt to >= 250d, got {}",
        sent.warmup_days
    );
    let sent_hist_ids: Vec<i64> = sent.historical_factors.iter().map(|(id, _)| *id).collect();
    assert!(sent_hist_ids.contains(&fid_200));
    assert!(sent_hist_ids.contains(&fid_250));
    assert!(
        !sent_hist_ids.contains(&fid_corrupt),
        "corrupt historical factor must be skipped before ExactDedup"
    );
    let detail_a = svc
        .get_gp_mining_run_detail(run_a.task_id, Some(arena.id))
        .unwrap();
    let accepted_a = detail_a
        .elites
        .iter()
        .filter(|e| e.outcome == GpEliteOutcome::Accepted)
        .count();
    assert!(
        accepted_a > 0,
        "valid elites must be accepted: {:?}",
        detail_a.elites
    );

    // Scenario B: One candidate fails inside ExactDedup -> isolated as EvalFailed, remaining valid
    // elites still succeed and get accepted!
    let mut cfg_b = cfg.clone();
    cfg_b.evolution.rng_seed = 99;
    seed_training_cache(&svc, arena.id, &cfg_b);
    let run_b = svc
        .create_gp_mining_run(CreateGpMiningRunInput {
            mining_arena_id: arena.id,
            name: "gp_candidate_isolation",
            config: &cfg_b,
            submitted_by: None,
        })
        .unwrap();
    let mut backend_b = WarmupIsolationBackend {
        blobs_dir: blobs_dir.clone(),
        suspect_hist_ids: vec![fid_200, fid_250, fid_corrupt],
        exact_batches: Vec::new(),
        fail_candidate_pos: Some(0),
        seq: AtomicUsize::new(0),
    };
    let out_b = execute_gp_run(
        &svc,
        run_b.task_id,
        &mut backend_b,
        &blobs_dir,
        None,
        &stop,
        &pause,
        |_| Ok(()),
        None,
    )
    .unwrap();
    assert_eq!(out_b, GpRunOutcome::Completed);
    let detail_b = svc
        .get_gp_mining_run_detail(run_b.task_id, Some(arena.id))
        .unwrap();
    let failed_b: Vec<_> = detail_b
        .elites
        .iter()
        .filter(|e| e.outcome == GpEliteOutcome::EvalFailed)
        .collect();
    let accepted_b = detail_b
        .elites
        .iter()
        .filter(|e| e.outcome == GpEliteOutcome::Accepted)
        .count();
    assert_eq!(failed_b.len(), 1, "only bad candidate pos=0 should fail");
    assert!(
        failed_b[0].diagnostic_json.contains("exact_dedup"),
        "expected exact_dedup stage diagnostic: {}",
        failed_b[0].diagnostic_json
    );
    assert!(
        accepted_b > 0,
        "other valid elites must still be accepted despite one failing candidate"
    );
}

#[test]
fn gp_short_circuits_negative_gate1_window_probe_and_populates_rejection_summary_fields() {
    let dir = tempdir().unwrap();
    let svc = FactorService::open_pool_default(dir.path().join("qsuite.db")).unwrap();
    let blobs_dir = svc.blobs_dir();
    let arena = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "gp-probe-summary-arena",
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

    let fid_hist = seed_accepted_factor(
        &svc,
        arena.id,
        &blobs_dir,
        "hist_ref",
        "[steps]\noutput = 'cs_rank(ts_mean(close, 250))'",
    );

    let mut cfg = GpMineConfig {
        name: "gp_probe_and_reject_summary".into(),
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
            rng_seed: 42,
            elitism_count: 2,
            tournament_size: 2,
            max_accepted: 5,
            ..Default::default()
        },
        window_probe: WindowProbeConfig {
            enabled: true,
            grid: vec![5, 10, 20, 40],
            require_neighbor_support: true,
        },
        dedup_gate: DedupGateConfig {
            max_abs_rank_corr: 0.70,
            coarse_margin: 0.15,
            ..Default::default()
        },
        ..Default::default()
    };
    cfg.quality_gate.auto_flip_sign = false;
    cfg.quality_gate.min_rank_ic_mean = 0.03;

    struct ProbeAndSummaryBackend {
        blobs_dir: PathBuf,
        hist_fid: i64,
        probe_item_count: usize,
        seq: AtomicUsize,
    }
    impl KernelBackend for ProbeAndSummaryBackend {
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
                                    ic_periods: 180,
                                    rank_ic_mean: Some(0.05),
                                    rank_ic_std: Some(0.05),
                                    rank_ic_ann_ir: Some(2.0 + (k % 5) as f64 * 0.1),
                                    pos_subperiod_ratio: 0.8,
                                    rank_autocorr_1d: Some(0.75),
                                    viable: true,
                                }),
                                fingerprint: batch.fp.as_ref().map(|_| WireFingerprint {
                                    start_date: batch.eval.start.to_string(),
                                    end_date: batch.eval.end.unwrap().to_string(),
                                    ..wire_fp(FRIC_TRAIN_FP, &self.blobs_dir, &mut builder)
                                }),
                            }
                        })
                        .collect();
                    Ok(ComputeResponse::GpBatchEvaluated(EvalGpBatchOutput {
                        meta: ContextMeta {
                            warmup_days: batch.warmup_days,
                            fp_config_hash: FRIC_TRAIN_FP.into(),
                            panel_scope: "probe_sum_scope".into(),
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
                        self.probe_item_count += batch.items.len();
                    }
                    let mut builder = BlobAttachmentBuilder::new();
                    let items = batch
                        .items
                        .into_iter()
                        .enumerate()
                        .map(|(idx, item)| {
                            let checked =
                                qsuite_factor::compile_expr(MarketDomain::CnA, &item.expr_toml)
                                    .unwrap();
                            // In initial Gate 1 batch:
                            //   idx == 0: negative IC (-0.05) -> gate1_failed -> MUST emit 0 probes!
                            //   idx == 1: positive near-miss (+0.022) -> gate1_failed -> probes fail -> WindowProbeFailed!
                            //   idx >= 2: passes Gate 1 -> goes to Gate 2 -> rejected as TooCorrelated!
                            let (ic_mean, ir, passed, failures) = if batch.probe {
                                (0.01, 0.5, false, vec![QualityFailure::LowRankIcIr])
                            } else if idx == 0 {
                                (-0.05, -2.5, false, vec![QualityFailure::WeakRankIc])
                            } else if idx == 1 {
                                (0.022, 1.1, false, vec![QualityFailure::LowRankIcIr])
                            } else {
                                (0.05, 2.5, true, Vec::new())
                            };
                            let report = rich_report(&checked.expr_hash, "2024-12-31", ic_mean, ir);
                            EvalCandidateResult {
                                key_id: item.key_id,
                                expr_toml: item.expr_toml,
                                unflipped_toml: None,
                                raw_rank_ic_mean: Some(ic_mean),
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
                                        valid_days: 200,
                                        coverage_ratio: 0.9,
                                        max_tie_ratio: 0.05,
                                        rank_autocorr_1d: Some(0.75),
                                        max_pos_rank_ic: ic_mean.max(0.0),
                                        max_pos_rank_ic_t_stat: 3.0,
                                        max_abs_rank_ic: ic_mean.abs(),
                                        max_abs_rank_ic_t_stat: 3.0,
                                    },
                                    universe_avg: 100.0,
                                    fingerprint: Some(wire_fp(
                                        "gp-fric-fp",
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
                            fp_config_hash: "gp-fric-fp".into(),
                            panel_scope: "probe_sum_scope".into(),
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
                    let matches = vec![
                        vec![qsuite_worker_proto::CoarseMatchWire {
                            id: self.hist_fid,
                            approx_abs_corr: 0.85,
                            approx_corr: 0.85,
                        }];
                        batch.candidates.len()
                    ];
                    Ok(ComputeResponse::CurationScreened(
                        CurateScreenOutput::Screened {
                            comparisons: batch.candidates.len() as u64,
                            matches,
                        },
                    ))
                }
                ComputeRequest::ExactDedup(batch) => {
                    let historical_conflicts_by_pos = batch
                        .candidates
                        .iter()
                        .map(|c| (c.candidate_pos, vec![(self.hist_fid, 0.91)]))
                        .collect();
                    Ok(ComputeResponse::DedupCompleted(ExactDedupOutput {
                        historical_conflicts_by_pos,
                        ..Default::default()
                    }))
                }
                _ => Err(ProtoError::Invalid("unexpected request")),
            }
        }
    }

    seed_training_cache(&svc, arena.id, &cfg);
    let run = svc
        .create_gp_mining_run(CreateGpMiningRunInput {
            mining_arena_id: arena.id,
            name: "gp_neg_probe_short_circuit",
            config: &cfg,
            submitted_by: None,
        })
        .unwrap();
    let mut backend = ProbeAndSummaryBackend {
        blobs_dir: blobs_dir.clone(),
        hist_fid: fid_hist,
        probe_item_count: 0,
        seq: AtomicUsize::new(0),
    };
    let stop = AtomicBool::new(false);
    let pause = AtomicBool::new(false);
    let outcome = execute_gp_run(
        &svc,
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
    // Elite 0 (negative IC) MUST be Gate1Failed directly, NOT WindowProbeFailed!
    assert_eq!(detail.elites[0].outcome, GpEliteOutcome::Gate1Failed);
    // At most 3 probes (only for positive near-miss elite 1 if single-window; 0 for elite 0).
    assert!(
        backend.probe_item_count <= 3,
        "negative gate1_failed elite must produce 0 window_probe items; total probes={}",
        backend.probe_item_count
    );

    // Verify ALL origin="gp" rejections contain the 7 required style/excess/portfolio fields + job_id.
    let rejections = svc
        .list_arena_rejections(
            &arena.id.to_string(),
            &ArenaRejectionQuery {
                origin: Some(ArenaRejectionOrigin::Gp),
                limit: 50,
                ..Default::default()
            },
        )
        .unwrap();
    assert!(
        rejections.items.len() >= 2,
        "expected both Gate1Failed and TooCorrelated GP arena rejections: {:?}",
        rejections.items
    );
    assert!(
        rejections
            .items
            .iter()
            .any(|r| r.reason == qsuite_factor_service::ArenaRejectReason::QualityFailed)
    );
    assert!(
        rejections
            .items
            .iter()
            .any(|r| r.reason == qsuite_factor_service::ArenaRejectReason::TooCorrelated)
    );
    for rej in &rejections.items {
        assert_eq!(rej.job_id, Some(run.task_id), "job_id must be preserved");
        let summary: serde_json::Value = serde_json::from_str(&rej.summary_json).unwrap();
        assert_eq!(summary["corr_vol"], serde_json::json!(-0.18), "{summary}");
        assert_eq!(summary["corr_size"], serde_json::json!(0.11), "{summary}");
        assert_eq!(summary["corr_liq"], serde_json::json!(-0.07), "{summary}");
        assert_eq!(summary["ir"], serde_json::json!(1.65), "{summary}");
        assert_eq!(summary["margin_bps"], serde_json::json!(14.5), "{summary}");
        assert_eq!(
            summary["two_sided_turnover"],
            serde_json::json!(0.44),
            "{summary}"
        );
        assert_eq!(
            summary["top5_ann_excess_5d"],
            serde_json::json!(0.24),
            "{summary}"
        );
    }
}
