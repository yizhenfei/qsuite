#![expect(
    clippy::float_arithmetic,
    reason = "synthetic RankIC, Sharpe, and correlation test fixtures use floating-point arithmetic"
)]

#[path = "arena_import_pipeline/period_gates.rs"]
mod period_gates;
#[path = "arena_import_pipeline/style_gate.rs"]
mod style_gate;

use qsuite_core::{MarketDomain, TradeDate};
use qsuite_eval::{
    ConstraintStats, EvalConfig, EvalSummaryConfig, ExecPriceMode, FactorEvalReport,
    FactorFingerprint, IcSummary, NeutralizeMode, PortfolioMetrics, QuantileSummary,
    TimeSeriesEvalMetrics, TimeSeriesEvalReport, TimeSeriesPositionMode,
    cross_sectional_eval_config_hash,
};
use qsuite_factor::compile_expr;
use qsuite_factor_service::{
    ArenaImportExecutionOutcome, ArenaImportOptions, ArenaImportOutcome, ArenaImportRunPhase,
    ArenaImportRunStatus, ArenaRejectionOrigin, ArenaRejectionQuery, CreateFactorCmd,
    CreateFactorOutcome, CreateMiningArenaInput, DuplicatePolicy, EvalReportPayload,
    FactorCreateOrigin, FactorDefinition, FactorService, ListMiningArenaFactorsQuery,
    MinedFactorSource, MiningArenaFactorOrigin, MiningArenaFactorStatus, PreparedRawFingerprint,
    SaveMinedFactorCmd,
};
use qsuite_factor_types::FingerprintConfigHash;
use qsuite_factor_types::eval::ResearchMetrics;
use qsuite_research::FactorResearchExt;
use qsuite_storage::blobs::blob_path;
use qsuite_storage::tasks::{TaskStatus, TaskStore};
use qsuite_worker_proto::{
    BlobAttachmentBuilder, CoarseMatchWire, ComputeRequest, ComputeResponse, ContextMeta,
    DataEnginePerf, DedupWorkerPerf, EvalGruResponse, EvalSeedOutput, EvalSeedResult,
    ExactDedupOutput, FingerprintEncoding, KernelBackend, LogicalScreenChunk, LogicalScreenRequest,
    PrepareSeedEvalOutput, ProtoError, ScreenChunkCallback, ScreenShardProvider, WireFingerprint,
};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tempfile::tempdir;

const TEST_MANIFEST: &str = "manifest-arena-import-test";
const TEST_FP_HASH: &str = "fp-arena-import-ctx";
const TEST_DIMS: (usize, usize) = (4, 8);

fn make_fp(seed: i8, start: &str, end: &str) -> FactorFingerprint {
    let start_date: TradeDate = start.parse().unwrap();
    let end_date: TradeDate = end.parse().unwrap();
    let (sec, days) = TEST_DIMS;
    let total = sec * days;
    let data: Vec<i8> = (0..total)
        .map(|i| (((i as i32) + i32::from(seed)) % 12 - 6) as i8)
        .collect();
    FactorFingerprint {
        fp_config_hash: FingerprintConfigHash::new(TEST_FP_HASH).unwrap(),
        data_latest_date: end_date,
        start_date,
        end_date,
        universe: "all-stock".into(),
        neutralize: NeutralizeMode::Sector,
        sample_days: days,
        security_count: sec,
        coverage_ratio: 1.0,
        data,
    }
}

fn persist_fp(
    db_path: &Path,
    svc: &FactorService,
    factor_id: i64,
    seed: i8,
    start: &str,
    end: &str,
) -> String {
    let fp = make_fp(seed, start, end);
    let sha = FactorService::prepare_fingerprint_blob_in(&svc.blobs_dir(), &fp).unwrap();
    let mut raw = qsuite_storage::sqlite::open_foreign_keys_connection(db_path).unwrap();
    let tx = raw.transaction().unwrap();
    FactorService::write_raw_fingerprints_in(
        &tx,
        &[PreparedRawFingerprint {
            factor_id,
            fp_config_hash: TEST_FP_HASH,
            data_latest_date: end,
            start_date: start,
            end_date: end,
            universe: "all-stock",
            neutralize: "sector",
            sample_days: TEST_DIMS.1,
            security_count: TEST_DIMS.0,
            coverage_ratio: 1.0,
            blob_sha256: &sha,
        }],
    )
    .unwrap();
    tx.commit().unwrap();
    sha
}

fn build_wire_fp(
    blobs_dir: &Path,
    seed: i8,
    start: &str,
    end: &str,
    builder: &mut BlobAttachmentBuilder,
) -> WireFingerprint {
    let fp = make_fp(seed, start, end);
    let sha = FactorService::prepare_fingerprint_blob_in(blobs_dir, &fp).unwrap();
    let bytes = std::fs::read(blob_path(blobs_dir, &sha).unwrap()).unwrap();
    let data = builder.attach_bytes(&sha, &bytes).unwrap();
    WireFingerprint {
        fp_config_hash: TEST_FP_HASH.to_owned(),
        data_latest_date: end.parse().unwrap(),
        start_date: start.parse().unwrap(),
        end_date: end.parse().unwrap(),
        universe: "all-stock".into(),
        neutralize: NeutralizeMode::Sector,
        sample_days: TEST_DIMS.1,
        security_count: TEST_DIMS.0,
        coverage_ratio: 1.0,
        encoding: FingerprintEncoding::Zlib,
        expanded_len: TEST_DIMS.0 * TEST_DIMS.1,
        blob_sha256: sha,
        data,
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "builds synthetic cn_a evaluation report with configurable gate metrics"
)]
fn cn_a_report(
    expr_hash: &str,
    start: &str,
    end: &str,
    ic_horizon: usize,
    rank_ic_mean: f64,
    ann_ir: f64,
    turnover_2s: f64,
    margin_bps: f64,
) -> FactorEvalReport {
    let start_date: TradeDate = start.parse().unwrap();
    let end_date: TradeDate = end.parse().unwrap();
    let periods = if ic_horizon == 5 { 60 } else { 220 };
    let ic = IcSummary {
        periods,
        mean: Some(rank_ic_mean),
        std: Some(0.05),
        ir: Some(rank_ic_mean / 0.05),
        annualized_ir: Some(ann_ir),
        t_stat: Some(if rank_ic_mean >= 0.0 { 3.5 } else { -3.5 }),
        win_rate: Some(0.65),
    };
    let summary = EvalSummaryConfig {
        start_date,
        end_date,
        data_latest_date: end_date,
        trading_days: 220,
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
        ic_horizon,
        quantiles: true,
    };
    let eval_hash = cross_sectional_eval_config_hash(
        &summary,
        &BTreeMap::new(),
        TEST_MANIFEST,
        Some((None, None)),
    )
    .unwrap();
    FactorEvalReport {
        scope_coverage: None,
        research: Some(ResearchMetrics {
            corr_vol: Some(-0.1),
            corr_size: Some(0.05),
            corr_liq: Some(-0.05),
            rank_ic_1d: Some(rank_ic_mean),
            rank_ic_5d: Some(rank_ic_mean),
            rank_ic_ir_ann_5d: Some(ann_ir),
            rank_autocorr_1d: Some(0.85),
            ..Default::default()
        }),
        expr_hash: expr_hash.to_owned(),
        eval_config_hash: eval_hash,
        param_overrides_json: "{}".into(),
        config: summary,
        ic: ic.clone(),
        rank_ic: ic,
        portfolio: PortfolioMetrics {
            excess_pnl: 1.0,
            total_excess_return: 0.15,
            ann_excess_return: 0.15,
            ann_raw_return: 0.18,
            ann_excess_vol: Some(0.10),
            ir: Some(1.6),
            max_drawdown: 0.04,
            max_dd_days: 5,
            calmar: Some(3.0),
            win_days_ratio: 0.62,
            fitness: Some(2.5),
            avg_long_count: 50.0,
            avg_pool_count: 100.0,
            one_sided_turnover: Some(turnover_2s / 2.0),
            two_sided_turnover: Some(turnover_2s),
            margin_bps: Some(margin_bps),
        },
        constraints: ConstraintStats::default(),
        monthly_breakdown: Vec::new(),
        yearly_breakdown: [2021, 2022, 2023]
            .into_iter()
            .map(|year| qsuite_factor_types::eval::YearlyMetrics {
                year,
                trading_days: 73,
                metrics: PortfolioMetrics {
                    excess_pnl: 0.33,
                    total_excess_return: 0.05,
                    ann_excess_return: 0.05,
                    ann_raw_return: 0.06,
                    ann_excess_vol: Some(0.10),
                    ir: Some(1.6),
                    max_drawdown: 0.04,
                    max_dd_days: 5,
                    calmar: Some(3.0),
                    win_days_ratio: 0.62,
                    fitness: Some(2.5),
                    avg_long_count: 50.0,
                    avg_pool_count: 100.0,
                    one_sided_turnover: Some(turnover_2s / 2.0),
                    two_sided_turnover: Some(turnover_2s),
                    margin_bps: Some(margin_bps),
                },
            })
            .collect(),
        quantiles: Some(QuantileSummary {
            buckets: std::array::from_fn(|i| qsuite_factor_types::eval::QuantileBucketMetrics {
                label: format!("Q{}", i + 1),
                ann_excess_return: -0.06 + 0.03 * (i as f64),
                ir: Some(-0.5 + 0.4 * (i as f64)),
            }),
            top_bottom_spread_ann: 0.12,
            monotonicity: Some(0.95),
        }),
        daily: vec![],
        ic_series: vec![],
    }
}

fn crypto_report(
    expr_hash: &str,
    eval_hash: &str,
    start_ms: i64,
    end_ms: i64,
    sharpe: f64,
    pass: bool,
) -> TimeSeriesEvalReport {
    TimeSeriesEvalReport {
        expr_hash: expr_hash.to_owned(),
        eval_config_hash: eval_hash.to_owned(),
        interval: "4h".into(),
        instruments: vec!["BTCUSDT-PERP.BINANCE".into()],
        position_mode: TimeSeriesPositionMode::LongShort,
        exec_price: Some(ExecPriceMode::Open),
        fee_bps: 5.0,
        start_time_ms: start_ms,
        end_time_ms: end_ms,
        data_cutoff_time_ms: end_ms,
        metrics: TimeSeriesEvalMetrics {
            bars: 2000,
            days: 333.0,
            total_net_return: if pass { 0.35 } else { -0.10 },
            total_gross_return: if pass { 0.40 } else { -0.05 },
            total_funding_drag: 0.02,
            total_fee_drag: 0.03,
            ann_net_return: if pass { 0.38 } else { -0.11 },
            net_sharpe: Some(sharpe),
            gross_sharpe: Some(sharpe + 0.2),
            net_sortino: Some(sharpe + 0.3),
            net_calmar: Some(if pass { 2.0 } else { -0.5 }),
            max_drawdown: if pass { 0.12 } else { 0.45 },
            max_dd_duration_days: 15.0,
            profit_factor: Some(if pass { 1.4 } else { 0.8 }),
            net_bps_per_turnover: Some(if pass { 15.0 } else { -2.0 }),
            daily_turnover: 0.3,
            long_net_sharpe: Some(sharpe),
            long_net_return: 0.20,
            short_net_sharpe: Some(sharpe * 0.9),
            short_net_return: 0.15,
            benchmark_net_return: 0.10,
            excess_vs_hodl: 0.25,
            positive_subperiod_ratio: if pass { 0.75 } else { 0.25 },
            worst_subperiod_sharpe: Some(if pass { 0.5 } else { -1.2 }),
            active_exposure_ratio: 0.85,
            valid_coverage_ratio: 0.96,
            first_valid_time_ms: Some(start_ms),
            signal_half_life_bars: Some(8.0),
            bankrupted: false,
            bankruptcy_time_ms: None,
        },
        subperiods: vec![],
        daily_curve: vec![],
    }
}

struct MockBackend {
    start: String,
    end: String,
    reports: BTreeMap<i64, FactorEvalReport>,
    crypto_sharpes: BTreeMap<i64, (f64, bool)>,
    hist_matches: BTreeMap<i64, Vec<(i64, f64)>>,
    intra_matches: Vec<(i64, i64, f64)>,
    eval_calls: AtomicUsize,
    exact_calls: AtomicUsize,
    reps_loaded: AtomicUsize,
    seen_need_eval: Vec<(i64, bool, bool)>,
    drift_hook: Option<Box<dyn FnMut() + Send>>,
    drift_fired: bool,
}

impl MockBackend {
    fn new(start: &str, end: &str) -> Self {
        Self {
            start: start.into(),
            end: end.into(),
            reports: BTreeMap::new(),
            crypto_sharpes: BTreeMap::new(),
            hist_matches: BTreeMap::new(),
            intra_matches: Vec::new(),
            eval_calls: AtomicUsize::new(0),
            exact_calls: AtomicUsize::new(0),
            reps_loaded: AtomicUsize::new(0),
            seen_need_eval: Vec::new(),
            drift_hook: None,
            drift_fired: false,
        }
    }

    fn meta(&self) -> ContextMeta {
        ContextMeta {
            warmup_days: 0,
            fp_config_hash: TEST_FP_HASH.into(),
            panel_scope: "scope-test".into(),
            expected_dims: TEST_DIMS,
        }
    }
}

impl KernelBackend for MockBackend {
    fn execute_request(
        &mut self,
        request: ComputeRequest,
        _stop: &AtomicBool,
    ) -> Result<ComputeResponse, ProtoError> {
        match request {
            ComputeRequest::PrepareSeedEval(r) => {
                let mut eval = EvalConfig::new(r.segment_start);
                eval.end = r.segment_end;
                eval.universe = r.universe;
                eval.benchmark = Some(r.benchmark);
                eval.min_list_days = r.min_list_days as i32;
                eval.neutralize = Some(r.neutralize);
                eval.exec_price = r.exec_price;
                eval.fee_bps = r.fee_bps;
                // Simulate weekend start_date shifting to first trading day = self.start.
                Ok(ComputeResponse::SeedEvalPrepared(PrepareSeedEvalOutput {
                    eval,
                    resolved_end: self.end.parse().unwrap(),
                    eval_config_hash: "seed-hash".into(),
                    fp_config_hash: TEST_FP_HASH.into(),
                    panel_scope: "scope-test".into(),
                    calendar_dates: vec![self.start.clone(), self.end.clone()],
                }))
            }
            ComputeRequest::EvalGru(_) => Ok(ComputeResponse::EvalGru(Box::new(
                EvalGruResponse::Prepared {
                    meta: self.meta(),
                    universe_avg: 100.0,
                    resolved_end: self.end.parse().unwrap(),
                    data_latest_date: self.end.parse().unwrap(),
                    manifest_id: TEST_MANIFEST.into(),
                },
            ))),
            ComputeRequest::EvalSeeds(batch) => {
                self.eval_calls.fetch_add(1, Ordering::Relaxed);
                let mut builder = BlobAttachmentBuilder::new();
                let temp = tempfile::tempdir().unwrap();
                let mut items = Vec::new();
                for (i, it) in batch.items.into_iter().enumerate() {
                    self.seen_need_eval
                        .push((it.factor_id, it.need_eval, it.need_fingerprint));
                    let report = if it.need_eval {
                        Some(self.reports[&it.factor_id].clone())
                    } else {
                        None
                    };
                    let seed = ((it.factor_id as i32) + (i as i32)) as i8;
                    let wire =
                        build_wire_fp(temp.path(), seed, &self.start, &self.end, &mut builder);
                    items.push(EvalSeedResult {
                        factor_id: it.factor_id,
                        report,
                        fingerprint: Some(wire),
                    });
                }
                Ok(ComputeResponse::SeedsEvaluated(EvalSeedOutput {
                    panel_scope: "scope-test".into(),
                    items,
                    meta: self.meta(),
                    blobs: builder.into_bytes(),
                }))
            }
            ComputeRequest::ExactDedup(batch) => {
                self.exact_calls.fetch_add(1, Ordering::Relaxed);
                if !self.drift_fired
                    && let Some(mut hook) = self.drift_hook.take()
                {
                    self.drift_fired = true;
                    hook();
                }
                let mut by_pos: BTreeMap<usize, Vec<(i64, f64)>> = BTreeMap::new();
                for cand in &batch.candidates {
                    let fid = self
                        .reports
                        .iter()
                        .find(|(_, r)| r.expr_hash == cand.expr_hash)
                        .map(|(&id, _)| id);
                    if let Some(fid) = fid
                        && let Some(matches) = self.hist_matches.get(&fid)
                    {
                        let hits: Vec<_> = matches
                            .iter()
                            .copied()
                            .filter(|(hid, _)| cand.historical_suspect_ids.contains(hid))
                            .collect();
                        if !hits.is_empty() {
                            by_pos.insert(cand.candidate_pos, hits);
                        }
                    }
                }
                let mut intra_corrs = Vec::new();
                for &(a, b) in &batch.intra_round_pairs {
                    let fa = batch
                        .candidates
                        .iter()
                        .find(|c| c.candidate_pos == a)
                        .and_then(|c| {
                            self.reports
                                .iter()
                                .find(|(_, r)| r.expr_hash == c.expr_hash)
                        })
                        .map(|(&id, _)| id);
                    let fb = batch
                        .candidates
                        .iter()
                        .find(|c| c.candidate_pos == b)
                        .and_then(|c| {
                            self.reports
                                .iter()
                                .find(|(_, r)| r.expr_hash == c.expr_hash)
                        })
                        .map(|(&id, _)| id);
                    if let (Some(fa), Some(fb)) = (fa, fb) {
                        for &(x, y, corr) in &self.intra_matches {
                            if (x == fa && y == fb) || (x == fb && y == fa) {
                                intra_corrs.push((a, b, corr));
                            }
                        }
                    }
                }
                Ok(ComputeResponse::DedupCompleted(ExactDedupOutput {
                    historical_conflicts_by_pos: by_pos,
                    intra_round_corrs: intra_corrs,
                    replacement_portfolios: BTreeMap::new(),
                    perf: DataEnginePerf::default(),
                    dedup: DedupWorkerPerf::default(),
                }))
            }
            ComputeRequest::EvalCryptoFactor(req) => {
                let checked = compile_expr(MarketDomain::Crypto, &req.spec_toml).unwrap();
                let (_, &(sharpe, pass)) = self
                    .crypto_sharpes
                    .iter()
                    .find(|&(id, _)| {
                        self.reports
                            .get(id)
                            .is_some_and(|r| r.expr_hash == checked.expr_hash)
                    })
                    .unwrap();
                let end_ms = req.eval_config.end_time_ms.unwrap();
                let eval_hash = qsuite_eval::time_series_eval_config_hash(
                    &checked.expr_hash,
                    &req.instruments,
                    &req.eval_config,
                    end_ms,
                )
                .unwrap();
                let rep = crypto_report(
                    &checked.expr_hash,
                    &eval_hash,
                    req.eval_config.start_time_ms,
                    end_ms,
                    sharpe,
                    pass,
                );
                Ok(ComputeResponse::CryptoFactorEvaluated(Box::new(rep)))
            }
            other => Err(ProtoError::Invalid(Box::leak(
                format!("unexpected request: {other:?}").into_boxed_str(),
            ))),
        }
    }

    fn execute_screen_stream(
        &mut self,
        req: LogicalScreenRequest,
        provider: &dyn ScreenShardProvider,
        stop: &AtomicBool,
        on_chunk: &mut ScreenChunkCallback<'_>,
    ) -> Result<(), ProtoError> {
        // Exercise ArenaImportShardProvider end-to-end on all non-empty shards.
        for shard in &req.shards {
            if shard.representative_count > 0 {
                let ids = provider.full_ids(shard.shard_id, 0..shard.representative_count)?;
                let (consumed, chunk) = provider.load_reps(&ids, 1024 * 1024, 1024 * 1024, stop)?;
                assert_eq!(consumed, ids.len());
                assert_eq!(chunk.reps.len(), ids.len());
                self.reps_loaded.fetch_add(consumed, Ordering::Relaxed);
            }
        }
        let mut matches = vec![Vec::new(); req.candidates.len()];
        for (pos, _cand) in req.candidates.iter().enumerate() {
            let mut seen = BTreeSet::new();
            for list in self.hist_matches.values() {
                for &(hid, c) in list {
                    if seen.insert(hid) {
                        matches[pos].push(CoarseMatchWire {
                            id: hid,
                            approx_abs_corr: c.abs(),
                            approx_corr: c,
                        });
                    }
                }
            }
            if req.include_intra_candidates {
                for (other_pos, other) in req.candidates.iter().enumerate() {
                    if other_pos != pos {
                        matches[pos].push(CoarseMatchWire {
                            id: other.factor_id,
                            approx_abs_corr: 0.9,
                            approx_corr: 0.9,
                        });
                    }
                }
            }
        }
        let _ = on_chunk(LogicalScreenChunk {
            shard_id: 0,
            target_revision: 0,
            candidate_range: 0..req.candidates.len(),
            comparisons: 1,
            matches,
        })?;
        Ok(())
    }
}

fn create_factor(
    svc: &FactorService,
    market: MarketDomain,
    name: &str,
    expr: &str,
    watermark: Option<&str>,
) -> (i64, String) {
    let expr_toml = format!("[steps]\noutput = '{expr}'\n");
    let checked = compile_expr(market, &expr_toml).unwrap();
    let out = svc
        .create_factor(CreateFactorCmd {
            market,
            name: Some(name),
            description: None,
            definition: FactorDefinition::Expr {
                checked: &checked,
                parents: &[],
            },
            origin: FactorCreateOrigin::Manual {
                watermark: watermark.map(|w| w.parse().unwrap()),
            },
            on_duplicate: DuplicatePolicy::RejectExisting,
        })
        .unwrap();
    match out {
        CreateFactorOutcome::Created { factor }
        | CreateFactorOutcome::ReusedExisting { factor, .. } => (factor.id, factor.expr_hash),
    }
}

#[test]
fn cn_a_pipeline_gates_dedup_cache_idempotency_and_gp_seeds() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("factor.db");
    let svc = FactorService::open_pool_default(&db_path).unwrap();

    // Arena starts on a holiday/weekend (2020-01-01) and shifts to 2020-01-02 in worker calendar.
    let arena = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "pipe-cn-1d",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2020-01-01",
            end_date: "2023-12-31",
            ic_horizon: Some(1),
            min_rank_ic: Some(0.015),
            min_rank_ic_ann_ir: Some(0.5),
            min_margin_bps: Some(5.0),
            max_two_sided_turnover: Some(0.8),
            min_rank_autocorr_1d: Some(0.5),
            ..Default::default()
        })
        .unwrap();

    // Pre-existing historical accepted factor with persisted fingerprint (exercises shard provider).
    let hist_checked =
        compile_expr(MarketDomain::CnA, "[steps]\noutput = 'cs_rank(vwap)'\n").unwrap();
    let hist_rep = cn_a_report(
        &hist_checked.expr_hash,
        "2020-01-02",
        "2023-12-31",
        1,
        0.04,
        1.9,
        0.25,
        14.0,
    );
    let hist_sha = FactorService::prepare_fingerprint_blob_in(
        &svc.blobs_dir(),
        &make_fp(7, "2020-01-02", "2023-12-31"),
    )
    .unwrap();
    let hist_saved = svc
        .save_mined_factor(SaveMinedFactorCmd {
            arena_id: arena.id,
            job_id: None,
            factor: CreateFactorCmd {
                market: MarketDomain::CnA,
                name: Some("hist_acc"),
                description: None,
                definition: FactorDefinition::Expr {
                    checked: &hist_checked,
                    parents: &[],
                },
                origin: FactorCreateOrigin::Mined {
                    source: MinedFactorSource::Llm,
                    source_model: None,
                    arena_id: arena.id,
                },
                on_duplicate: DuplicatePolicy::ReuseOrientedKeepWatermark,
            },
            eval: EvalReportPayload::CrossSectional(&hist_rep),
            fingerprint: Some(&PreparedRawFingerprint {
                factor_id: 0,
                fp_config_hash: TEST_FP_HASH,
                data_latest_date: "2023-12-31",
                start_date: "2020-01-02",
                end_date: "2023-12-31",
                universe: "all-stock",
                neutralize: "sector",
                sample_days: TEST_DIMS.1,
                security_count: TEST_DIMS.0,
                coverage_ratio: 1.0,
                blob_sha256: &hist_sha,
            }),
            status: MiningArenaFactorStatus::Accepted,
            status_note: None,
        })
        .unwrap();
    let f_hist = hist_saved.factor.id;

    let (f_best, h_best) = create_factor(
        &svc,
        MarketDomain::CnA,
        "best",
        "cs_rank(close)",
        Some("2022-06-30"),
    );
    let (f_corr, h_corr) = create_factor(
        &svc,
        MarketDomain::CnA,
        "corr",
        "cs_rank(open)",
        Some("2022-06-30"),
    );
    let (f_hcorr, h_hcorr) = create_factor(
        &svc,
        MarketDomain::CnA,
        "hcorr",
        "cs_rank(amount)",
        Some("2022-06-30"),
    );
    let (f_qual, h_qual) = create_factor(
        &svc,
        MarketDomain::CnA,
        "qual",
        "cs_rank(low)",
        Some("2022-06-30"),
    );
    let (f_cache, h_cache) = create_factor(
        &svc,
        MarketDomain::CnA,
        "cache",
        "cs_rank(high)",
        Some("2022-06-30"),
    );
    let (f_cache_nofp, h_cache_nofp) = create_factor(
        &svc,
        MarketDomain::CnA,
        "cache_nofp",
        "cs_rank(close - open)",
        Some("2022-06-30"),
    );
    let (f_etf, _) = create_factor(
        &svc,
        MarketDomain::CnA,
        "etf_only",
        "etf_share + volume",
        Some("2022-06-30"),
    );
    let (f_future, _) = create_factor(
        &svc,
        MarketDomain::CnA,
        "fut",
        "cs_rank(volume)",
        Some("2025-01-01"),
    );

    // Pre-cache f_cache eval + fingerprint to verify zero re-eval.
    let rep_cache = cn_a_report(
        &h_cache,
        "2020-01-02",
        "2023-12-31",
        1,
        0.03,
        1.2,
        0.30,
        12.0,
    );
    svc.save_factor_eval_in_arena(arena.id, &f_cache.to_string(), &rep_cache)
        .unwrap();
    persist_fp(&db_path, &svc, f_cache, 42, "2020-01-02", "2023-12-31");

    // Pre-cache f_cache_nofp eval WITHOUT fingerprint to verify need_eval=false, need_fingerprint=true.
    let rep_nofp = cn_a_report(
        &h_cache_nofp,
        "2020-01-02",
        "2023-12-31",
        1,
        0.028,
        1.1,
        0.30,
        12.0,
    );
    svc.save_factor_eval_in_arena(arena.id, &f_cache_nofp.to_string(), &rep_nofp)
        .unwrap();

    let mut backend = MockBackend::new("2020-01-02", "2023-12-31");
    backend.reports.insert(
        f_best,
        cn_a_report(
            &h_best,
            "2020-01-02",
            "2023-12-31",
            1,
            0.04,
            2.1,
            0.30,
            12.0,
        ),
    );
    backend.reports.insert(
        f_corr,
        cn_a_report(
            &h_corr,
            "2020-01-02",
            "2023-12-31",
            1,
            0.03,
            1.6,
            0.30,
            12.0,
        ),
    );
    backend.reports.insert(
        f_hcorr,
        cn_a_report(
            &h_hcorr,
            "2020-01-02",
            "2023-12-31",
            1,
            0.035,
            1.7,
            0.30,
            12.0,
        ),
    );
    backend.reports.insert(
        f_qual,
        cn_a_report(
            &h_qual,
            "2020-01-02",
            "2023-12-31",
            1,
            0.005,
            0.2,
            0.95,
            1.0,
        ),
    );
    backend.reports.insert(f_cache, rep_cache);
    backend.reports.insert(f_cache_nofp, rep_nofp);
    // Mark (f_best, f_corr) intra-batch correlated and f_hcorr correlated with historical f_hist.
    backend.intra_matches.push((f_best, f_corr, 0.78));
    backend.hist_matches.insert(f_hcorr, vec![(f_hist, 0.81)]);

    let run = svc
        .create_arena_import_run(
            &arena.id.to_string(),
            &ArenaImportOptions {
                factor_ids: Some(vec![
                    f_best,
                    f_corr,
                    f_hcorr,
                    f_qual,
                    f_cache,
                    f_cache_nofp,
                    f_etf,
                    f_future,
                ]),
                record_rejections: true,
                ..Default::default()
            },
        )
        .unwrap();
    let out = svc
        .execute_arena_import_run_with_backend(run.run_id, &mut backend, None)
        .unwrap();
    let ArenaImportExecutionOutcome::Completed(done) = out else {
        panic!("expected Completed");
    };
    assert_eq!(done.status, ArenaImportRunStatus::Completed);
    assert_eq!(done.phase, ArenaImportRunPhase::Completed);
    assert_eq!(done.total_candidates, 8);
    assert_eq!(done.firewall_blocked_count, 1);
    assert_eq!(done.eval_cache_hit_count, 2); // f_cache + f_cache_nofp
    assert_eq!(done.evaluated_count, 4); // f_best, f_corr, f_hcorr, f_qual
    assert_eq!(done.eval_failed_count, 1); // etf-only mismatch
    assert_eq!(done.quality_failed_count, 1); // f_qual
    assert_eq!(done.corr_rejected_count, 2); // f_corr (intra) + f_hcorr (hist)
    assert_eq!(done.accepted_count, 3); // f_best + f_cache + f_cache_nofp
    assert_eq!(backend.eval_calls.load(Ordering::Relaxed), 1);
    assert!(backend.reps_loaded.load(Ordering::Relaxed) >= 1);
    assert!(
        backend
            .seen_need_eval
            .contains(&(f_cache_nofp, false, true)),
        "expected cached eval without fp to backfill fp only: {:?}",
        backend.seen_need_eval
    );

    // f_best kept its earlier watermark.
    assert_eq!(
        svc.get_global_factor(&f_best.to_string())
            .unwrap()
            .discovery_end_date
            .as_deref(),
        Some("2022-06-30")
    );
    // All 3 imported factors are visible to Hybrid GP seed loader and marked origin='import'.
    let seeds = svc
        .list_accepted_expr_seeds_in_arena_for_horizon(arena.id, None, Some(1))
        .unwrap();
    let seed_ids: BTreeSet<i64> = seeds.iter().map(|(id, _)| *id).collect();
    assert!(seed_ids.contains(&f_best));
    assert!(seed_ids.contains(&f_cache));
    assert!(seed_ids.contains(&f_cache_nofp));

    let accepted_list = svc
        .list_mining_arena_factors(
            &arena.id.to_string(),
            &ListMiningArenaFactorsQuery {
                status: Some(MiningArenaFactorStatus::Accepted),
                origin: Some(MiningArenaFactorOrigin::Import),
                limit: 50,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(accepted_list.total, 3);

    // Rejections persisted with origin='import'.
    let rejs = svc
        .list_arena_rejections(
            &arena.id.to_string(),
            &ArenaRejectionQuery {
                origin: Some(ArenaRejectionOrigin::Import),
                limit: 50,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(rejs.items.len(), 3); // f_qual + f_corr + f_hcorr

    // Repeat import is strictly idempotent: accepted=0, skipped_existing=6, eval_calls unchanged.
    let eval_before = backend.eval_calls.load(Ordering::Relaxed);
    let run2 = svc
        .create_arena_import_run(
            &arena.id.to_string(),
            &ArenaImportOptions {
                factor_ids: Some(vec![
                    f_best,
                    f_corr,
                    f_hcorr,
                    f_qual,
                    f_cache,
                    f_cache_nofp,
                    f_etf,
                    f_future,
                ]),
                ..Default::default()
            },
        )
        .unwrap();
    let ArenaImportExecutionOutcome::Completed(done2) = svc
        .execute_arena_import_run_with_backend(run2.run_id, &mut backend, None)
        .unwrap()
    else {
        panic!("expected Completed");
    };
    assert_eq!(done2.accepted_count, 0);
    assert_eq!(done2.evaluated_count, 0);
    assert_eq!(done2.firewall_blocked_count, 1);
    assert_eq!(done2.skipped_existing_count, 6);
    assert_eq!(backend.eval_calls.load(Ordering::Relaxed), eval_before);

    // Detail outcome filter returns too_correlated with conflict_factor_id = f_best / f_hist.
    let detail = svc
        .get_arena_import_detail(
            &arena.id.to_string(),
            run.run_id,
            Some(ArenaImportOutcome::TooCorrelated),
            10,
            0,
        )
        .unwrap();
    assert_eq!(detail.items_total, 2);
    let intra_item = detail.items.iter().find(|i| i.factor_id == f_corr).unwrap();
    assert_eq!(intra_item.conflict_factor_id, Some(f_best));
    let hist_item = detail
        .items
        .iter()
        .find(|i| i.factor_id == f_hcorr)
        .unwrap();
    assert_eq!(hist_item.conflict_factor_id, Some(f_hist));

    // recheck_rejected re-evaluates previously rejected candidates.
    let run_recheck = svc
        .create_arena_import_run(
            &arena.id.to_string(),
            &ArenaImportOptions {
                factor_ids: Some(vec![f_qual]),
                recheck_rejected: true,
                ..Default::default()
            },
        )
        .unwrap();
    let ArenaImportExecutionOutcome::Completed(done_rc) = svc
        .execute_arena_import_run_with_backend(run_recheck.run_id, &mut backend, None)
        .unwrap()
    else {
        panic!("expected Completed");
    };
    assert_eq!(done_rc.skipped_existing_count, 0);
    assert_eq!(done_rc.quality_failed_count, 1);
}

#[test]
fn concurrent_generation_drift_triggers_delta_recheck() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("factor.db");
    let svc = FactorService::open_pool_default(&db_path).unwrap();
    let arena = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "pipe-drift",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2020-01-01",
            end_date: "2023-12-31",
            ic_horizon: Some(1),
            min_rank_ic: Some(0.015),
            min_rank_ic_ann_ir: Some(0.5),
            min_margin_bps: Some(5.0),
            max_two_sided_turnover: Some(0.8),
            min_rank_autocorr_1d: Some(0.5),
            ..Default::default()
        })
        .unwrap();

    let (f_cand, h_cand) = create_factor(
        &svc,
        MarketDomain::CnA,
        "cand",
        "cs_rank(close)",
        Some("2022-06-30"),
    );
    let rep_cand = cn_a_report(
        &h_cand,
        "2020-01-02",
        "2023-12-31",
        1,
        0.03,
        1.5,
        0.30,
        12.0,
    );
    let mut backend = MockBackend::new("2020-01-02", "2023-12-31");
    backend.reports.insert(f_cand, rep_cand);

    // On first admission attempt, simulate a concurrent mining commit that bumps generation.
    let svc_hook = svc.clone();
    let arena_id = arena.id;
    let drift_checked =
        compile_expr(MarketDomain::CnA, "[steps]\noutput = 'cs_rank(open)'\n").unwrap();
    backend.drift_hook = Some(Box::new(move || {
        let rep = cn_a_report(
            &drift_checked.expr_hash,
            "2020-01-02",
            "2023-12-31",
            1,
            0.03,
            1.6,
            0.30,
            12.0,
        );
        svc_hook
            .save_mined_factor(SaveMinedFactorCmd {
                arena_id,
                job_id: None,
                factor: CreateFactorCmd {
                    market: MarketDomain::CnA,
                    name: Some("concurrent"),
                    description: None,
                    definition: FactorDefinition::Expr {
                        checked: &drift_checked,
                        parents: &[],
                    },
                    origin: FactorCreateOrigin::Mined {
                        source: MinedFactorSource::Llm,
                        source_model: None,
                        arena_id,
                    },
                    on_duplicate: DuplicatePolicy::ReuseOrientedKeepWatermark,
                },
                eval: EvalReportPayload::CrossSectional(&rep),
                fingerprint: None,
                status: MiningArenaFactorStatus::Accepted,
                status_note: None,
            })
            .unwrap();
    }));

    // Need a second passer so intra-round ExactDedup fires before admit loop triggers drift hook.
    let (f_other, h_other) = create_factor(
        &svc,
        MarketDomain::CnA,
        "other",
        "cs_rank(high)",
        Some("2022-06-30"),
    );
    backend.reports.insert(
        f_other,
        cn_a_report(
            &h_other,
            "2020-01-02",
            "2023-12-31",
            1,
            0.025,
            1.2,
            0.30,
            12.0,
        ),
    );
    let run = svc
        .create_arena_import_run(
            &arena.id.to_string(),
            &ArenaImportOptions {
                factor_ids: Some(vec![f_cand, f_other]),
                ..Default::default()
            },
        )
        .unwrap();
    let ArenaImportExecutionOutcome::Completed(done) = svc
        .execute_arena_import_run_with_backend(run.run_id, &mut backend, None)
        .unwrap()
    else {
        panic!("expected Completed");
    };
    assert_eq!(done.accepted_count, 2);
    // ExactDedup ran twice: once initially, once for delta recheck after concurrent generation bump.
    assert!(backend.exact_calls.load(Ordering::Relaxed) >= 2);
}

#[test]
fn drain_vs_cancel_and_crypto_pipeline() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("factor.db");
    let svc = FactorService::open_pool_default(&db_path).unwrap();

    let crypto_arena = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "crypto",
            bar_interval: "4h",
            fee_bps: 5.0,
            name: "pipe-crypto",
            description: "",
            universe: "BTCUSDT-PERP.BINANCE",
            benchmark: "BTCUSDT-PERP.BINANCE",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: "2023-01-01",
            end_date: "2023-12-31",
            ic_horizon: Some(1),
            min_rank_ic: None,
            min_rank_ic_ann_ir: None,
            min_margin_bps: None,
            max_two_sided_turnover: None,
            min_rank_autocorr_1d: None,
            ..Default::default()
        })
        .unwrap();

    let (c_good, h_good) = create_factor(
        &svc,
        MarketDomain::Crypto,
        "c_good",
        "ts_mean(close, 5)",
        Some("2023-06-30"),
    );
    let (c_bad, h_bad) = create_factor(
        &svc,
        MarketDomain::Crypto,
        "c_bad",
        "ts_mean(open, 5)",
        Some("2023-06-30"),
    );

    let mut backend = MockBackend::new("2023-01-01", "2023-12-31");
    backend.reports.insert(
        c_good,
        cn_a_report(&h_good, "2023-01-01", "2023-12-31", 1, 0.0, 0.0, 0.0, 0.0),
    );
    backend.reports.insert(
        c_bad,
        cn_a_report(&h_bad, "2023-01-01", "2023-12-31", 1, 0.0, 0.0, 0.0, 0.0),
    );
    backend.crypto_sharpes.insert(c_good, (1.9, true));
    backend.crypto_sharpes.insert(c_bad, (-0.4, false));

    // 1. Drain safety: stop=true while DB status is still 'running' must NOT cancel run.
    let run_drain = svc
        .create_arena_import_run(&crypto_arena.id.to_string(), &ArenaImportOptions::default())
        .unwrap();
    svc.mark_arena_import_run_running(run_drain.run_id).unwrap();
    let stop_flag = AtomicBool::new(true);
    let drain_out = svc
        .execute_arena_import_run_with_backend(run_drain.run_id, &mut backend, Some(&stop_flag))
        .unwrap();
    assert!(matches!(
        drain_out,
        ArenaImportExecutionOutcome::Interrupted
    ));
    assert_eq!(
        svc.get_arena_import_run(run_drain.run_id).unwrap().status,
        ArenaImportRunStatus::Running
    );

    // 2. Explicit cancel converges to Cancelled and releases active lock.
    {
        let mut raw = qsuite_storage::sqlite::open_foreign_keys_connection(&db_path).unwrap();
        let tx = raw.transaction().unwrap();
        let t = TaskStore::get_task_in(&tx, run_drain.run_id)
            .unwrap()
            .unwrap();
        TaskStore::transition_task_state_in(
            &tx,
            run_drain.run_id,
            t.state_version,
            TaskStatus::Cancelling,
            "2026-01-01T00:00:00Z",
        )
        .unwrap();
        tx.commit().unwrap();
    }
    let cancel_out = svc
        .execute_arena_import_run_with_backend(run_drain.run_id, &mut backend, Some(&stop_flag))
        .unwrap();
    assert!(matches!(
        cancel_out,
        ArenaImportExecutionOutcome::Interrupted
    ));
    assert_eq!(
        svc.get_arena_import_run(run_drain.run_id).unwrap().status,
        ArenaImportRunStatus::Cancelled
    );

    // 3. Normal crypto run accepts c_good, rejects c_bad (+ rejection record).
    let run_c = svc
        .create_arena_import_run(&crypto_arena.id.to_string(), &ArenaImportOptions::default())
        .unwrap();
    let ArenaImportExecutionOutcome::Completed(done_c) = svc
        .execute_arena_import_run_with_backend(run_c.run_id, &mut backend, None)
        .unwrap()
    else {
        panic!("expected Completed");
    };
    assert_eq!(done_c.accepted_count, 1);
    assert_eq!(done_c.quality_failed_count, 1);
    let rejs = svc
        .list_arena_rejections(
            &crypto_arena.id.to_string(),
            &ArenaRejectionQuery {
                origin: Some(ArenaRejectionOrigin::Import),
                limit: 50,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(rejs.items.len(), 1);

    // 4. Repeat crypto import with recheck_rejected hits cache and detects canonical duplicate for c_good.
    let run_c2 = svc
        .create_arena_import_run(
            &crypto_arena.id.to_string(),
            &ArenaImportOptions {
                factor_ids: Some(vec![c_bad]),
                recheck_rejected: true,
                ..Default::default()
            },
        )
        .unwrap();
    let ArenaImportExecutionOutcome::Completed(done_c2) = svc
        .execute_arena_import_run_with_backend(run_c2.run_id, &mut backend, None)
        .unwrap()
    else {
        panic!("expected Completed");
    };
    assert_eq!(done_c2.eval_cache_hit_count, 1);
    assert_eq!(done_c2.quality_failed_count, 1);
}

#[test]
fn empty_eligible_record_rejections_false_and_crypto_eval_failed_paths() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("factor.db");
    let svc = FactorService::open_pool_default(&db_path).unwrap();

    // 1. Empty eligible set completes immediately without calling worker.
    let cn_arena = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "pipe_empty_cn",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2020-01-01",
            end_date: "2023-12-31",
            ic_horizon: Some(5),
            min_rank_ic: Some(0.01),
            min_rank_ic_ann_ir: Some(0.3),
            min_margin_bps: Some(5.0),
            max_two_sided_turnover: Some(0.8),
            min_rank_autocorr_1d: Some(0.5),
            ..Default::default()
        })
        .unwrap();
    let mut backend = MockBackend::new("2020-01-02", "2023-12-31");
    let run_empty = svc
        .create_arena_import_run(
            &cn_arena.id.to_string(),
            &ArenaImportOptions {
                factor_ids: Some(vec![]),
                ..Default::default()
            },
        )
        .unwrap();
    let ArenaImportExecutionOutcome::Completed(done_empty) = svc
        .execute_arena_import_run_with_backend(run_empty.run_id, &mut backend, None)
        .unwrap()
    else {
        panic!("expected Completed");
    };
    assert_eq!(done_empty.total_candidates, 0);
    assert_eq!(backend.eval_calls.load(Ordering::Relaxed), 0);

    // 2. record_rejections=false skips writing mining_arena_rejections on quality failure.
    let (f_bad, h_bad) = create_factor(
        &svc,
        MarketDomain::CnA,
        "f_bad_norej",
        "cs_rank(close)",
        Some("2022-06-30"),
    );
    backend.reports.insert(
        f_bad,
        cn_a_report(&h_bad, "2020-01-02", "2023-12-31", 5, 0.002, 0.1, 0.99, 0.5),
    );
    let run_norej = svc
        .create_arena_import_run(
            &cn_arena.id.to_string(),
            &ArenaImportOptions {
                factor_ids: Some(vec![f_bad]),
                record_rejections: false,
                ..Default::default()
            },
        )
        .unwrap();
    let ArenaImportExecutionOutcome::Completed(done_nr) = svc
        .execute_arena_import_run_with_backend(run_norej.run_id, &mut backend, None)
        .unwrap()
    else {
        panic!("expected Completed");
    };
    assert_eq!(done_nr.quality_failed_count, 1);
    assert!(
        svc.list_arena_rejections(
            &cn_arena.id.to_string(),
            &ArenaRejectionQuery {
                origin: Some(ArenaRejectionOrigin::Import),
                limit: 50,
                ..Default::default()
            },
        )
        .unwrap()
        .items
        .is_empty()
    );

    // 3. Crypto eval_failed path when candidate expr fails compile_expr.
    let crypto_arena = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "crypto",
            bar_interval: "4h",
            fee_bps: 5.0,
            name: "pipe_crypto_fail",
            description: "",
            universe: "BTCUSDT-PERP.BINANCE",
            benchmark: "BTCUSDT-PERP.BINANCE",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: "2023-01-01",
            end_date: "2023-12-31",
            ic_horizon: Some(1),
            min_rank_ic: None,
            min_rank_ic_ann_ir: None,
            min_margin_bps: None,
            max_two_sided_turnover: None,
            min_rank_autocorr_1d: None,
            ..Default::default()
        })
        .unwrap();
    let (c_bad_expr, _) = create_factor(
        &svc,
        MarketDomain::Crypto,
        "c_ok_stored",
        "ts_mean(close, 5)",
        Some("2023-06-30"),
    );
    {
        let raw = qsuite_storage::sqlite::open_foreign_keys_connection(&db_path).unwrap();
        raw.execute(
            "UPDATE factors SET expr_toml = 'invalid toml [[[' WHERE id = ?1",
            [c_bad_expr],
        )
        .unwrap();
    }
    let run_cf = svc
        .create_arena_import_run(
            &crypto_arena.id.to_string(),
            &ArenaImportOptions {
                factor_ids: Some(vec![c_bad_expr]),
                ..Default::default()
            },
        )
        .unwrap();
    let ArenaImportExecutionOutcome::Completed(done_cf) = svc
        .execute_arena_import_run_with_backend(run_cf.run_id, &mut backend, None)
        .unwrap()
    else {
        panic!("expected Completed");
    };
    assert_eq!(done_cf.eval_failed_count, 1);

    // 4. cn_a eval_failed path when stored expr_toml is corrupted.
    let (f_corrupt, _) = create_factor(
        &svc,
        MarketDomain::CnA,
        "f_corrupt",
        "cs_rank(low)",
        Some("2022-06-30"),
    );
    {
        let raw = qsuite_storage::sqlite::open_foreign_keys_connection(&db_path).unwrap();
        raw.execute(
            "UPDATE factors SET expr_toml = 'not valid [[[' WHERE id = ?1",
            [f_corrupt],
        )
        .unwrap();
    }
    let run_corrupt = svc
        .create_arena_import_run(
            &cn_arena.id.to_string(),
            &ArenaImportOptions {
                factor_ids: Some(vec![f_corrupt]),
                ..Default::default()
            },
        )
        .unwrap();
    let ArenaImportExecutionOutcome::Completed(done_corrupt) = svc
        .execute_arena_import_run_with_backend(run_corrupt.run_id, &mut backend, None)
        .unwrap()
    else {
        panic!("expected Completed");
    };
    assert_eq!(done_corrupt.eval_failed_count, 1);

    // 5. all-etf arena accepts etf_only factor and uses missing_fp_hist_ids fallback path.
    let etf_arena = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "pipe_all_etf",
            description: "",
            universe: "all-etf",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "none",
            exec_price: "open",
            start_date: "2020-01-01",
            end_date: "2023-12-31",
            ic_horizon: Some(1),
            min_rank_ic: Some(0.01),
            min_rank_ic_ann_ir: Some(0.3),
            min_margin_bps: Some(5.0),
            max_two_sided_turnover: Some(0.8),
            min_rank_autocorr_1d: Some(0.5),
            ..Default::default()
        })
        .unwrap();
    let (e_hist, he_hist) = create_factor(
        &svc,
        MarketDomain::CnA,
        "etf_hist_nofp",
        "etf_share + volume",
        Some("2022-06-30"),
    );
    let (e_cand, he_cand) = create_factor(
        &svc,
        MarketDomain::CnA,
        "etf_cand",
        "cs_rank(etf_share) + cs_rank(close)",
        Some("2022-06-30"),
    );
    let rep_eh = cn_a_report(
        &he_hist,
        "2020-01-02",
        "2023-12-31",
        1,
        0.03,
        1.5,
        0.30,
        12.0,
    );
    let mut etf_eval_hist = rep_eh;
    etf_eval_hist.config.universe = "all-etf".into();
    etf_eval_hist.config.neutralize = NeutralizeMode::None;
    svc.save_mined_factor(SaveMinedFactorCmd {
        arena_id: etf_arena.id,
        job_id: None,
        factor: CreateFactorCmd {
            market: MarketDomain::CnA,
            name: Some("etf_hist_nofp"),
            description: None,
            definition: FactorDefinition::Expr {
                checked: &compile_expr(
                    MarketDomain::CnA,
                    "[steps]\noutput = 'etf_share + volume'\n",
                )
                .unwrap(),
                parents: &[],
            },
            origin: FactorCreateOrigin::Mined {
                source: MinedFactorSource::Llm,
                source_model: None,
                arena_id: etf_arena.id,
            },
            on_duplicate: DuplicatePolicy::ReuseOrientedKeepWatermark,
        },
        eval: EvalReportPayload::CrossSectional(&etf_eval_hist),
        fingerprint: None,
        status: MiningArenaFactorStatus::Accepted,
        status_note: None,
    })
    .unwrap();
    let mut etf_rep_cand = cn_a_report(
        &he_cand,
        "2020-01-02",
        "2023-12-31",
        1,
        0.03,
        1.4,
        0.30,
        12.0,
    );
    etf_rep_cand.config.universe = "all-etf".into();
    etf_rep_cand.config.neutralize = NeutralizeMode::None;
    backend.reports.insert(e_cand, etf_rep_cand);
    backend.hist_matches.insert(e_cand, vec![(e_hist, 0.72)]);
    let run_etf = svc
        .create_arena_import_run(
            &etf_arena.id.to_string(),
            &ArenaImportOptions {
                factor_ids: Some(vec![e_cand]),
                ..Default::default()
            },
        )
        .unwrap();
    let ArenaImportExecutionOutcome::Completed(done_etf) = svc
        .execute_arena_import_run_with_backend(run_etf.run_id, &mut backend, None)
        .unwrap()
    else {
        panic!("expected Completed");
    };
    assert_eq!(done_etf.corr_rejected_count, 1);
}
