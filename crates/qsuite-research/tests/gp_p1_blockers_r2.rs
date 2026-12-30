#![expect(
    clippy::float_arithmetic,
    reason = "synthetic market fixture and correlation assertions use floating-point math"
)]

use qsuite_core::{
    Board, DailyBar, Decimal, Exchange, IndexConstituent, MarketDomain, RiskStatus, SecurityId,
    SecurityInfo, TradeDate, TradeStatus, TradingCalendar,
};
use qsuite_data_engine::DataEngine;
use qsuite_eval::{
    ComputePool, EvalConfig, EvalConfigExt, EvalContext, ExecPriceMode, FactorEvalReport,
    FingerprintConfig, NeutralizeMode, SignalHealthSummary, UniverseSpec,
};
use qsuite_factor::{FactorSpec, check_factor};
use qsuite_factor_service::{
    CreateFactorCmd, CreateGpMiningRunInput, CreateMiningArenaInput, DuplicatePolicy,
    EvalReportPayload, FactorCreateOrigin, FactorDefinition, FactorService, FactorServiceError,
    MinedFactorSource, MiningArenaFactorStatus, PreparedRawFingerprint, SaveMinedFactorCmd,
};
use qsuite_factor_types::gate::{DedupGateConfig, WindowProbeConfig};
use qsuite_factor_types::gp::{
    GpEliteOutcome, GpEvolutionConfig, GpFastMetrics, GpMineConfig, GpSeedConfig, GpSeedMode,
    GpSeedSource,
};
use qsuite_research::gp::{GpRunOutcome, execute_gp_run};
use qsuite_store::DataStore;
use qsuite_worker_proto::{
    CandidateEvaluation, ComputeRequest, ComputeResponse, ContextMeta, CurateScreenBatch,
    DataEnginePerf, DedupCandidateSpec, EvalBatchPerf, EvalCandidateResult, EvalCandidatesOutput,
    EvalGpBatchItemResult, EvalGpBatchOutput, ExactDedupBatch, KernelBackend, KernelSession,
    ProtoError, QualityVerdict, ScreenScope, WireCurationRep, WireFingerprint,
};
use std::collections::BTreeMap;
use std::io;
use std::path::Path;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use tempfile::tempdir;

fn date(s: &str) -> TradeDate {
    s.parse().unwrap()
}

struct MarketFixture {
    _dir: tempfile::TempDir,
    data: DataEngine,
    days: Vec<TradeDate>,
    index: SecurityId,
}

/// Deterministic 36-stock, 532-day `000300.SH` market fixture (seed 28142) where 2 constituents
/// exit at indices 88 and 132 so evaluation starting at index 270 produces 34 columns for
/// `warmup_days <= 137` and 36 columns for `warmup_days >= 182` under the SAME `fp_config_hash`.
fn seed_index_market_28142() -> MarketFixture {
    let dir = tempdir().unwrap();
    let store = DataStore::new(dir.path());
    let mut days = Vec::with_capacity(532);
    let mut cur = chrono::NaiveDate::from_ymd_opt(2022, 1, 3).unwrap();
    while days.len() < 532 {
        let td: TradeDate = cur.format("%Y-%m-%d").to_string().parse().unwrap();
        days.push(td);
        cur += chrono::Duration::days(1);
    }

    let listed = date("2020-01-01");
    let index = SecurityId::new("000300", Exchange::Sse).unwrap();
    let mut securities = vec![SecurityInfo::index(index, "HS300", listed, None).unwrap()];
    let mut constituents = Vec::new();
    let mut bars_by_year: BTreeMap<i32, Vec<DailyBar>> = BTreeMap::new();

    let mut rng_state: u64 = 28142;
    let mut next_u64 = || {
        rng_state = rng_state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        rng_state
    };

    for i in 0..36u32 {
        let id: SecurityId = format!("6000{i:02}.SH").parse().unwrap();
        securities.push(SecurityInfo::stock(id, Board::Main, "Stock", listed, None).unwrap());
        let out_date = match i {
            0 => Some(days[88]),
            1 => Some(days[132]),
            _ => None,
        };
        constituents.push(IndexConstituent::new(index, id, days[0], out_date).unwrap());

        let base_price = 10_000_i64 + i64::from(i) * 350;
        let slope = 2 + i64::from(i % 7);
        let mut prev = base_price;
        for (t, &trade_date) in days.iter().enumerate() {
            let noise = ((next_u64() >> 33) % 21) as i64 - 10;
            let close = (base_price + (t as i64) * slope + noise).max(100);
            let vol = 10_000 + (((next_u64() >> 33) % 5_000) as i64) * (i64::from(i % 5) + 1);
            let year = trade_date.to_string()[..4].parse::<i32>().unwrap();
            bars_by_year.entry(year).or_default().push(DailyBar {
                security_id: id,
                trade_date,
                open: Decimal::from(close),
                high: Decimal::from(close + 15),
                low: Decimal::from((close - 15).max(50)),
                close: Decimal::from(close),
                pre_close: Decimal::from(prev),
                volume: vol,
                amount: Decimal::from(vol * close),
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
            });
            prev = close;
        }
    }

    let mut cal = vec![date("1990-12-19")];
    cal.extend(days.iter().copied());
    store
        .publish_trading_calendar(&TradingCalendar::new(cal).unwrap())
        .unwrap();
    store.publish_security_info(&securities).unwrap();
    store.publish_index_constituent(&constituents).unwrap();
    store
        .publish_market_tables(&[], &bars_by_year, true)
        .unwrap();
    MarketFixture {
        _dir: dir,
        data: DataEngine::new(store),
        days,
        index,
    }
}

fn build_eval(days: &[TradeDate], index: SecurityId) -> EvalConfig {
    let mut eval = EvalConfig::new(days[270]);
    eval.end = Some(*days.last().unwrap());
    eval.universe = UniverseSpec::Index(index);
    eval.benchmark = Some(index);
    eval.neutralize = Some(NeutralizeMode::None);
    eval.exec_price = ExecPriceMode::Open;
    eval.min_list_days = 0;
    eval
}

/// Evaluates `expr_toml` on the real `DataEngine` at `warmup_days` and persists it as an Accepted
/// LLM factor (with real compressed fingerprint blob) in `arena_id`.
type EngineHook<'a> = Box<dyn FnMut(&mut DataEngine) + 'a>;

#[expect(
    clippy::too_many_arguments,
    reason = "test fixture helper seeding a real evaluated LLM factor into SQLite"
)]
fn accept_real_llm_factor(
    svc: &FactorService,
    arena_id: i64,
    blobs_dir: &Path,
    data: &mut DataEngine,
    eval: &EvalConfig,
    fp_cfg: &FingerprintConfig,
    name: &str,
    expr_toml: &str,
    warmup_days: usize,
) -> (i64, usize) {
    let checked = qsuite_factor::compile_expr(MarketDomain::CnA, expr_toml).unwrap();
    let spec = FactorSpec::parse_toml(expr_toml).unwrap();
    let fields = qsuite_factor::FieldSet::from_factor(&spec).unwrap();
    let view = data
        .prepare_shared(&eval.data_request(warmup_days, fields).unwrap())
        .unwrap();
    let ctx = EvalContext(&view);
    let (report, signal) = ctx.evaluate_with_signal(&spec, eval).unwrap();
    let (_panel, fp) = ctx
        .dedup_panel_and_fingerprint(&signal, checked.warmup_days, eval, fp_cfg)
        .unwrap();
    let sec_count = fp.security_count;
    let sha = FactorService::prepare_fingerprint_blob_in(blobs_dir, &fp).unwrap();
    let neut = fp.neutralize.to_string();
    let prepared_fp = PreparedRawFingerprint {
        factor_id: 0,
        fp_config_hash: fp.fp_config_hash.as_str(),
        data_latest_date: &fp.data_latest_date.to_string(),
        start_date: &fp.start_date.to_string(),
        end_date: &fp.end_date.to_string(),
        universe: &fp.universe,
        neutralize: &neut,
        sample_days: fp.sample_days,
        security_count: fp.security_count,
        coverage_ratio: fp.coverage_ratio,
        blob_sha256: &sha,
    };
    let fid = svc
        .write_tx(|tx| {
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
                            source_model: Some("llm-test"),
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
        .unwrap();
    (fid, sec_count)
}

/// Real-kernel GP backend that delegates `CurateScreen` and `ExactDedup` to a real
/// `KernelSession`, while overriding `EvalCandidates` to evaluate controlled expressions on the
/// real `DataEngine` with passing Gate-1 verdicts so GP always reaches Gate-2 & commit deterministically.
struct RealDedupGpBackend<'a, 'b> {
    session: &'a mut KernelSession<'b>,
    eval: EvalConfig,
    fp_cfg: FingerprintConfig,
    /// Controlled expressions assigned to Gate-1 candidates by `item.key_id`.
    override_exprs: Vec<String>,
    /// When true, evaluate each Gate-1 candidate at its own AST warmup (producing mixed 34/36-col
    /// fingerprints within the same `gate1_passed` batch on index universes).
    per_candidate_warmup: bool,
    /// Optional hook invoked right after first `EvalGpBatch` (simulates concurrent admission during evolution).
    on_after_first_evo: Option<EngineHook<'a>>,
    /// Optional hook invoked right after first Gate-2 `CurateScreen` (simulates concurrent admission before commit).
    on_after_first_screen: Option<EngineHook<'a>>,
    /// Optional hook invoked right after initial `ExactDedup` succeeds (simulates concurrent admission before commit).
    on_after_first_exact: Option<EngineHook<'a>>,
    /// Optional error injection on `ExactDedup`.
    exact_error_mode: ExactErrorMode,
    evo_calls: usize,
    screen_calls: usize,
    exact_calls: usize,
    exact_warmups: Vec<usize>,
    seq: AtomicUsize,
}

#[derive(Clone)]
enum ExactErrorMode {
    None,
    AlwaysBrokenPipe,
    AlwaysResourceLimitExceeded,
    AlwaysEvalDataError,
    AlwaysInvalidOther,
    AlwaysCancelled,
    FailCandidatePos(usize),
    FailCandidatePosFactorTypeError(usize),
    FailCandidatePosEvalInvalidConfig(usize),
    FailCandidatePosCandidateHash(usize),
}

impl RealDedupGpBackend<'_, '_> {
    fn eval_real_candidate(
        &mut self,
        eval: Option<&EvalConfig>,
        expr_toml: &str,
        warmup_days: usize,
        blobs: &mut Vec<u8>,
    ) -> (FactorEvalReport, WireFingerprint, ContextMeta) {
        let eval = eval.unwrap_or(&self.eval);
        let spec = FactorSpec::parse_toml(expr_toml).unwrap();
        let checked = check_factor(&spec).unwrap();
        let eff_w = warmup_days.max(checked.warmup_days);
        let fields = qsuite_factor::FieldSet::from_factor(&spec).unwrap();
        let view = self
            .session
            .data
            .prepare_shared(&eval.data_request(eff_w, fields).unwrap())
            .unwrap();
        let ctx = EvalContext(&view);
        let (report, signal) = ctx.evaluate_with_signal(&spec, eval).unwrap();
        let (_panel, fp) = ctx
            .dedup_panel_and_fingerprint(&signal, checked.warmup_days, eval, &self.fp_cfg)
            .unwrap();
        let wire = WireFingerprint::attach(fp, blobs).unwrap();
        let meta = ContextMeta {
            warmup_days: view.max_warmup_days,
            panel_scope: ctx.panel_cache_scope(eval),
            fp_config_hash: ctx.fingerprint_config_hash(eval, &self.fp_cfg),
            expected_dims: ctx.fingerprint_dimensions(&self.fp_cfg),
        };
        (report, wire, meta)
    }
}

impl KernelBackend for RealDedupGpBackend<'_, '_> {
    fn execute_request(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
    ) -> Result<ComputeResponse, ProtoError> {
        match req {
            ComputeRequest::EvalGpBatch(batch) => {
                self.evo_calls += 1;
                let mut blobs = Vec::new();
                let mut meta = ContextMeta {
                    warmup_days: batch.warmup_days,
                    fp_config_hash: "unused".into(),
                    panel_scope: "unused".into(),
                    expected_dims: (0, 0),
                };
                let mut evo_wire = None;
                if !batch.items.is_empty() {
                    let (_, wire, m) = self.eval_real_candidate(
                        Some(&batch.eval),
                        "[steps]\noutput = 'cs_rank(ts_mean(close, 20))'",
                        batch.warmup_days,
                        &mut blobs,
                    );
                    meta = m;
                    if batch.fp.is_some() {
                        evo_wire = Some(wire);
                    }
                }
                let items = batch
                    .items
                    .into_iter()
                    .map(|item| {
                        let k = self.seq.fetch_add(1, Ordering::Relaxed);
                        let is_selected = item.key_id < self.override_exprs.len();
                        EvalGpBatchItemResult {
                            key_id: item.key_id,
                            metrics: Ok(GpFastMetrics {
                                coverage_ratio: 0.95,
                                max_tie_ratio: 0.02,
                                ic_periods: 180,
                                rank_ic_mean: Some(0.05),
                                rank_ic_std: Some(0.05),
                                rank_ic_ann_ir: Some(if is_selected {
                                    3.0 - item.key_id as f64 * 0.1
                                } else {
                                    1.0 + (k % 5) as f64 * 0.05
                                }),
                                pos_subperiod_ratio: 0.80,
                                rank_autocorr_1d: Some(0.80),
                                viable: true,
                            }),
                            fingerprint: evo_wire.clone(),
                        }
                    })
                    .collect();
                if self.evo_calls == 1
                    && let Some(mut hook) = self.on_after_first_evo.take()
                {
                    hook(self.session.data);
                }
                Ok(ComputeResponse::GpBatchEvaluated(EvalGpBatchOutput {
                    meta,
                    items,
                    perf: DataEnginePerf::default(),
                    batch: EvalBatchPerf::default(),
                    blobs,
                }))
            }
            ComputeRequest::EvalCandidates(batch) => {
                let mut blobs = Vec::new();
                let mut last_meta = None;
                let mut items = Vec::with_capacity(batch.items.len());
                let max_cand_w = self
                    .override_exprs
                    .iter()
                    .map(|e| {
                        check_factor(&FactorSpec::parse_toml(e).unwrap())
                            .unwrap()
                            .warmup_days
                    })
                    .max()
                    .unwrap_or(batch.warmup_days);
                for item in batch.items {
                    if item.key_id < self.override_exprs.len() {
                        let expr_toml = self.override_exprs[item.key_id].clone();
                        let cand_w = if self.per_candidate_warmup {
                            check_factor(&FactorSpec::parse_toml(&expr_toml).unwrap())
                                .unwrap()
                                .warmup_days
                        } else {
                            max_cand_w
                        };
                        let (report, wire, meta) =
                            self.eval_real_candidate(None, &expr_toml, cand_w, &mut blobs);
                        last_meta = Some(meta);
                        items.push(EvalCandidateResult {
                            key_id: item.key_id,
                            expr_toml,
                            unflipped_toml: None,
                            raw_rank_ic_mean: Some(0.05),
                            evaluation: Ok(Some(CandidateEvaluation {
                                report,
                                verdict: QualityVerdict {
                                    passed: true,
                                    coverage_ratio: 0.95,
                                    positive_period_ratio: 0.85,
                                    positive_month_ratio: None,
                                    max_single_month_pnl_share: None,
                                    max_single_period_share: 0.25,
                                    failures: Vec::new(),
                                },
                                health: SignalHealthSummary {
                                    valid_days: 200,
                                    coverage_ratio: 0.95,
                                    max_tie_ratio: 0.02,
                                    rank_autocorr_1d: Some(0.80),
                                    max_pos_rank_ic: 0.06,
                                    max_pos_rank_ic_t_stat: 4.0,
                                    max_abs_rank_ic: 0.06,
                                    max_abs_rank_ic_t_stat: 4.0,
                                },
                                universe_avg: 34.0,
                                fingerprint: Some(wire),
                            })),
                        });
                    } else {
                        items.push(EvalCandidateResult {
                            key_id: item.key_id,
                            expr_toml: item.expr_toml,
                            unflipped_toml: None,
                            raw_rank_ic_mean: Some(0.0),
                            evaluation: Ok(None),
                        });
                    }
                }
                Ok(ComputeResponse::CandidatesEvaluated(EvalCandidatesOutput {
                    meta: last_meta.expect("at least one overridden candidate"),
                    items,
                    perf: DataEnginePerf::default(),
                    batch: EvalBatchPerf::default(),
                    memory: None,
                    blobs,
                }))
            }
            // Count and inject concurrent admissions at Gate 2, after training has finished.
            ComputeRequest::CurateScreen(batch) if batch.bucket_key.is_none() => {
                self.screen_calls += 1;
                let res = self
                    .session
                    .execute(ComputeRequest::CurateScreen(batch), stop)?;
                if self.screen_calls == 1
                    && let Some(mut hook) = self.on_after_first_screen.take()
                {
                    hook(self.session.data);
                }
                Ok(res)
            }
            ComputeRequest::ExactDedup(batch) => {
                self.exact_calls += 1;
                self.exact_warmups.push(batch.warmup_days);
                match &self.exact_error_mode {
                    ExactErrorMode::None => {}
                    ExactErrorMode::AlwaysBrokenPipe => {
                        return Err(ProtoError::Io(io::Error::new(
                            io::ErrorKind::BrokenPipe,
                            "injected worker broken pipe",
                        )));
                    }
                    ExactErrorMode::AlwaysResourceLimitExceeded => {
                        return Err(ProtoError::ResourceLimitExceeded(
                            "injected worker memory limit exceeded".into(),
                        ));
                    }
                    ExactErrorMode::AlwaysEvalDataError => {
                        return Err(ProtoError::Eval(qsuite_eval::EvalError::DataError(
                            "injected missing parquet partition".into(),
                        )));
                    }
                    ExactErrorMode::AlwaysInvalidOther => {
                        return Err(ProtoError::Invalid("unexpected backend frame"));
                    }
                    ExactErrorMode::AlwaysCancelled => {
                        return Err(ProtoError::Cancelled);
                    }
                    ExactErrorMode::FailCandidatePos(bad_pos) => {
                        if batch.candidates.iter().any(|c| c.candidate_pos == *bad_pos) {
                            return Err(ProtoError::Config(format!("bad candidate pos {bad_pos}")));
                        }
                    }
                    ExactErrorMode::FailCandidatePosFactorTypeError(bad_pos) => {
                        if batch.candidates.iter().any(|c| c.candidate_pos == *bad_pos) {
                            return Err(ProtoError::Factor(
                                qsuite_factor::FactorError::TypeError {
                                    step: "output".into(),
                                    offset: 0,
                                    message: "window n < m".into(),
                                },
                            ));
                        }
                    }
                    ExactErrorMode::FailCandidatePosEvalInvalidConfig(bad_pos) => {
                        if batch.candidates.iter().any(|c| c.candidate_pos == *bad_pos) {
                            return Err(ProtoError::Eval(qsuite_eval::EvalError::InvalidConfig(
                                "injected candidate eval config error".into(),
                            )));
                        }
                    }
                    ExactErrorMode::FailCandidatePosCandidateHash(bad_pos) => {
                        if batch.candidates.iter().any(|c| c.candidate_pos == *bad_pos) {
                            return Err(ProtoError::Invalid("candidate hash"));
                        }
                    }
                }
                let res = self
                    .session
                    .execute(ComputeRequest::ExactDedup(batch), stop)?;
                if self.exact_calls == 1
                    && let Some(mut hook) = self.on_after_first_exact.take()
                {
                    hook(self.session.data);
                }
                Ok(res)
            }
            other => self.session.execute(other, stop),
        }
    }
}

fn base_gp_config(max_abs_rank_corr: f64, max_accepted: usize) -> GpMineConfig {
    let mut cfg = GpMineConfig {
        name: "gp_p1_r2".into(),
        seed: GpSeedConfig {
            mode: GpSeedMode::Random,
            source: GpSeedSource::ArenaAccepted,
            seed_factor_ids: Vec::new(),
            seed_ratio: 0.0,
            building_block_prob: 0.0,
        },
        evolution: GpEvolutionConfig {
            population_size: 10,
            generations: 1,
            rng_seed: 28142,
            elitism_count: 2,
            tournament_size: 2,
            max_accepted,
            ..Default::default()
        },
        window_probe: WindowProbeConfig {
            enabled: false,
            ..WindowProbeConfig::default_gp()
        },
        dedup_gate: DedupGateConfig {
            max_abs_rank_corr,
            coarse_margin: 0.15,
            ..Default::default()
        },
        ..Default::default()
    };
    cfg.space.window_grid = vec![5, 10, 20];
    cfg.split.min_val_icir = 0.0;
    cfg.split.min_val_icir_ratio = 0.0;
    cfg
}

/// P1 Blocker ①:
/// 1) Concurrent LLM admission (`ts_mean(close, 250)`) AFTER GP starts evolution and BEFORE
///    `EvalCandidates` MUST be caught by refreshed Gate-2 snapshot + real `ExactDedup` (warmup >= 250d).
/// 2) Concurrent LLM admission AFTER initial `ExactDedup` and BEFORE final `write_tx` commit MUST
///    be caught by commit-time delta re-check + real `ExactDedup`.
/// 3) Only 1 factor per duplicate signal remains accepted in the arena; orthogonal GP factor commits.
#[test]
fn gp_concurrent_llm_admission_during_evolution_and_pre_commit_are_both_intercepted() {
    let mut mkt = seed_index_market_28142();
    let eval = build_eval(&mkt.days, mkt.index);
    let fp_cfg = FingerprintConfig {
        sample_days: 60,
        ..FingerprintConfig::default()
    };
    let db_dir = tempdir().unwrap();
    let svc = FactorService::open_pool_default(db_dir.path().join("qsuite.db")).unwrap();
    let blobs_dir = svc.blobs_dir();
    let arena = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "gp-concurrent-arena",
            description: "",
            universe: "000300.SH",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: &mkt.days[270].to_string(),
            end_date: &mkt.days.last().unwrap().to_string(),
            ..Default::default()
        })
        .unwrap();

    // Arena starts EMPTY before GP starts!
    assert!(
        svc.accepted_factor_ids_in_arena(arena.id)
            .unwrap()
            .is_empty()
    );

    let cfg = base_gp_config(0.91, 5);
    let run = svc
        .create_gp_mining_run(CreateGpMiningRunInput {
            mining_arena_id: arena.id,
            name: "gp_concurrent_dedup",
            config: &cfg,
            submitted_by: None,
        })
        .unwrap();

    let llm_evo_id = Arc::new(Mutex::new(None::<i64>));
    let llm_commit_id = Arc::new(Mutex::new(None::<i64>));
    let llm_evo_id_c = llm_evo_id.clone();
    let llm_commit_id_c = llm_commit_id.clone();

    let svc_evo = svc.clone();
    let blobs_evo = blobs_dir.clone();
    let eval_evo = eval.clone();
    let fp_evo = fp_cfg.clone();

    let svc_commit = svc.clone();
    let blobs_commit = blobs_dir.clone();
    let eval_commit = eval.clone();
    let fp_commit = fp_cfg.clone();

    let pool = ComputePool::new(2);
    let stop = AtomicBool::new(false);
    let pause = AtomicBool::new(false);

    let (outcome, exact_calls, exact_warmups) = KernelSession::with_local_cache(
        &mut mkt.data,
        &pool,
        |session| {
            let mut backend = RealDedupGpBackend {
                session,
                eval: eval.clone(),
                fp_cfg: fp_cfg.clone(),
                override_exprs: vec![
                    // Candidate 0: ~0.999 correlated with concurrently-inserted `ts_mean(close, 250)`.
                    "[steps]\noutput = 'cs_rank(ts_mean(close, 20))'".into(),
                    // Candidate 1: ~0.999 correlated with pre-commit delta `ts_mean(volume, 200)`.
                    "[steps]\noutput = 'cs_rank(ts_mean(volume, 20))'".into(),
                    // Candidate 2: genuinely orthogonal signal (`ts_ret(close, 5)`).
                    "[steps]\noutput = 'cs_rank(ts_ret(close, 5))'".into(),
                ],
                per_candidate_warmup: false,
                on_after_first_evo: Some(Box::new(move |data| {
                    let (fid, cols) = accept_real_llm_factor(
                        &svc_evo,
                        arena.id,
                        &blobs_evo,
                        data,
                        &eval_evo,
                        &fp_evo,
                        "concurrent_llm_close_250",
                        "[steps]\noutput = 'ts_mean(close, 250)'",
                        250,
                    );
                    assert_eq!(
                        cols, 34,
                        "250d warmup on 000300.SH must emit canonical 34-col eval-window fingerprint"
                    );
                    *llm_evo_id_c.lock().unwrap() = Some(fid);
                })),
                on_after_first_screen: None,
                on_after_first_exact: Some(Box::new(move |data| {
                    let (fid, cols) = accept_real_llm_factor(
                        &svc_commit,
                        arena.id,
                        &blobs_commit,
                        data,
                        &eval_commit,
                        &fp_commit,
                        "concurrent_llm_vol_200",
                        "[steps]\noutput = 'ts_mean(volume, 20)'",
                        200,
                    );
                    assert_eq!(
                        cols, 34,
                        "200d warmup on 000300.SH must emit canonical 34-col eval-window fingerprint"
                    );
                    *llm_commit_id_c.lock().unwrap() = Some(fid);
                })),
                exact_error_mode: ExactErrorMode::None,
                evo_calls: 0,
                screen_calls: 0,
                exact_calls: 0,
                exact_warmups: Vec::new(),
                seq: AtomicUsize::new(0),
            };
            let res = execute_gp_run(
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
            (res, backend.exact_calls, backend.exact_warmups)
        },
    );

    assert_eq!(outcome, GpRunOutcome::Completed);
    assert!(
        exact_calls >= 2,
        "expected ExactDedup to run for both Gate-2 and pre-commit delta recheck, got {exact_calls}"
    );
    assert!(
        exact_warmups.iter().any(|&w| w >= 250),
        "ExactDedup warmup must dynamically adapt to >= 250d: {exact_warmups:?}"
    );

    let detail = svc
        .get_gp_mining_run_detail(run.task_id, Some(arena.id))
        .unwrap();
    let elite0 = detail.elites.iter().find(|e| e.elite_index == 0).unwrap();
    let elite1 = detail.elites.iter().find(|e| e.elite_index == 1).unwrap();
    let elite2 = detail.elites.iter().find(|e| e.elite_index == 2).unwrap();
    assert_eq!(
        elite0.outcome,
        GpEliteOutcome::Gate2Dup,
        "candidate 0 must be intercepted as Gate2Dup against concurrent evolution-time 250d LLM factor: {elite0:?}"
    );
    assert_eq!(
        elite1.outcome,
        GpEliteOutcome::Gate2Dup,
        "candidate 1 must be intercepted as Gate2Dup against concurrent pre-commit delta LLM factor: {elite1:?}"
    );
    assert_eq!(
        elite2.outcome,
        GpEliteOutcome::Accepted,
        "orthogonal candidate 2 must be accepted: {elite2:?}"
    );

    // Arena must contain ONLY the 2 concurrent LLM factors + 1 orthogonal GP factor (3 total, no dup!).
    let final_accepted = svc.accepted_factor_ids_in_arena(arena.id).unwrap();
    assert_eq!(
        final_accepted.len(),
        3,
        "final accepted IDs: {final_accepted:?}"
    );
    assert!(final_accepted.contains(&llm_evo_id.lock().unwrap().unwrap()));
    assert!(final_accepted.contains(&llm_commit_id.lock().unwrap().unwrap()));
}

/// P1 Blocker ②:
/// 1) Verifies `dedup.rs:714-720` strict dimension check is STILL enforced when `CurateScreen`
///    receives mismatched 34-col vs 36-col fingerprints directly.
/// 2) Minimal repro: 1 accepted 250d historical factor (36 cols) + 1 20d GP candidate (34 cols).
/// 3) Full mixed-history repro: 110d (34 cols), 111d (34 cols), 200d (36 cols), 250d (36 cols)
///    all sharing the SAME `fp_config_hash` on `000300.SH`, verifying zero crash and bit-exact
///    correlation match against the full-warmup baseline.
#[test]
fn gp_index_constituent_exit_34_vs_36_cols_minimal_and_mixed_history_match_full_warmup_baseline() {
    let mut mkt = seed_index_market_28142();
    let eval = build_eval(&mkt.days, mkt.index);
    let fp_cfg = FingerprintConfig {
        sample_days: 60,
        ..FingerprintConfig::default()
    };
    let pool = ComputePool::new(2);
    let stop = AtomicBool::new(false);
    let pause = AtomicBool::new(false);

    let cand_20d = "[steps]\noutput = 'cs_rank(ts_mean(close, 20))'";
    let hist_250d = "[steps]\noutput = 'ts_mean(close, 250)'";

    // Step 0: Verify dedup.rs:714-720 strict check is preserved (34-col vs 36-col direct CurateScreen MUST fail).
    let baseline_corr: f64 = KernelSession::with_local_cache(&mut mkt.data, &pool, |session| {
        let mut blobs = Vec::new();
        let make_wire = |data: &mut DataEngine, expr: &str, w: usize, b: &mut Vec<u8>| {
            let spec = FactorSpec::parse_toml(expr).unwrap();
            let checked = check_factor(&spec).unwrap();
            let fields = qsuite_factor::FieldSet::from_factor(&spec).unwrap();
            let view = data
                .prepare_shared(&eval.data_request(w, fields).unwrap())
                .unwrap();
            let ctx = EvalContext(&view);
            let (_, sig) = ctx.evaluate_with_signal(&spec, &eval).unwrap();
            let (_, fp) = ctx
                .dedup_panel_and_fingerprint(&sig, checked.warmup_days, &eval, &fp_cfg)
                .unwrap();
            let scope = ctx.panel_cache_scope(&eval);
            let wire = WireFingerprint::attach(fp, b).unwrap();
            (wire, scope, checked.expr_hash)
        };
        let (w34, scope, cand_hash) = make_wire(session.data, cand_20d, 20, &mut blobs);
        let (w250, _, _) = make_wire(session.data, hist_250d, 250, &mut blobs);
        assert_eq!(w34.security_count, 34);
        assert_eq!(w250.security_count, 34);
        assert_eq!(w34.fp_config_hash, w250.fp_config_hash);

        let canonical_ok = session
            .execute(
                ComputeRequest::CurateScreen(CurateScreenBatch {
                    bucket_key: None,
                    include_intra_candidates: false,
                    signed: false,
                    scope: ScreenScope::Frame,
                    fp_config_hash: w34.fp_config_hash.clone(),
                    threshold: 0.70,
                    fp: fp_cfg.clone(),
                    base_revision: 0,
                    new_revision: 0,
                    representative_count: 1,
                    added_reps: vec![WireCurationRep {
                        factor_id: 1,
                        fingerprint: w250,
                    }],
                    removed_rep_ids: Vec::new(),
                    candidates: vec![WireCurationRep {
                        factor_id: -1,
                        fingerprint: w34.clone(),
                    }],
                    blobs: blobs.clone(),
                }),
                &stop,
            )
            .expect("canonical 20d and 250d index fingerprints must screen together directly");
        assert!(matches!(
            canonical_ok,
            ComputeResponse::CurationScreened(
                qsuite_worker_proto::CurateScreenOutput::Screened { .. }
            )
        ));

        let mut stale_blobs = Vec::new();
        let stale_fp = qsuite_factor_types::eval::FactorFingerprint {
            fp_config_hash: qsuite_factor_types::FingerprintConfigHash::new(
                w34.fp_config_hash.clone(),
            )
            .unwrap(),
            data_latest_date: w34.data_latest_date.parse().unwrap(),
            start_date: w34.start_date.parse().unwrap(),
            end_date: w34.end_date.parse().unwrap(),
            universe: w34.universe.clone(),
            neutralize: w34.neutralize,
            sample_days: w34.sample_days,
            security_count: 36,
            coverage_ratio: 1.0,
            data: vec![1; 36 * w34.sample_days],
        };
        let w36 = WireFingerprint::attach(stale_fp, &mut stale_blobs).unwrap();
        let cand_raw = w34.data.bytes(&blobs).unwrap().to_vec();
        let cand_offset = u32::try_from(stale_blobs.len()).unwrap();
        stale_blobs.extend_from_slice(&cand_raw);
        let mut w34_for_stale = w34;
        w34_for_stale.data = qsuite_worker_proto::BlobRef {
            offset: cand_offset,
            len: u32::try_from(cand_raw.len()).unwrap(),
        };

        let direct_err = session
            .execute(
                ComputeRequest::CurateScreen(CurateScreenBatch {
                    bucket_key: None,
                    include_intra_candidates: false,
                    signed: false,
                    scope: ScreenScope::Frame,
                    fp_config_hash: w34_for_stale.fp_config_hash.clone(),
                    threshold: 0.70,
                    fp: fp_cfg.clone(),
                    base_revision: 0,
                    new_revision: 0,
                    representative_count: 1,
                    added_reps: vec![WireCurationRep {
                        factor_id: 1,
                        fingerprint: w36,
                    }],
                    removed_rep_ids: Vec::new(),
                    candidates: vec![WireCurationRep {
                        factor_id: -1,
                        fingerprint: w34_for_stale,
                    }],
                    blobs: stale_blobs,
                }),
                &stop,
            )
            .expect_err("dedup.rs:714-720 strict dimension check must remain enforced");
        assert!(
            direct_err
                .to_string()
                .contains("dimensions or data length do not match"),
            "unexpected error: {direct_err}"
        );

        // Compute full-warmup 250d baseline exact correlation for bit-exact comparison.
        let ComputeResponse::DedupCompleted(base_out) = session
            .execute(
                ComputeRequest::ExactDedup(ExactDedupBatch {
                    eval: eval.clone(),
                    fp: fp_cfg.clone(),
                    dedup_gate: DedupGateConfig {
                        max_abs_rank_corr: 0.0,
                        allow_replace: false,
                        ..Default::default()
                    },
                    warmup_days: 250,
                    panel_scope: scope,
                    candidates: vec![DedupCandidateSpec {
                        candidate_pos: 0,
                        expr_toml: cand_20d.into(),
                        expr_hash: cand_hash,
                        historical_suspect_ids: vec![1],
                    }],
                    historical_factors: vec![(1, hist_250d.into())],
                    intra_round_pairs: Vec::new(),
                }),
                &stop,
            )
            .unwrap()
        else {
            panic!("expected DedupCompleted");
        };
        base_out.historical_conflicts_by_pos[&0][0].1
    });
    assert!(
        baseline_corr > 0.91,
        "expected high baseline corr: {baseline_corr}"
    );

    // Step 1: Minimal repro (1 accepted 250d 36-col factor + 1 20d 34-col GP candidate).
    let db_min = tempdir().unwrap();
    let svc_min = FactorService::open_pool_default(db_min.path().join("qsuite.db")).unwrap();
    let blobs_min = svc_min.blobs_dir();
    let arena_min = svc_min
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "gp-index-minimal",
            description: "",
            universe: "000300.SH",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: &mkt.days[270].to_string(),
            end_date: &mkt.days.last().unwrap().to_string(),
            ..Default::default()
        })
        .unwrap();
    let (fid_min, cols_min) = accept_real_llm_factor(
        &svc_min,
        arena_min.id,
        &blobs_min,
        &mut mkt.data,
        &eval,
        &fp_cfg,
        "hist_250_min",
        hist_250d,
        250,
    );
    assert_eq!(cols_min, 34);

    let cfg_min = base_gp_config(0.91, 5);
    let run_min = svc_min
        .create_gp_mining_run(CreateGpMiningRunInput {
            mining_arena_id: arena_min.id,
            name: "gp_minimal_34_vs_34_canonical",
            config: &cfg_min,
            submitted_by: None,
        })
        .unwrap();
    let out_min = KernelSession::with_local_cache(&mut mkt.data, &pool, |session| {
        let mut backend = RealDedupGpBackend {
            session,
            eval: eval.clone(),
            fp_cfg: fp_cfg.clone(),
            override_exprs: vec![cand_20d.into()],
            per_candidate_warmup: false,
            on_after_first_evo: None,
            on_after_first_screen: None,
            on_after_first_exact: None,
            exact_error_mode: ExactErrorMode::None,
            evo_calls: 0,
            screen_calls: 0,
            exact_calls: 0,
            exact_warmups: Vec::new(),
            seq: AtomicUsize::new(0),
        };
        let res = execute_gp_run(
            &svc_min,
            run_min.task_id,
            &mut backend,
            &blobs_min,
            None,
            &stop,
            &pause,
            |_| Ok(()),
            None,
        )
        .unwrap();
        assert!(
            backend.screen_calls >= 1,
            "canonical 34-col 250d rep must screen directly via CurateScreen"
        );
        assert_eq!(
            backend.exact_calls, 1,
            "canonical 250d hit must proceed to ExactDedup"
        );
        assert!(backend.exact_warmups[0] >= 250);
        res
    });
    assert_eq!(out_min, GpRunOutcome::Completed);
    let detail_min = svc_min
        .get_gp_mining_run_detail(run_min.task_id, Some(arena_min.id))
        .unwrap();
    let e0 = detail_min
        .elites
        .iter()
        .find(|e| e.elite_index == 0)
        .unwrap();
    assert_eq!(e0.outcome, GpEliteOutcome::Gate2Dup);
    let diag_min: serde_json::Value = serde_json::from_str(&e0.diagnostic_json).unwrap();
    let got_corr = diag_min["historical_conflict"]["abs_corr"]
        .as_f64()
        .unwrap();
    assert_eq!(
        got_corr.to_bits(),
        baseline_corr.to_bits(),
        "ExactDedup 34->36 recompute must match full-250d baseline bit-for-bit ({got_corr} vs {baseline_corr})"
    );

    // Step 1b: Pre-upgrade stale 36-col DB row safety check (GP must bypass CurateScreen and route
    // straight to ExactDedup matching the full-250d baseline bit-for-bit).
    let fp_hash_min: String = rusqlite::Connection::open(svc_min.path())
        .unwrap()
        .query_row(
            "SELECT fp_config_hash FROM factor_fingerprints WHERE factor_id = ?1 AND end_date = ?2",
            rusqlite::params![fid_min, arena_min.end_date],
            |r| r.get(0),
        )
        .unwrap();
    let stored_min = svc_min
        .list_fingerprints(&fp_hash_min, &[fid_min])
        .unwrap()
        .pop()
        .unwrap();
    svc_min
        .upsert_fingerprint(
            fid_min,
            &qsuite_factor_types::eval::FactorFingerprint {
                fp_config_hash: stored_min.fp_config_hash.clone(),
                data_latest_date: stored_min.data_latest_date,
                start_date: stored_min.start_date,
                end_date: stored_min.end_date,
                universe: stored_min.universe.clone(),
                neutralize: stored_min.neutralize,
                sample_days: stored_min.sample_days,
                security_count: 36,
                coverage_ratio: 1.0,
                data: vec![1; 36 * stored_min.sample_days],
            },
        )
        .unwrap();
    let run_stale = svc_min
        .create_gp_mining_run(CreateGpMiningRunInput {
            mining_arena_id: arena_min.id,
            name: "gp_minimal_stale_36_bypass",
            config: &cfg_min,
            submitted_by: None,
        })
        .unwrap();
    let out_stale = KernelSession::with_local_cache(&mut mkt.data, &pool, |session| {
        let mut backend = RealDedupGpBackend {
            session,
            eval: eval.clone(),
            fp_cfg: fp_cfg.clone(),
            override_exprs: vec![cand_20d.into()],
            per_candidate_warmup: false,
            on_after_first_evo: None,
            on_after_first_screen: None,
            on_after_first_exact: None,
            exact_error_mode: ExactErrorMode::None,
            evo_calls: 0,
            screen_calls: 0,
            exact_calls: 0,
            exact_warmups: Vec::new(),
            seq: AtomicUsize::new(0),
        };
        let res = execute_gp_run(
            &svc_min,
            run_stale.task_id,
            &mut backend,
            &blobs_min,
            None,
            &stop,
            &pause,
            |_| Ok(()),
            None,
        )
        .unwrap();
        assert_eq!(
            backend.screen_calls, 0,
            "pre-upgrade stale 36-col rep bypasses CurateScreen"
        );
        assert_eq!(
            backend.exact_calls, 1,
            "pre-upgrade stale 36-col rep routes straight to ExactDedup"
        );
        assert!(backend.exact_warmups[0] >= 250);
        res
    });
    assert_eq!(out_stale, GpRunOutcome::Completed);
    let detail_stale = svc_min
        .get_gp_mining_run_detail(run_stale.task_id, Some(arena_min.id))
        .unwrap();
    let e0_stale = detail_stale
        .elites
        .iter()
        .find(|e| e.elite_index == 0)
        .unwrap();
    assert_eq!(e0_stale.outcome, GpEliteOutcome::Gate2Dup);
    let diag_stale: serde_json::Value = serde_json::from_str(&e0_stale.diagnostic_json).unwrap();
    assert_eq!(
        diag_stale["historical_conflict"]["abs_corr"]
            .as_f64()
            .unwrap()
            .to_bits(),
        baseline_corr.to_bits()
    );

    // Step 2: Mixed history (110d=34 cols, 111d=34 cols, 200d=36 cols, 250d=36 cols) + 2 candidates.
    let db_mix = tempdir().unwrap();
    let svc_mix = FactorService::open_pool_default(db_mix.path().join("qsuite.db")).unwrap();
    let blobs_mix = svc_mix.blobs_dir();
    let arena_mix = svc_mix
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "gp-index-mixed",
            description: "",
            universe: "000300.SH",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: &mkt.days[270].to_string(),
            end_date: &mkt.days.last().unwrap().to_string(),
            ..Default::default()
        })
        .unwrap();
    for (name, expr, w, expect_cols) in [
        ("h110", "[steps]\noutput = 'ts_mean(volume, 110)'", 110, 34),
        ("h111", "[steps]\noutput = 'ts_std(volume, 111)'", 111, 34),
        ("h200", "[steps]\noutput = 'ts_mean(amount, 200)'", 200, 34),
        ("h250", hist_250d, 250, 34),
    ] {
        let (_, cols) = accept_real_llm_factor(
            &svc_mix,
            arena_mix.id,
            &blobs_mix,
            &mut mkt.data,
            &eval,
            &fp_cfg,
            name,
            expr,
            w,
        );
        assert_eq!(cols, expect_cols, "{name} expected {expect_cols} cols");
    }

    let cfg_mix = base_gp_config(0.91, 5);
    let run_mix = svc_mix
        .create_gp_mining_run(CreateGpMiningRunInput {
            mining_arena_id: arena_mix.id,
            name: "gp_mixed_34_and_36",
            config: &cfg_mix,
            submitted_by: None,
        })
        .unwrap();
    let out_mix = KernelSession::with_local_cache(&mut mkt.data, &pool, |session| {
        let mut backend = RealDedupGpBackend {
            session,
            eval: eval.clone(),
            fp_cfg: fp_cfg.clone(),
            override_exprs: vec![
                cand_20d.into(),
                "[steps]\noutput = 'cs_rank(ts_ret(close, 5))'".into(),
            ],
            per_candidate_warmup: false,
            on_after_first_evo: None,
            on_after_first_screen: None,
            on_after_first_exact: None,
            exact_error_mode: ExactErrorMode::None,
            evo_calls: 0,
            screen_calls: 0,
            exact_calls: 0,
            exact_warmups: Vec::new(),
            seq: AtomicUsize::new(0),
        };
        let res = execute_gp_run(
            &svc_mix,
            run_mix.task_id,
            &mut backend,
            &blobs_mix,
            None,
            &stop,
            &pause,
            |_| Ok(()),
            None,
        )
        .unwrap();
        assert!(
            backend.screen_calls >= 1,
            "matching 34-col historical factors must still go through CurateScreen"
        );
        assert!(
            backend.exact_calls >= 1 && backend.exact_warmups.iter().any(|&w| w >= 250),
            "mismatched 36-col historical factors must run through ExactDedup at >=250d"
        );
        res
    });
    assert_eq!(out_mix, GpRunOutcome::Completed);
    let detail_mix = svc_mix
        .get_gp_mining_run_detail(run_mix.task_id, Some(arena_mix.id))
        .unwrap();
    let mix_e0 = detail_mix
        .elites
        .iter()
        .find(|e| e.elite_index == 0)
        .unwrap();
    let mix_e1 = detail_mix
        .elites
        .iter()
        .find(|e| e.elite_index == 1)
        .unwrap();
    assert_eq!(mix_e0.outcome, GpEliteOutcome::Gate2Dup);
    assert_eq!(mix_e1.outcome, GpEliteOutcome::Accepted);
}

/// P1 Blocker ③:
/// 3-way contrast test with 4 Gate-1-passing candidates on the real kernel:
/// 1) Persistent `ProtoError::Io(BrokenPipe)` -> MUST propagate `Err(Storage)`, 1 call only, 0 `EvalFailed`.
/// 2) `ProtoError::Cancelled` -> MUST return `Ok(GpRunOutcome::Cancelled)`, 0 `EvalFailed`.
/// 3) Single bad candidate (`ProtoError::Config`) -> isolates ONLY that 1 candidate as `EvalFailed`
///    and accepts the remaining 3 valid candidates with `Ok(GpRunOutcome::Completed)`.
#[test]
fn gp_exact_dedup_error_classification_broken_pipe_vs_cancelled_vs_single_bad_candidate() {
    let mut mkt = seed_index_market_28142();
    let eval = build_eval(&mkt.days, mkt.index);
    let fp_cfg = FingerprintConfig {
        sample_days: 60,
        ..FingerprintConfig::default()
    };
    let pool = ComputePool::new(2);

    let four_candidates = vec![
        "[steps]\noutput = 'cs_rank(ts_ret(close, 5))'".to_owned(),
        "[steps]\noutput = 'cs_rank(ts_ret(volume, 5))'".to_owned(),
        "[steps]\noutput = 'cs_rank(ts_std(close, 10))'".to_owned(),
        "[steps]\noutput = 'cs_rank(ts_std(volume, 10))'".to_owned(),
    ];

    let run_case = |data: &mut DataEngine, mode: ExactErrorMode| {
        let db_dir = tempdir().unwrap();
        let svc = FactorService::open_pool_default(db_dir.path().join("qsuite.db")).unwrap();
        let blobs_dir = svc.blobs_dir();
        let arena = svc
            .create_mining_arena(CreateMiningArenaInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps: 0.0,
                name: "gp-err-class-arena",
                description: "",
                universe: "000300.SH",
                benchmark: "000300.SH",
                min_list_days: 0,
                neutralize: "none",
                exec_price: "open",
                start_date: &mkt.days[270].to_string(),
                end_date: &mkt.days.last().unwrap().to_string(),
                ..Default::default()
            })
            .unwrap();
        // Seed one 250d factor (36 cols) so all 4 34-col candidates reliably enter ExactDedup.
        let (fid_err, _) = accept_real_llm_factor(
            &svc,
            arena.id,
            &blobs_dir,
            data,
            &eval,
            &fp_cfg,
            "hist_250",
            "[steps]\noutput = 'ts_mean(close, 250)'",
            250,
        );
        // Remove fingerprint so all 4 candidates deterministically bypass CurateScreen and enter
        // ExactDedup for error-classification testing (since canonical 250d fps now screen directly).
        svc.write_tx(|tx| {
            tx.execute(
                "DELETE FROM factor_fingerprints WHERE factor_id = ?1",
                [fid_err],
            )?;
            Ok(())
        })
        .unwrap();
        let cfg = base_gp_config(0.95, 5);
        let run = svc
            .create_gp_mining_run(CreateGpMiningRunInput {
                mining_arena_id: arena.id,
                name: "gp_err_class",
                config: &cfg,
                submitted_by: None,
            })
            .unwrap();
        let stop = AtomicBool::new(false);
        let pause = AtomicBool::new(false);
        let (res, exact_calls) = KernelSession::with_local_cache(data, &pool, |session| {
            let mut backend = RealDedupGpBackend {
                session,
                eval: eval.clone(),
                fp_cfg: fp_cfg.clone(),
                override_exprs: four_candidates.clone(),
                per_candidate_warmup: false,
                on_after_first_evo: None,
                on_after_first_screen: None,
                on_after_first_exact: None,
                exact_error_mode: mode,
                evo_calls: 0,
                screen_calls: 0,
                exact_calls: 0,
                exact_warmups: Vec::new(),
                seq: AtomicUsize::new(0),
            };
            let r = execute_gp_run(
                &svc,
                run.task_id,
                &mut backend,
                &blobs_dir,
                None,
                &stop,
                &pause,
                |_| Ok(()),
                None,
            );
            (r, backend.exact_calls)
        });
        let detail = svc
            .get_gp_mining_run_detail(run.task_id, Some(arena.id))
            .unwrap();
        (res, exact_calls, detail)
    };

    // Case 1: Persistent BrokenPipe -> MUST fail fast with Err(Storage), 1 ExactDedup call, 0 EvalFailed.
    let (res_bp, calls_bp, detail_bp) = run_case(&mut mkt.data, ExactErrorMode::AlwaysBrokenPipe);
    assert!(
        matches!(res_bp, Err(FactorServiceError::Storage(ref msg)) if msg.contains("broken pipe")),
        "persistent BrokenPipe must propagate Err(Storage), got: {res_bp:?}"
    );
    assert_eq!(
        calls_bp, 1,
        "BrokenPipe must fail fast without per-candidate retry loop"
    );
    assert_eq!(
        detail_bp
            .elites
            .iter()
            .filter(|e| e.outcome == GpEliteOutcome::EvalFailed)
            .count(),
        0,
        "BrokenPipe must never write spurious EvalFailed elites"
    );

    // Case 1b: Persistent ResourceLimitExceeded -> MUST fail fast with Err(Storage), 1 call, 0 EvalFailed.
    let (res_rl, calls_rl, detail_rl) =
        run_case(&mut mkt.data, ExactErrorMode::AlwaysResourceLimitExceeded);
    assert!(
        matches!(res_rl, Err(FactorServiceError::Storage(ref msg)) if msg.contains("memory limit")),
        "persistent ResourceLimitExceeded must propagate Err(Storage), got: {res_rl:?}"
    );
    assert_eq!(
        calls_rl, 1,
        "ResourceLimitExceeded must fail fast without per-candidate retry loop"
    );
    assert_eq!(
        detail_rl
            .elites
            .iter()
            .filter(|e| e.outcome == GpEliteOutcome::EvalFailed)
            .count(),
        0,
        "ResourceLimitExceeded must never write spurious EvalFailed elites"
    );

    // Case 2: Cancelled -> MUST preserve Ok(GpRunOutcome::Cancelled), 1 call, 0 EvalFailed.
    let (res_cancel, calls_cancel, detail_cancel) =
        run_case(&mut mkt.data, ExactErrorMode::AlwaysCancelled);
    assert_eq!(res_cancel.unwrap(), GpRunOutcome::Cancelled);
    assert_eq!(calls_cancel, 1);
    assert_eq!(
        detail_cancel
            .elites
            .iter()
            .filter(|e| e.outcome == GpEliteOutcome::EvalFailed)
            .count(),
        0
    );

    // Case 3: Single bad candidate (pos=0) -> isolated as EvalFailed, remaining 3 elites accepted!
    let (res_bad, calls_bad, detail_bad) =
        run_case(&mut mkt.data, ExactErrorMode::FailCandidatePos(0));
    assert_eq!(res_bad.unwrap(), GpRunOutcome::Completed);
    assert!(
        calls_bad >= 5,
        "expected batch + per-candidate isolation calls: {calls_bad}"
    );
    let eval_failed: Vec<_> = detail_bad
        .elites
        .iter()
        .filter(|e| e.outcome == GpEliteOutcome::EvalFailed)
        .collect();
    let accepted: Vec<_> = detail_bad
        .elites
        .iter()
        .filter(|e| e.outcome == GpEliteOutcome::Accepted)
        .collect();
    assert_eq!(eval_failed.len(), 1, "only pos=0 should be EvalFailed");
    assert_eq!(eval_failed[0].elite_index, 0);
    assert_eq!(
        accepted.len(),
        3,
        "remaining 3 valid elites must be preserved and accepted: {:?}",
        detail_bad.elites
    );
}

/// Parallel Blocker ② verification for `factor_sets.rs`:
/// Pre-stored mixed 34-col (20d) and 36-col (250d) fingerprints under the SAME `fp_config_hash`
/// on `000300.SH` must be reconciled to uniform dimensions at `max_warmup` before `CurateScreen`
/// so factor set build succeeds cleanly without dimension mismatch crashes.
#[test]
fn factor_set_build_reconciles_mixed_34_and_36_col_index_fingerprints() {
    use qsuite_factor_service::{
        CreateStudyInput, HoldoutCombinePolicy, PhaseKind, StudyPhaseBinding, StudySegmentInput,
    };
    use qsuite_research::FactorResearchExt;
    use rusqlite::params;

    let mut mkt = seed_index_market_28142();
    let eval = build_eval(&mkt.days, mkt.index);
    let fp_cfg = FingerprintConfig::default();
    let db_dir = tempdir().unwrap();
    let svc = FactorService::open_pool_default(db_dir.path().join("qsuite.db")).unwrap();
    let blobs_dir = svc.blobs_dir();

    let segments = [StudySegmentInput {
        name: "train".into(),
        start_date: mkt.days[270].to_string(),
        end_date: Some(mkt.days.last().unwrap().to_string()),
    }];
    let phases = [StudyPhaseBinding {
        phase_kind: PhaseKind::FactorScreening,
        segment_seq: 1,
    }];
    let study = svc
        .create_study(CreateStudyInput {
            name: "index-mixed-fs",
            description: "",
            market: "cn_a",
            bar_interval: "1d",
            universe: "000300.SH",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            fee_bps: 0.0,
            segments: &segments,
            phases: &phases,
            set_default: true,
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::default(),
        })
        .unwrap();

    // Insert 3 study factors with deliberately mixed stored fingerprint widths (34 vs 36 cols)
    // under the EXACT SAME `fp_config_hash` (FingerprintConfig::default()).
    let exprs = [
        (
            1i64,
            "[steps]\noutput = 'cs_rank(ts_mean(close, 20))'",
            20usize,
            34usize,
        ),
        (
            2i64,
            "[steps]\noutput = 'ts_mean(close, 250)'",
            250usize,
            34usize,
        ),
        (
            3i64,
            "[steps]\noutput = 'cs_rank(ts_ret(close, 5))'",
            5usize,
            34usize,
        ),
    ];
    for (fid, expr_toml, w, expected_cols) in exprs {
        let spec = FactorSpec::parse_toml(expr_toml).unwrap();
        let checked = check_factor(&spec).unwrap();
        let fields = qsuite_factor::FieldSet::from_factor(&spec).unwrap();
        let view = mkt
            .data
            .prepare_shared(&eval.data_request(w, fields).unwrap())
            .unwrap();
        let ctx = EvalContext(&view);
        let (_, sig) = ctx.evaluate_with_signal(&spec, &eval).unwrap();
        let (_, fp) = ctx
            .dedup_panel_and_fingerprint(&sig, checked.warmup_days, &eval, &fp_cfg)
            .unwrap();
        assert_eq!(fp.security_count, expected_cols);
        // Simulate pre-upgrade stale 36-col row on factor 2 so stale-dimension reconciliation
        // remains covered end-to-end.
        let fp = if fid == 2 {
            qsuite_factor_types::eval::FactorFingerprint {
                security_count: 36,
                data: vec![1; 36 * fp.sample_days],
                ..fp
            }
        } else {
            fp
        };
        let sha = FactorService::prepare_fingerprint_blob_in(&blobs_dir, &fp).unwrap();
        svc.write_tx(|tx| {
            tx.execute(
                "INSERT INTO factors(id,kind,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,source,created_at,updated_at)
                 VALUES(?1,'expr',?2,?3,?4,?5,'manual','2025-01-01','2025-01-01')",
                params![
                    fid,
                    expr_toml,
                    checked.expr_hash,
                    checked.canonical_hash,
                    checked.oriented_canonical_hash,
                ],
            )?;
            tx.execute(
                "INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at)
                 VALUES(?1,?2,'evaluated','manual','2025-01-01','2025-01-01')",
                params![study.id, fid],
            )?;
            FactorService::write_prepared_fingerprints_in(tx, &[(fid, &fp, sha.as_str())])?;
            Ok(())
        })
        .unwrap();
    }

    let detail = svc
        .create_study_factor_set(
            Some(&study.id.to_string()),
            &serde_json::from_value(serde_json::json!({
                "name": "mixed_index_dims",
                "spec": { "max_abs_rank_corr": 0.91 }
            }))
            .unwrap(),
        )
        .unwrap();
    let task_id = detail.set.build_task_id.unwrap();
    svc.write_tx(|tx| {
        tx.execute(
            "UPDATE tasks SET status = 'running' WHERE task_id = ?1",
            [task_id],
        )?;
        Ok(())
    })
    .unwrap();

    let pool = ComputePool::new(2);
    let built = KernelSession::with_local_cache(&mut mkt.data, &pool, |session| {
        svc.execute_study_factor_set_build_with_backend(task_id, session, None, &mut |_, _, _| {
            Ok(())
        })
        .expect("factor set build must reconcile mixed 34/36-col index fingerprints cleanly")
        .expect("completed factor set")
    });
    // Factor 1 (20d close) and Factor 2 (250d close) are >0.99 correlated so one folds into the other;
    // Factor 3 (5d ret) is orthogonal and remains -> exactly 2 factors selected!
    assert_eq!(
        built.factor_ids.len(),
        2,
        "expected 2 orthogonal factors after reconciling mixed 34/36-col index fingerprints: {:?}",
        built.factor_ids
    );
    assert!(built.factor_ids.contains(&3));

    // Step 2 (Entry C exact repro): Build {110d, 111d} first (creates 34-col fingerprints), then
    // add {200d, 250d} and build at max_abs_rank_corr = 0.99; compare against a cold build of
    // {110d, 111d, 200d, 250d} on a clean DB — both must succeed and retain only ID 1.
    let four_close = [
        (1i64, "[steps]\noutput = 'ts_mean(close, 110)'"),
        (2i64, "[steps]\noutput = 'ts_mean(close, 111)'"),
        (3i64, "[steps]\noutput = 'ts_mean(close, 200)'"),
        (4i64, "[steps]\noutput = 'ts_mean(close, 250)'"),
    ];
    let make_study = |svc: &FactorService, name: &str| {
        svc.create_study(CreateStudyInput {
            name,
            description: "",
            market: "cn_a",
            bar_interval: "1d",
            universe: "000300.SH",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            fee_bps: 0.0,
            segments: &segments,
            phases: &phases,
            set_default: true,
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::default(),
        })
        .unwrap()
    };
    let insert_factors = |svc: &FactorService, study_id: i64, items: &[(i64, &str)]| {
        for &(fid, expr_toml) in items {
            let spec = FactorSpec::parse_toml(expr_toml).unwrap();
            let checked = check_factor(&spec).unwrap();
            svc.write_tx(|tx| {
                tx.execute(
                    "INSERT INTO factors(id,kind,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,source,created_at,updated_at)
                     VALUES(?1,'expr',?2,?3,?4,?5,'manual','2025-01-01','2025-01-01')",
                    params![
                        fid,
                        expr_toml,
                        checked.expr_hash,
                        checked.canonical_hash,
                        checked.oriented_canonical_hash,
                    ],
                )?;
                tx.execute(
                    "INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at)
                     VALUES(?1,?2,'evaluated','manual','2025-01-01','2025-01-01')",
                    params![study_id, fid],
                )?;
                Ok(())
            })
            .unwrap();
        }
    };
    let build_set = |svc: &FactorService, study_id: i64, name: &str, data: &mut DataEngine| {
        let detail = svc
            .create_study_factor_set(
                Some(&study_id.to_string()),
                &serde_json::from_value(serde_json::json!({
                    "name": name,
                    "spec": { "max_abs_rank_corr": 0.99 }
                }))
                .unwrap(),
            )
            .unwrap();
        let tid = detail.set.build_task_id.unwrap();
        svc.write_tx(|tx| {
            tx.execute(
                "UPDATE tasks SET status = 'running' WHERE task_id = ?1",
                [tid],
            )?;
            Ok(())
        })
        .unwrap();
        KernelSession::with_local_cache(data, &pool, |session| {
            svc.execute_study_factor_set_build_with_backend(tid, session, None, &mut |_, _, _| {
                Ok(())
            })
            .unwrap()
            .unwrap()
        })
    };

    // Incremental build: {110d, 111d} first -> stores 34-col fps, then add {200d, 250d} and rebuild.
    let inc_dir = tempdir().unwrap();
    let inc_svc = FactorService::open_pool_default(inc_dir.path().join("qsuite.db")).unwrap();
    let inc_study = make_study(&inc_svc, "inc-index-fs");
    insert_factors(&inc_svc, inc_study.id, &four_close[..2]);
    let inc_first = build_set(&inc_svc, inc_study.id, "inc_110_111", &mut mkt.data);
    assert_eq!(inc_first.factor_ids, vec![1]);
    let fp_hash = EvalContext(
        &mkt.data
            .prepare_shared(
                &eval
                    .data_request(
                        111,
                        qsuite_factor::FieldSet::from_factor(
                            &FactorSpec::parse_toml(four_close[0].1).unwrap(),
                        )
                        .unwrap(),
                    )
                    .unwrap(),
            )
            .unwrap(),
    )
    .fingerprint_config_hash(&eval, &fp_cfg);
    let pre_fps = inc_svc.list_fingerprints(&fp_hash, &[1, 2]).unwrap();
    assert_eq!(pre_fps.len(), 2);
    assert!(pre_fps.iter().all(|r| r.security_count == 34));

    insert_factors(&inc_svc, inc_study.id, &four_close[2..]);
    let inc_second = build_set(&inc_svc, inc_study.id, "inc_110_111_200_250", &mut mkt.data);

    // Cold build on clean store with all 4 factors at once.
    let cold_dir = tempdir().unwrap();
    let cold_svc = FactorService::open_pool_default(cold_dir.path().join("qsuite.db")).unwrap();
    let cold_study = make_study(&cold_svc, "cold-index-fs");
    insert_factors(&cold_svc, cold_study.id, &four_close);
    let cold_built = build_set(&cold_svc, cold_study.id, "cold_all_four", &mut mkt.data);

    assert_eq!(cold_built.factor_ids, vec![1]);
    assert_eq!(
        inc_second.factor_ids, cold_built.factor_ids,
        "incremental factor_set build with mixed 34/36-col history must match cold build"
    );
}

/// Blocker ④:
/// Rewriting `ts_sma(close, 5, 2)` across `window_probe.grid = [1, 5, 10, 100]` produces illegal
/// `ts_sma(close, 1, 2)` (`n=1 < m=2`). GP window_probe must skip ONLY the illegal variant,
/// still probe `[10, 100]` for `ts_sma(close, 5, 2)`, keep `[1, 10, 100]` intact for a peer
/// candidate `ts_mean(close, 5)`, and complete cleanly without `Err(Factor(TypeError))`.
#[test]
fn gp_window_probe_skips_illegal_ts_sma_variant_without_aborting_valid_windows_or_peers() {
    let mut mkt = seed_index_market_28142();
    let eval = build_eval(&mkt.days, mkt.index);
    let fp_cfg = FingerprintConfig {
        sample_days: 60,
        ..FingerprintConfig::default()
    };
    let db_dir = tempdir().unwrap();
    let svc = FactorService::open_pool_default(db_dir.path().join("qsuite.db")).unwrap();
    let blobs_dir = svc.blobs_dir();
    let arena = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "gp-probe-illegal-variant",
            description: "",
            universe: "000300.SH",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: &mkt.days[270].to_string(),
            end_date: &mkt.days.last().unwrap().to_string(),
            ..Default::default()
        })
        .unwrap();

    // Seed two explicit single-window factors in a separate seed arena so GP `seed_only`
    // evolution loads BOTH `ts_sma(close, 5, 2)` and `ts_mean(close, 5)` into the Hall of Fame
    // without triggering `HashDup` in the target arena.
    let seed_arena = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "gp-probe-seed-source",
            description: "",
            universe: "000300.SH",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: &mkt.days[270].to_string(),
            end_date: &mkt.days.last().unwrap().to_string(),
            ..Default::default()
        })
        .unwrap();
    let ts_sma_toml = "[steps]\noutput = 'ts_sma(close, 5, 2)'";
    let ts_mean_toml = "[steps]\noutput = 'ts_mean(close, 5)'";
    let (sma_fid, _) = accept_real_llm_factor(
        &svc,
        seed_arena.id,
        &blobs_dir,
        &mut mkt.data,
        &eval,
        &fp_cfg,
        "seed_ts_sma",
        ts_sma_toml,
        20,
    );
    let (mean_fid, _) = accept_real_llm_factor(
        &svc,
        seed_arena.id,
        &blobs_dir,
        &mut mkt.data,
        &eval,
        &fp_cfg,
        "seed_ts_mean",
        ts_mean_toml,
        20,
    );

    let mut cfg = base_gp_config(0.95, 2);
    cfg.seed.mode = GpSeedMode::SeedOnly;
    cfg.seed.source = GpSeedSource::Explicit;
    cfg.seed.seed_factor_ids = vec![sma_fid, mean_fid];
    cfg.evolution.population_size = 10;
    cfg.evolution.generations = 1;
    cfg.evolution.elitism_count = 2;
    cfg.quality_gate.min_rank_ic_mean = 0.35;
    cfg.quality_gate.min_positive_year_ratio = Some(0.0);
    cfg.quality_gate.max_single_year_pnl_share = Some(1.0);
    cfg.quality_gate.min_coverage_ratio = 0.0;
    cfg.quality_gate.min_rank_autocorr_1d = None;
    cfg.window_probe = WindowProbeConfig {
        enabled: true,
        grid: vec![1, 5, 10, 100],
        require_neighbor_support: false,
    };

    let run = svc
        .create_gp_mining_run(CreateGpMiningRunInput {
            mining_arena_id: arena.id,
            name: "gp_probe_ts_sma_skip_illegal",
            config: &cfg,
            submitted_by: None,
        })
        .unwrap();

    struct ProbeRealBackend<'a, 'b> {
        session: &'a mut KernelSession<'b>,
        eval: EvalConfig,
        fp_cfg: FingerprintConfig,
        probe_dispatched_exprs: Vec<String>,
    }

    impl KernelBackend for ProbeRealBackend<'_, '_> {
        fn execute_request(
            &mut self,
            req: ComputeRequest,
            stop: &AtomicBool,
        ) -> Result<ComputeResponse, ProtoError> {
            match req {
                ComputeRequest::EvalGpBatch(batch) => {
                    let meta = ContextMeta {
                        warmup_days: batch.warmup_days,
                        fp_config_hash: "unused".into(),
                        panel_scope: "unused".into(),
                        expected_dims: (34, 60),
                    };
                    let items = batch
                        .items
                        .into_iter()
                        .map(|item| {
                            let is_target = item.expr_toml.contains("ts_sma(close, 5, 2)")
                                || item.expr_toml.contains("ts_mean(close, 5)");
                            EvalGpBatchItemResult {
                                key_id: item.key_id,
                                metrics: Ok(GpFastMetrics {
                                    coverage_ratio: 0.95,
                                    max_tie_ratio: 0.02,
                                    ic_periods: 180,
                                    rank_ic_mean: Some(if is_target { 0.25 } else { 0.05 }),
                                    rank_ic_std: Some(0.05),
                                    rank_ic_ann_ir: Some(if is_target { 4.0 } else { 1.0 }),
                                    pos_subperiod_ratio: 0.80,
                                    rank_autocorr_1d: Some(0.80),
                                    viable: true,
                                }),
                                fingerprint: None,
                            }
                        })
                        .collect();
                    Ok(ComputeResponse::GpBatchEvaluated(EvalGpBatchOutput {
                        meta,
                        items,
                        perf: DataEnginePerf::default(),
                        batch: EvalBatchPerf::default(),
                        blobs: Vec::new(),
                    }))
                }
                ComputeRequest::EvalCandidates(batch) if !batch.probe => {
                    // Return near-miss Gate-1 failures (raw_rank_ic_mean = 0.25 >= 0.35 * 0.5,
                    // failing LowRankIc) so BOTH `ts_sma(close, 5, 2)` and `ts_mean(close, 5)`
                    // trigger window_probe.
                    let mut items = Vec::with_capacity(batch.items.len());
                    let mut last_meta = None;
                    for item in batch.items {
                        let spec = FactorSpec::parse_toml(&item.expr_toml)?;
                        let checked = check_factor(&spec)?;
                        let fields = qsuite_factor::FieldSet::from_factor(&spec)?;
                        let view = self.session.data.prepare_shared(
                            &self.eval.data_request(checked.warmup_days, fields).unwrap(),
                        )?;
                        let ctx = EvalContext(&view);
                        let (mut report, _) = ctx.evaluate_with_signal(&spec, &self.eval)?;
                        report.rank_ic.mean = Some(0.25);
                        report.rank_ic.annualized_ir = Some(2.0);
                        last_meta = Some(ContextMeta {
                            warmup_days: view.max_warmup_days,
                            panel_scope: ctx.panel_cache_scope(&self.eval),
                            fp_config_hash: ctx.fingerprint_config_hash(&self.eval, &self.fp_cfg),
                            expected_dims: ctx.fingerprint_dimensions(&self.fp_cfg),
                        });
                        items.push(EvalCandidateResult {
                            key_id: item.key_id,
                            expr_toml: item.expr_toml,
                            unflipped_toml: None,
                            raw_rank_ic_mean: Some(0.25),
                            evaluation: Ok(Some(CandidateEvaluation {
                                report,
                                verdict: QualityVerdict {
                                    passed: false,
                                    coverage_ratio: 0.95,
                                    positive_period_ratio: 0.80,
                                    positive_month_ratio: None,
                                    max_single_month_pnl_share: None,
                                    max_single_period_share: 0.25,
                                    failures: vec![
                                        qsuite_worker_proto::QualityFailure::LowRankIcIr,
                                    ],
                                },
                                health: SignalHealthSummary {
                                    valid_days: 200,
                                    coverage_ratio: 0.95,
                                    max_tie_ratio: 0.02,
                                    rank_autocorr_1d: Some(0.80),
                                    max_pos_rank_ic: 0.25,
                                    max_pos_rank_ic_t_stat: 3.0,
                                    max_abs_rank_ic: 0.25,
                                    max_abs_rank_ic_t_stat: 3.0,
                                },
                                universe_avg: 34.0,
                                fingerprint: None,
                            })),
                        });
                    }
                    Ok(ComputeResponse::CandidatesEvaluated(EvalCandidatesOutput {
                        meta: last_meta.unwrap(),
                        items,
                        perf: DataEnginePerf::default(),
                        batch: EvalBatchPerf::default(),
                        memory: None,
                        blobs: Vec::new(),
                    }))
                }
                ComputeRequest::EvalCandidates(batch) => {
                    // Record all probe items and execute them on the REAL `KernelSession`
                    // (including `kernel.rs:1827-1844` `check_factor`!), which would immediately
                    // return `Err(ProtoError::Factor(TypeError))` if `ts_sma(close, 1, 2)` leaked in.
                    for item in &batch.items {
                        self.probe_dispatched_exprs.push(item.expr_toml.clone());
                    }
                    self.session
                        .execute(ComputeRequest::EvalCandidates(batch), stop)
                }
                other => self.session.execute(other, stop),
            }
        }
    }

    let pool = ComputePool::new(2);
    let stop = AtomicBool::new(false);
    let pause = AtomicBool::new(false);
    let (outcome, dispatched) = KernelSession::with_local_cache(&mut mkt.data, &pool, |session| {
        let mut backend = ProbeRealBackend {
            session,
            eval: eval.clone(),
            fp_cfg: fp_cfg.clone(),
            probe_dispatched_exprs: Vec::new(),
        };
        let out = execute_gp_run(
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
        .expect("GP window_probe must skip illegal ts_sma(close, 1, 2) without crashing");
        (out, backend.probe_dispatched_exprs)
    });

    assert_eq!(outcome, GpRunOutcome::Completed);
    // Illegal variant ts_sma(close, 1, 2) MUST NOT be dispatched.
    assert!(
        !dispatched.iter().any(|e| e.contains("ts_sma(close, 1, 2)")),
        "illegal ts_sma(close, 1, 2) must be skipped: {dispatched:?}"
    );
    // Valid ts_sma variants [10, 100] MUST be dispatched and evaluated on real kernel.
    assert!(
        dispatched
            .iter()
            .any(|e| e.contains("ts_sma(close, 10, 2)")),
        "valid ts_sma(close, 10, 2) must still be probed: {dispatched:?}"
    );
    assert!(
        dispatched
            .iter()
            .any(|e| e.contains("ts_sma(close, 100, 2)")),
        "valid ts_sma(close, 100, 2) must still be probed: {dispatched:?}"
    );
    // Peer candidate ts_mean(close, 5) MUST retain its full search range [1, 10, 100].
    assert!(
        dispatched.iter().any(|e| e.contains("ts_mean(close, 1)")),
        "peer ts_mean(close, 1) must not be affected: {dispatched:?}"
    );
    assert!(
        dispatched.iter().any(|e| e.contains("ts_mean(close, 10)")),
        "peer ts_mean(close, 10) must not be affected: {dispatched:?}"
    );
    assert!(
        dispatched.iter().any(|e| e.contains("ts_mean(close, 100)")),
        "peer ts_mean(close, 100) must not be affected: {dispatched:?}"
    );
    // Both target elites must be audited (not 0 elites / 0 rejections).
    let detail = svc
        .get_gp_mining_run_detail(run.task_id, Some(arena.id))
        .unwrap();
    assert!(
        detail.elites.len() >= 2,
        "target elites must be recorded, got {}",
        detail.elites.len()
    );
    assert!(
        detail
            .elites
            .iter()
            .any(|e| e.expr_toml.contains("ts_sma(close, 5, 2)")),
        "ts_sma elite must be audited: {:?}",
        detail.elites
    );
    assert!(
        detail
            .elites
            .iter()
            .any(|e| e.expr_toml.contains("ts_mean(close, 5)")),
        "ts_mean elite must be audited: {:?}",
        detail.elites
    );
    let rejs = svc
        .list_arena_rejections(
            &arena.name,
            &qsuite_factor_service::ArenaRejectionQuery {
                limit: 50,
                ..Default::default()
            },
        )
        .unwrap();
    assert!(
        !rejs.items.is_empty(),
        "failed window_probe elites must be recorded in arena rejections"
    );
}

/// Shared harness for R2 concurrent admission regression (`second_commit` & `second_idx_commit`):
/// GP evaluates two orthogonal candidates: `[cs_rank(ts_mean(close, 110)), cs_rank(ts_mean(amount, 10))]`
/// with threshold `0.97`. After Gate-2 snapshot + initial screening and BEFORE candidate 0 commits,
/// a concurrent writer accepts LLM `ts_mean(amount, 11)` via `save_mined_factor`.
/// Candidate 0 (`close`) rechecks the delta and commits (`Accepted`), and candidate 1 (`amount`)
/// MUST ALSO independently recheck the same concurrent delta (NOT skipped due to shared checked set)
/// and be rejected as `Gate2Dup`, leaving exactly 2 accepted factors in the arena.
fn assert_second_survivor_rechecks_concurrent_delta(index_universe: bool) {
    let mut mkt = seed_index_market_28142();
    let mut eval = build_eval(&mkt.days, mkt.index);
    let universe_str = if index_universe {
        "000300.SH"
    } else {
        eval.universe = UniverseSpec::AllStock;
        "all-stock"
    };
    let fp_cfg = FingerprintConfig {
        sample_days: 60,
        ..FingerprintConfig::default()
    };
    let db_dir = tempdir().unwrap();
    let svc = FactorService::open_pool_default(db_dir.path().join("qsuite.db")).unwrap();
    let blobs_dir = svc.blobs_dir();
    let arena = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: if index_universe {
                "gp-second-idx-commit"
            } else {
                "gp-second-commit"
            },
            description: "",
            universe: universe_str,
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: &mkt.days[270].to_string(),
            end_date: &mkt.days.last().unwrap().to_string(),
            ..Default::default()
        })
        .unwrap();

    let cand0_close = "[steps]\noutput = 'cs_rank(ts_mean(close, 110))'";
    let cand1_amount = "[steps]\noutput = 'cs_rank(ts_mean(amount, 10))'";
    let concurrent_llm_amount = "[steps]\noutput = 'ts_mean(amount, 11)'";
    let inserted_llm_id = Arc::new(Mutex::new(None::<i64>));
    let inserted_llm_hook = inserted_llm_id.clone();

    let cfg = base_gp_config(0.97, 5);
    let run = svc
        .create_gp_mining_run(CreateGpMiningRunInput {
            mining_arena_id: arena.id,
            name: if index_universe {
                "gp_second_idx_commit"
            } else {
                "gp_second_commit"
            },
            config: &cfg,
            submitted_by: None,
        })
        .unwrap();

    let pool = ComputePool::new(2);
    let stop = AtomicBool::new(false);
    let pause = AtomicBool::new(false);
    let outcome = KernelSession::with_local_cache(&mut mkt.data, &pool, |session| {
        let mut backend = RealDedupGpBackend {
            session,
            eval: eval.clone(),
            fp_cfg: fp_cfg.clone(),
            override_exprs: vec![cand0_close.into(), cand1_amount.into()],
            per_candidate_warmup: false,
            on_after_first_evo: None,
            on_after_first_screen: Some(Box::new(|data: &mut DataEngine| {
                // Concurrent LLM admission right after Gate-2 initial screening and before commit.
                // On index universe, evaluate at 250d (36 cols) to also exercise 34-vs-36 width
                // alignment during the second survivor's commit-time delta recheck.
                let llm_warmup = if index_universe { 250 } else { 11 };
                let (fid, cols) = accept_real_llm_factor(
                    &svc,
                    arena.id,
                    &blobs_dir,
                    data,
                    &eval,
                    &fp_cfg,
                    "concurrent_llm_amount_11",
                    concurrent_llm_amount,
                    llm_warmup,
                );
                assert_eq!(cols, if index_universe { 34 } else { 36 });
                *inserted_llm_hook.lock().unwrap() = Some(fid);
            })),
            on_after_first_exact: None,
            exact_error_mode: ExactErrorMode::None,
            evo_calls: 0,
            screen_calls: 0,
            exact_calls: 0,
            exact_warmups: Vec::new(),
            seq: AtomicUsize::new(0),
        };
        let out = execute_gp_run(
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
        assert!(
            backend.exact_calls >= 1,
            "second survivor must run ExactDedup against concurrent LLM factor"
        );
        out
    });
    assert_eq!(outcome, GpRunOutcome::Completed);

    let llm_fid = inserted_llm_id
        .lock()
        .unwrap()
        .expect("concurrent LLM hook must have executed");
    let detail = svc
        .get_gp_mining_run_detail(run.task_id, Some(arena.id))
        .unwrap();
    let e0 = detail
        .elites
        .iter()
        .find(|e| e.elite_index == 0)
        .expect("elite 0");
    let e1 = detail
        .elites
        .iter()
        .find(|e| e.elite_index == 1)
        .expect("elite 1");
    assert_eq!(
        e0.outcome,
        GpEliteOutcome::Accepted,
        "first candidate (close) must be Accepted: {e0:?}"
    );
    assert_eq!(
        e1.outcome,
        GpEliteOutcome::Gate2Dup,
        "second candidate (amount) must independently recheck concurrent delta and be Gate2Dup: {e1:?}"
    );
    let diag1: serde_json::Value = serde_json::from_str(&e1.diagnostic_json).unwrap();
    assert_eq!(
        diag1["historical_conflict"]["factor_id"].as_i64(),
        Some(llm_fid),
        "second candidate conflict must attribute to concurrent LLM factor {llm_fid}: {diag1}"
    );
    let corr1 = diag1["historical_conflict"]["abs_corr"].as_f64().unwrap();
    assert!(
        corr1 >= 0.97,
        "expected abs_corr >= 0.97 against ts_mean(amount, 11), got {corr1}"
    );

    let final_accepted = svc.accepted_factor_ids_in_arena(arena.id).unwrap();
    assert_eq!(
        final_accepted.len(),
        2,
        "arena must contain exactly 2 accepted factors (LLM amount + GP close), not 3: {final_accepted:?}"
    );
    assert!(final_accepted.contains(&llm_fid));
    assert!(final_accepted.contains(&e0.factor_id.expect("elite 0 factor_id")));
}

#[test]
fn gp_second_commit_rechecks_concurrent_delta_all_stock() {
    assert_second_survivor_rechecks_concurrent_delta(false);
}

#[test]
fn gp_second_idx_commit_rechecks_concurrent_delta_index() {
    assert_second_survivor_rechecks_concurrent_delta(true);
}

/// R3 Item 1: No-checkpoint random-population GP run evolving 2 full generations (threshold 0.97)
/// with concurrent LLM admission (`ts_mean(amount, 11)`) right before commit: first survivor
/// (`close`) is Accepted, second survivor (`amount`, corr ~0.999) MUST be rejected as Gate2Dup,
/// leaving exactly 2 accepted factors in the arena.
#[test]
fn gp_random_two_gen_no_checkpoint_rechecks_concurrent_delta() {
    let mut mkt = seed_index_market_28142();
    let mut eval = build_eval(&mkt.days, mkt.index);
    eval.universe = UniverseSpec::AllStock;
    let fp_cfg = FingerprintConfig {
        sample_days: 60,
        ..FingerprintConfig::default()
    };
    let db_dir = tempdir().unwrap();
    let svc = FactorService::open_pool_default(db_dir.path().join("qsuite.db")).unwrap();
    let blobs_dir = svc.blobs_dir();
    let arena = svc
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "gp-random-2gen-no-ckpt",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: &mkt.days[270].to_string(),
            end_date: &mkt.days.last().unwrap().to_string(),
            ..Default::default()
        })
        .unwrap();

    let mut cfg = base_gp_config(0.97, 5);
    cfg.seed.mode = GpSeedMode::Random;
    cfg.evolution.generations = 2;
    cfg.evolution.population_size = 10;
    let run = svc
        .create_gp_mining_run(CreateGpMiningRunInput {
            mining_arena_id: arena.id,
            name: "gp_random_2gen_no_ckpt",
            config: &cfg,
            submitted_by: None,
        })
        .unwrap();

    let inserted_llm_id = Arc::new(Mutex::new(None::<i64>));
    let inserted_llm_hook = inserted_llm_id.clone();
    let pool = ComputePool::new(2);
    let stop = AtomicBool::new(false);
    let pause = AtomicBool::new(false);
    let outcome = KernelSession::with_local_cache(&mut mkt.data, &pool, |session| {
        let mut backend = RealDedupGpBackend {
            session,
            eval: eval.clone(),
            fp_cfg: fp_cfg.clone(),
            override_exprs: vec![
                "[steps]\noutput = 'cs_rank(ts_mean(close, 110))'".into(),
                "[steps]\noutput = 'cs_rank(ts_mean(amount, 10))'".into(),
            ],
            per_candidate_warmup: false,
            on_after_first_evo: None,
            on_after_first_screen: Some(Box::new(|data: &mut DataEngine| {
                let (fid, _) = accept_real_llm_factor(
                    &svc,
                    arena.id,
                    &blobs_dir,
                    data,
                    &eval,
                    &fp_cfg,
                    "concurrent_llm_amount_11_2gen",
                    "[steps]\noutput = 'ts_mean(amount, 11)'",
                    11,
                );
                *inserted_llm_hook.lock().unwrap() = Some(fid);
            })),
            on_after_first_exact: None,
            exact_error_mode: ExactErrorMode::None,
            evo_calls: 0,
            screen_calls: 0,
            exact_calls: 0,
            exact_warmups: Vec::new(),
            seq: AtomicUsize::new(0),
        };
        execute_gp_run(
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
        .unwrap()
    });
    assert_eq!(outcome, GpRunOutcome::Completed);

    let detail = svc
        .get_gp_mining_run_detail(run.task_id, Some(arena.id))
        .unwrap();
    assert_eq!(
        detail.generations.len(),
        2,
        "random population must evolve 2 full generations without checkpoint"
    );
    let llm_fid = inserted_llm_id.lock().unwrap().unwrap();
    let e0 = detail.elites.iter().find(|e| e.elite_index == 0).unwrap();
    let e1 = detail.elites.iter().find(|e| e.elite_index == 1).unwrap();
    assert_eq!(e0.outcome, GpEliteOutcome::Accepted);
    assert_eq!(e1.outcome, GpEliteOutcome::Gate2Dup);
    let diag1: serde_json::Value = serde_json::from_str(&e1.diagnostic_json).unwrap();
    assert_eq!(
        diag1["historical_conflict"]["factor_id"].as_i64(),
        Some(llm_fid)
    );
    assert!(diag1["historical_conflict"]["abs_corr"].as_f64().unwrap() >= 0.99);
    assert_eq!(svc.accepted_factor_ids_in_arena(arena.id).unwrap().len(), 2);
}

/// R3 Coverage & Edge-Case Verification for `gp.rs`:
/// 1) Cross-bucket (34-col vs 36-col) AND same-bucket intra-batch dedup (`gp.rs:729-737, 793-805`)
///    plus corrupted historical factor TOML skip during `ExactDedup` (`gp.rs:1076-1078`).
/// 2) All `is_isolatable_candidate_proto_error` variants (`FactorError::TypeError`,
///    `EvalError::InvalidConfig`, `Invalid("candidate hash")` isolated; `EvalError::DataError`
///    and `Invalid(other)` propagated) AND surviving intra-pair dedup after isolating pos 0
///    (`gp.rs:1012-1020, 1185-1210`).
#[test]
fn gp_cross_bucket_intra_bad_hist_and_exact_error_variants() {
    use rusqlite::params;

    let mut mkt = seed_index_market_28142();
    let eval = build_eval(&mkt.days, mkt.index);
    let fp_cfg = FingerprintConfig {
        sample_days: 60,
        ..FingerprintConfig::default()
    };
    let pool = ComputePool::new(2);
    let stop = AtomicBool::new(false);
    let pause = AtomicBool::new(false);

    // Part A: Mixed 34-col (20d, 21d) + 36-col (250d) candidates in SAME Gate-1 batch + 1 corrupt
    // historical factor in SQLite (no fingerprint -> routed directly to ExactDedup and skipped).
    let db_a = tempdir().unwrap();
    let svc_a = FactorService::open_pool_default(db_a.path().join("qsuite.db")).unwrap();
    let blobs_a = svc_a.blobs_dir();
    let arena_a = svc_a
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "gp-cross-bucket-intra",
            description: "",
            universe: "000300.SH",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: &mkt.days[270].to_string(),
            end_date: &mkt.days.last().unwrap().to_string(),
            ..Default::default()
        })
        .unwrap();
    // Accept a historical factor then corrupt its stored expr_toml and remove its fingerprint so
    // GP ExactDedup routes it directly as missing-fp and exercises invalid historical factor skip.
    let (bad_hist_fid, _) = accept_real_llm_factor(
        &svc_a,
        arena_a.id,
        &blobs_a,
        &mut mkt.data,
        &eval,
        &fp_cfg,
        "corrupt_hist_seed",
        "[steps]\noutput = 'ts_mean(volume, 20)'",
        20,
    );
    let corrupt_before_review = || {
        svc_a.write_tx(|tx| {
            tx.execute(
                "UPDATE factors SET expr_toml = ?1 WHERE id = ?2",
                params!["[steps]\noutput = 'unknown_bad_op(close)'", bad_hist_fid],
            )?;
            tx.execute(
                "DELETE FROM factor_fingerprints WHERE factor_id = ?1 AND end_date = ?2",
                params![bad_hist_fid, arena_a.end_date],
            )?;
            Ok(())
        })
    };

    let cfg_a = base_gp_config(0.91, 5);
    let run_a = svc_a
        .create_gp_mining_run(CreateGpMiningRunInput {
            mining_arena_id: arena_a.id,
            name: "gp_cross_bucket_intra",
            config: &cfg_a,
            submitted_by: None,
        })
        .unwrap();
    let out_a = KernelSession::with_local_cache(&mut mkt.data, &pool, |session| {
        let mut backend = RealDedupGpBackend {
            session,
            eval: eval.clone(),
            fp_cfg: fp_cfg.clone(),
            override_exprs: vec![
                "[steps]\noutput = 'cs_rank(ts_mean(close, 20))'".into(),
                "[steps]\noutput = 'cs_rank(ts_mean(close, 21))'".into(),
                "[steps]\noutput = 'cs_rank(ts_mean(close, 250))'".into(),
            ],
            per_candidate_warmup: true,
            on_after_first_evo: None,
            on_after_first_screen: None,
            on_after_first_exact: None,
            exact_error_mode: ExactErrorMode::None,
            evo_calls: 0,
            screen_calls: 0,
            exact_calls: 0,
            exact_warmups: Vec::new(),
            seq: AtomicUsize::new(0),
        };
        execute_gp_run(
            &svc_a,
            run_a.task_id,
            &mut backend,
            &blobs_a,
            None,
            &stop,
            &pause,
            |_| corrupt_before_review(),
            None,
        )
        .unwrap()
    });
    assert_eq!(out_a, GpRunOutcome::Completed);
    let detail_a = svc_a
        .get_gp_mining_run_detail(run_a.task_id, Some(arena_a.id))
        .unwrap();
    assert_eq!(
        detail_a
            .elites
            .iter()
            .find(|e| e.elite_index == 0)
            .unwrap()
            .outcome,
        GpEliteOutcome::Accepted
    );
    assert_eq!(
        detail_a
            .elites
            .iter()
            .find(|e| e.elite_index == 1)
            .unwrap()
            .outcome,
        GpEliteOutcome::Gate2Dup,
        "same-bucket correlated sibling must be caught via intra match"
    );
    assert_eq!(
        detail_a
            .elites
            .iter()
            .find(|e| e.elite_index == 2)
            .unwrap()
            .outcome,
        GpEliteOutcome::Gate2Dup,
        "cross-bucket 36-col sibling must be caught via cross-bucket intra pair"
    );

    // Part B: Error classification variants + surviving intra-pair check after isolating pos 0.
    let run_err_case = |data: &mut DataEngine, mode: ExactErrorMode| {
        let db_dir = tempdir().unwrap();
        let svc = FactorService::open_pool_default(db_dir.path().join("qsuite.db")).unwrap();
        let blobs_dir = svc.blobs_dir();
        let arena = svc
            .create_mining_arena(CreateMiningArenaInput {
                market: "cn_a",
                bar_interval: "1d",
                fee_bps: 0.0,
                name: "gp-err-variants",
                description: "",
                universe: "000300.SH",
                benchmark: "000300.SH",
                min_list_days: 0,
                neutralize: "none",
                exec_price: "open",
                start_date: &mkt.days[270].to_string(),
                end_date: &mkt.days.last().unwrap().to_string(),
                ..Default::default()
            })
            .unwrap();
        // Seed one 250d factor so all candidates enter ExactDedup, and include two correlated
        // surviving candidates (pos 1 & 2) so surviving_intra runs after isolating pos 0.
        let (fid_var, _) = accept_real_llm_factor(
            &svc,
            arena.id,
            &blobs_dir,
            data,
            &eval,
            &fp_cfg,
            "hist_250_close",
            "[steps]\noutput = 'ts_mean(close, 250)'",
            250,
        );
        svc.write_tx(|tx| {
            tx.execute(
                "DELETE FROM factor_fingerprints WHERE factor_id = ?1",
                [fid_var],
            )?;
            Ok(())
        })
        .unwrap();
        let cfg = base_gp_config(0.91, 5);
        let run = svc
            .create_gp_mining_run(CreateGpMiningRunInput {
                mining_arena_id: arena.id,
                name: "gp_err_variants",
                config: &cfg,
                submitted_by: None,
            })
            .unwrap();
        let (res, exact_calls) = KernelSession::with_local_cache(data, &pool, |session| {
            let mut backend = RealDedupGpBackend {
                session,
                eval: eval.clone(),
                fp_cfg: fp_cfg.clone(),
                override_exprs: vec![
                    "[steps]\noutput = 'cs_rank(ts_ret(close, 5))'".into(),
                    "[steps]\noutput = 'cs_rank(ts_mean(volume, 20))'".into(),
                    "[steps]\noutput = 'cs_rank(ts_mean(volume, 21))'".into(),
                ],
                per_candidate_warmup: false,
                on_after_first_evo: None,
                on_after_first_screen: None,
                on_after_first_exact: None,
                exact_error_mode: mode,
                evo_calls: 0,
                screen_calls: 0,
                exact_calls: 0,
                exact_warmups: Vec::new(),
                seq: AtomicUsize::new(0),
            };
            let r = execute_gp_run(
                &svc,
                run.task_id,
                &mut backend,
                &blobs_dir,
                None,
                &stop,
                &pause,
                |_| Ok(()),
                None,
            );
            (r, backend.exact_calls)
        });
        let detail = svc
            .get_gp_mining_run_detail(run.task_id, Some(arena.id))
            .unwrap();
        (res, exact_calls, detail)
    };

    // Isolatable variants: Factor(TypeError), Eval(InvalidConfig), Invalid("candidate hash").
    for mode in [
        ExactErrorMode::FailCandidatePosFactorTypeError(0),
        ExactErrorMode::FailCandidatePosEvalInvalidConfig(0),
        ExactErrorMode::FailCandidatePosCandidateHash(0),
    ] {
        let (res, calls, detail) = run_err_case(&mut mkt.data, mode);
        assert_eq!(res.unwrap(), GpRunOutcome::Completed);
        assert!(
            calls >= 4,
            "expected batch + per-candidate + surviving intra calls: {calls}"
        );
        assert_eq!(
            detail
                .elites
                .iter()
                .find(|e| e.elite_index == 0)
                .unwrap()
                .outcome,
            GpEliteOutcome::EvalFailed
        );
        assert_eq!(
            detail
                .elites
                .iter()
                .find(|e| e.elite_index == 1)
                .unwrap()
                .outcome,
            GpEliteOutcome::Accepted
        );
        assert_eq!(
            detail
                .elites
                .iter()
                .find(|e| e.elite_index == 2)
                .unwrap()
                .outcome,
            GpEliteOutcome::Gate2Dup,
            "surviving intra-batch pair (1, 2) must be checked after isolating pos 0"
        );
    }

    // Non-isolatable variants: Eval(DataError) & Invalid(other) must propagate Err immediately.
    let (res_de, calls_de, _) = run_err_case(&mut mkt.data, ExactErrorMode::AlwaysEvalDataError);
    assert!(res_de.is_err());
    assert_eq!(calls_de, 1);

    let (res_inv, calls_inv, _) = run_err_case(&mut mkt.data, ExactErrorMode::AlwaysInvalidOther);
    assert!(res_inv.is_err());
    assert_eq!(calls_inv, 1);
}

/// R3 Coverage for commit-loop `GpCommitAttempt::HashDup` and `delta_failed_err -> EvalFailed`
/// branches (`gp.rs:2530-2555, 2720-2755`).
#[test]
fn gp_commit_loop_handles_concurrent_hash_dup_and_delta_eval_failed() {
    let mut mkt = seed_index_market_28142();
    let eval = build_eval(&mkt.days, mkt.index);
    let fp_cfg = FingerprintConfig {
        sample_days: 60,
        ..FingerprintConfig::default()
    };
    let pool = ComputePool::new(2);
    let stop = AtomicBool::new(false);
    let pause = AtomicBool::new(false);

    // Case 1: Concurrent writer inserts the EXACT same expression as candidate 0 before commit ->
    // commit transaction catches `GpCommitAttempt::HashDup` cleanly without re-inserting.
    let db_hd = tempdir().unwrap();
    let svc_hd = FactorService::open_pool_default(db_hd.path().join("qsuite.db")).unwrap();
    let blobs_hd = svc_hd.blobs_dir();
    let arena_hd = svc_hd
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "gp-commit-hashdup",
            description: "",
            universe: "000300.SH",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: &mkt.days[270].to_string(),
            end_date: &mkt.days.last().unwrap().to_string(),
            ..Default::default()
        })
        .unwrap();
    let same_expr = "[steps]\noutput = 'cs_rank(ts_mean(close, 110))'";
    let other_expr = "[steps]\noutput = 'cs_rank(ts_ret(close, 5))'";
    let cfg_hd = base_gp_config(0.95, 5);
    let run_hd = svc_hd
        .create_gp_mining_run(CreateGpMiningRunInput {
            mining_arena_id: arena_hd.id,
            name: "gp_commit_hashdup",
            config: &cfg_hd,
            submitted_by: None,
        })
        .unwrap();
    let out_hd = KernelSession::with_local_cache(&mut mkt.data, &pool, |session| {
        let mut backend = RealDedupGpBackend {
            session,
            eval: eval.clone(),
            fp_cfg: fp_cfg.clone(),
            override_exprs: vec![same_expr.into(), other_expr.into()],
            per_candidate_warmup: false,
            on_after_first_evo: None,
            on_after_first_screen: Some(Box::new(|data: &mut DataEngine| {
                accept_real_llm_factor(
                    &svc_hd,
                    arena_hd.id,
                    &blobs_hd,
                    data,
                    &eval,
                    &fp_cfg,
                    "concurrent_exact_dup",
                    same_expr,
                    110,
                );
            })),
            on_after_first_exact: None,
            exact_error_mode: ExactErrorMode::None,
            evo_calls: 0,
            screen_calls: 0,
            exact_calls: 0,
            exact_warmups: Vec::new(),
            seq: AtomicUsize::new(0),
        };
        execute_gp_run(
            &svc_hd,
            run_hd.task_id,
            &mut backend,
            &blobs_hd,
            None,
            &stop,
            &pause,
            |_| Ok(()),
            None,
        )
        .unwrap()
    });
    assert_eq!(out_hd, GpRunOutcome::Completed);
    let detail_hd = svc_hd
        .get_gp_mining_run_detail(run_hd.task_id, Some(arena_hd.id))
        .unwrap();
    assert_eq!(
        detail_hd
            .elites
            .iter()
            .find(|e| e.elite_index == 0)
            .unwrap()
            .outcome,
        GpEliteOutcome::HashDup
    );
    assert_eq!(
        detail_hd
            .elites
            .iter()
            .find(|e| e.elite_index == 1)
            .unwrap()
            .outcome,
        GpEliteOutcome::Accepted
    );

    // Case 2: Commit-time delta recheck hits an isolatable candidate error (`ProtoError::Config`)
    // on pos 0 -> records `EvalFailed` on pos 0 while pos 1 still commits cleanly.
    let db_df = tempdir().unwrap();
    let svc_df = FactorService::open_pool_default(db_df.path().join("qsuite.db")).unwrap();
    let blobs_df = svc_df.blobs_dir();
    let arena_df = svc_df
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "gp-commit-delta-fail",
            description: "",
            universe: "000300.SH",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: &mkt.days[270].to_string(),
            end_date: &mkt.days.last().unwrap().to_string(),
            ..Default::default()
        })
        .unwrap();
    let cfg_df = base_gp_config(0.95, 5);
    let run_df = svc_df
        .create_gp_mining_run(CreateGpMiningRunInput {
            mining_arena_id: arena_df.id,
            name: "gp_commit_delta_fail",
            config: &cfg_df,
            submitted_by: None,
        })
        .unwrap();
    let out_df = KernelSession::with_local_cache(&mut mkt.data, &pool, |session| {
        let mut backend = RealDedupGpBackend {
            session,
            eval: eval.clone(),
            fp_cfg: fp_cfg.clone(),
            override_exprs: vec![
                "[steps]\noutput = 'cs_rank(ts_mean(close, 20))'".into(),
                "[steps]\noutput = 'cs_rank(ts_ret(close, 5))'".into(),
            ],
            per_candidate_warmup: false,
            on_after_first_evo: None,
            on_after_first_screen: Some(Box::new(|data: &mut DataEngine| {
                let (fid_delta, _) = accept_real_llm_factor(
                    &svc_df,
                    arena_df.id,
                    &blobs_df,
                    data,
                    &eval,
                    &fp_cfg,
                    "concurrent_250_delta",
                    "[steps]\noutput = 'ts_mean(volume, 250)'",
                    250,
                );
                // Force delta recheck into ExactDedup so FailCandidatePos(0) exercises isolation.
                svc_df
                    .write_tx(|tx| {
                        tx.execute(
                            "DELETE FROM factor_fingerprints WHERE factor_id = ?1",
                            [fid_delta],
                        )?;
                        Ok(())
                    })
                    .unwrap();
            })),
            on_after_first_exact: None,
            exact_error_mode: ExactErrorMode::FailCandidatePos(0),
            evo_calls: 0,
            screen_calls: 0,
            exact_calls: 0,
            exact_warmups: Vec::new(),
            seq: AtomicUsize::new(0),
        };
        execute_gp_run(
            &svc_df,
            run_df.task_id,
            &mut backend,
            &blobs_df,
            None,
            &stop,
            &pause,
            |_| Ok(()),
            None,
        )
        .unwrap()
    });
    assert_eq!(out_df, GpRunOutcome::Completed);
    let detail_df = svc_df
        .get_gp_mining_run_detail(run_df.task_id, Some(arena_df.id))
        .unwrap();
    assert_eq!(
        detail_df
            .elites
            .iter()
            .find(|e| e.elite_index == 0)
            .unwrap()
            .outcome,
        GpEliteOutcome::EvalFailed
    );
    assert_eq!(
        detail_df
            .elites
            .iter()
            .find(|e| e.elite_index == 1)
            .unwrap()
            .outcome,
        GpEliteOutcome::Accepted
    );
}

/// R3 Blocker Regression (`factor_sets` cross-study zero-missing mixed-width fingerprint reuse):
/// Study A builds `{110d, 250d}` (storing 110d as 36 cols), Study B builds `{111d, 20d}` (storing
/// 111d as 34 cols), then Study C builds `{110d, 111d}` with ZERO missing fingerprints (`max_warmup = 111`,
/// true live width = 34 cols). Covers:
/// 1) Forward order `(110, 111)` vs cold build C (bit-exact `blob_sha256`, 34 cols, selected `[1]`,
///    and exact rank correlation bit pattern).
/// 2) Swapped order `(111, 110)` vs cold build C (both converge to 34 cols & identical selection).
/// 3) Uniform stale wider-width case (both `110` and `111` pre-stored at 36 cols from `{110, 111, 250}`)
///    reconciled back to 34 cols matching cold build C bit-for-bit.
/// 4) All-stock control (`UniverseSpec::AllStock`) verifying clean reuse with zero mismatches.
#[test]
fn factor_set_cross_study_no_missing_mixed_dims_matches_cold_build_bit_exact() {
    use qsuite_factor_service::{
        CreateStudyInput, HoldoutCombinePolicy, PhaseKind, StudyPhaseBinding, StudySegmentInput,
    };
    use qsuite_research::FactorResearchExt;
    use rusqlite::params;

    let mut mkt = seed_index_market_28142();
    let fp_cfg = FingerprintConfig::default();
    let pool = ComputePool::new(2);
    let segments = [StudySegmentInput {
        name: "train".into(),
        start_date: mkt.days[270].to_string(),
        end_date: Some(mkt.days.last().unwrap().to_string()),
    }];
    let phases = [StudyPhaseBinding {
        phase_kind: PhaseKind::FactorScreening,
        segment_seq: 1,
    }];

    let all_factors = [
        (1i64, "[steps]\noutput = 'ts_mean(close, 110)'"),
        (2i64, "[steps]\noutput = 'ts_mean(close, 111)'"),
        (3i64, "[steps]\noutput = 'ts_mean(close, 250)'"),
        (4i64, "[steps]\noutput = 'ts_mean(close, 20)'"),
    ];

    let make_study = |svc: &FactorService, name: &str, universe: &str| {
        svc.create_study(CreateStudyInput {
            name,
            description: "",
            market: "cn_a",
            bar_interval: "1d",
            universe,
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            fee_bps: 0.0,
            segments: &segments,
            phases: &phases,
            set_default: false,
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::default(),
        })
        .unwrap()
    };

    let seed_factors_table = |svc: &FactorService| {
        for &(fid, expr_toml) in &all_factors {
            let spec = FactorSpec::parse_toml(expr_toml).unwrap();
            let checked = check_factor(&spec).unwrap();
            svc.write_tx(|tx| {
                tx.execute(
                    "INSERT OR IGNORE INTO factors(id,kind,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,source,created_at,updated_at)
                     VALUES(?1,'expr',?2,?3,?4,?5,'manual','2025-01-01','2025-01-01')",
                    params![
                        fid,
                        expr_toml,
                        checked.expr_hash,
                        checked.canonical_hash,
                        checked.oriented_canonical_hash,
                    ],
                )?;
                Ok(())
            })
            .unwrap();
        }
    };

    let attach_to_study = |svc: &FactorService, study_id: i64, fids: &[i64]| {
        for &fid in fids {
            svc.write_tx(|tx| {
                tx.execute(
                    "INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at)
                     VALUES(?1,?2,'evaluated','manual','2025-01-01','2025-01-01')",
                    params![study_id, fid],
                )?;
                Ok(())
            })
            .unwrap();
        }
    };

    let build_set = |svc: &FactorService, study_id: i64, name: &str, data: &mut DataEngine| {
        let detail = svc
            .create_study_factor_set(
                Some(&study_id.to_string()),
                &serde_json::from_value(serde_json::json!({
                    "name": name,
                    "spec": { "max_abs_rank_corr": 0.99 }
                }))
                .unwrap(),
            )
            .unwrap();
        let tid = detail.set.build_task_id.unwrap();
        svc.write_tx(|tx| {
            tx.execute(
                "UPDATE tasks SET status = 'running' WHERE task_id = ?1",
                [tid],
            )?;
            Ok(())
        })
        .unwrap();
        KernelSession::with_local_cache(data, &pool, |session| {
            svc.execute_study_factor_set_build_with_backend(tid, session, None, &mut |_, _, _| {
                Ok(())
            })
            .unwrap()
            .unwrap()
        })
    };

    // Index universe (`000300.SH`): cold build C baseline on a clean store.
    let idx_eval = build_eval(&mkt.days, mkt.index);
    let idx_fp_hash = EvalContext(
        &mkt.data
            .prepare_shared(
                &idx_eval
                    .data_request(
                        111,
                        qsuite_factor::FieldSet::from_factor(
                            &FactorSpec::parse_toml(all_factors[0].1).unwrap(),
                        )
                        .unwrap(),
                    )
                    .unwrap(),
            )
            .unwrap(),
    )
    .fingerprint_config_hash(&idx_eval, &fp_cfg);

    // Measure cold-build exact rank correlation bit pattern at 111d warmup (34 cols).
    let cold_corr_bits = KernelSession::with_local_cache(&mut mkt.data, &pool, |session| {
        let spec0 = FactorSpec::parse_toml(all_factors[0].1).unwrap();
        let spec1 = FactorSpec::parse_toml(all_factors[1].1).unwrap();
        let view = session
            .data
            .prepare_shared(
                &idx_eval
                    .data_request(111, qsuite_factor::FieldSet::from_factor(&spec0).unwrap())
                    .unwrap(),
            )
            .unwrap();
        let ctx = EvalContext(&view);
        let p0 = ctx.extract_dedup_panel(&spec0, &idx_eval).unwrap();
        let p1 = ctx.extract_dedup_panel(&spec1, &idx_eval).unwrap();
        assert_eq!(p0.security_count(), 34);
        assert_eq!(p1.security_count(), 34);
        p0.correlate(2, &p1).unwrap().abs_mean_rank_corr.to_bits()
    });

    let cold_dir = tempdir().unwrap();
    let cold_svc = FactorService::open_pool_default(cold_dir.path().join("qsuite.db")).unwrap();
    seed_factors_table(&cold_svc);
    let cold_c = make_study(&cold_svc, "cold-c-idx", "000300.SH");
    attach_to_study(&cold_svc, cold_c.id, &[1, 2]);
    let cold_c_built = build_set(&cold_svc, cold_c.id, "cold_c", &mut mkt.data);
    assert_eq!(cold_c_built.factor_ids, vec![1]);
    let cold_fps: BTreeMap<i64, (usize, String)> = cold_svc
        .list_fingerprints(&idx_fp_hash, &[1, 2])
        .unwrap()
        .into_iter()
        .map(|r| {
            (
                r.factor_id,
                (r.security_count, r.blob_sha256.as_str().to_owned()),
            )
        })
        .collect();
    assert_eq!(cold_fps[&1].0, 34);
    assert_eq!(cold_fps[&2].0, 34);

    // Shared DB across Study A (110, 250 -> canonical 34 cols), Study B (111, 20 -> 34 cols),
    // then explicit stale 36-col injections for Study C1 (mixed 36/34), Study C2 (swapped 34/36),
    // and Study C3 (uniform stale 36/36).
    let inject_stale_36 = |svc: &FactorService, factor_id: i64| {
        let row = svc
            .list_fingerprints(&idx_fp_hash, &[factor_id])
            .unwrap()
            .pop()
            .unwrap();
        svc.upsert_fingerprint(
            factor_id,
            &qsuite_factor_types::eval::FactorFingerprint {
                fp_config_hash: row.fp_config_hash,
                data_latest_date: row.data_latest_date,
                start_date: row.start_date,
                end_date: row.end_date,
                universe: row.universe,
                neutralize: row.neutralize,
                sample_days: row.sample_days,
                security_count: 36,
                coverage_ratio: 1.0,
                data: vec![1; 36 * row.sample_days],
            },
        )
        .unwrap();
    };
    let shared_dir = tempdir().unwrap();
    let shared_svc = FactorService::open_pool_default(shared_dir.path().join("qsuite.db")).unwrap();
    seed_factors_table(&shared_svc);

    let study_a = make_study(&shared_svc, "study-a-idx", "000300.SH");
    attach_to_study(&shared_svc, study_a.id, &[1, 3]);
    let _ = build_set(&shared_svc, study_a.id, "set_a", &mut mkt.data);

    let study_b = make_study(&shared_svc, "study-b-idx", "000300.SH");
    attach_to_study(&shared_svc, study_b.id, &[2, 4]);
    let _ = build_set(&shared_svc, study_b.id, "set_b", &mut mkt.data);

    // Native cross-study reuse invariant: zero dimension pollution (both 1 and 2 are canonical 34 cols).
    let native_c1: BTreeMap<i64, (usize, String)> = shared_svc
        .list_fingerprints(&idx_fp_hash, &[1, 2])
        .unwrap()
        .into_iter()
        .map(|r| {
            (
                r.factor_id,
                (r.security_count, r.blob_sha256.as_str().to_owned()),
            )
        })
        .collect();
    assert_eq!(native_c1, cold_fps);

    // Inject pre-upgrade stale 36-col row on factor 1 (factor 1 = 36, factor 2 = 34).
    inject_stale_36(&shared_svc, 1);
    let pre_c1: BTreeMap<i64, usize> = shared_svc
        .list_fingerprints(&idx_fp_hash, &[1, 2])
        .unwrap()
        .into_iter()
        .map(|r| (r.factor_id, r.security_count))
        .collect();
    assert_eq!(pre_c1.get(&1), Some(&36));
    assert_eq!(pre_c1.get(&2), Some(&34));

    // Study C1: (110, 111) zero-missing reuse must reconcile to 34 cols & match cold C bit-for-bit.
    let study_c1 = make_study(&shared_svc, "study-c1-idx", "000300.SH");
    attach_to_study(&shared_svc, study_c1.id, &[1, 2]);
    let c1_built = build_set(&shared_svc, study_c1.id, "set_c1", &mut mkt.data);
    assert_eq!(c1_built.factor_ids, cold_c_built.factor_ids);
    let post_c1: BTreeMap<i64, (usize, String)> = shared_svc
        .list_fingerprints(&idx_fp_hash, &[1, 2])
        .unwrap()
        .into_iter()
        .map(|r| {
            (
                r.factor_id,
                (r.security_count, r.blob_sha256.as_str().to_owned()),
            )
        })
        .collect();
    assert_eq!(
        post_c1, cold_fps,
        "Study C1 (110, 111) reconciled fingerprints must match cold C bit-for-bit"
    );

    // Re-create mixed 34/36 state (factor 1 = 111d at 34 cols, factor 2 = 110d stale 36 cols),
    // then build Study C2 with SWAPPED order so compiled[0] is 111d (34) and compiled[1] is 110d (36).
    let swap_dir = tempdir().unwrap();
    let swap_svc = FactorService::open_pool_default(swap_dir.path().join("qsuite.db")).unwrap();
    for &(fid, expr_toml) in &[
        (1i64, "[steps]\noutput = 'ts_mean(close, 111)'"),
        (2i64, "[steps]\noutput = 'ts_mean(close, 110)'"),
        (3i64, "[steps]\noutput = 'ts_mean(close, 250)'"),
        (4i64, "[steps]\noutput = 'ts_mean(close, 20)'"),
    ] {
        let spec = FactorSpec::parse_toml(expr_toml).unwrap();
        let checked = check_factor(&spec).unwrap();
        swap_svc
            .write_tx(|tx| {
                tx.execute(
                    "INSERT INTO factors(id,kind,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,source,created_at,updated_at)
                     VALUES(?1,'expr',?2,?3,?4,?5,'manual','2025-01-01','2025-01-01')",
                    params![
                        fid,
                        expr_toml,
                        checked.expr_hash,
                        checked.canonical_hash,
                        checked.oriented_canonical_hash,
                    ],
                )?;
                Ok(())
            })
            .unwrap();
    }
    let swap_a = make_study(&swap_svc, "swap-a", "000300.SH");
    attach_to_study(&swap_svc, swap_a.id, &[2, 3]);
    let _ = build_set(&swap_svc, swap_a.id, "swap_set_a", &mut mkt.data);
    let swap_b = make_study(&swap_svc, "swap-b", "000300.SH");
    attach_to_study(&swap_svc, swap_b.id, &[1, 4]);
    let _ = build_set(&swap_svc, swap_b.id, "swap_set_b", &mut mkt.data);
    inject_stale_36(&swap_svc, 2);
    let pre_swap: BTreeMap<i64, usize> = swap_svc
        .list_fingerprints(&idx_fp_hash, &[1, 2])
        .unwrap()
        .into_iter()
        .map(|r| (r.factor_id, r.security_count))
        .collect();
    assert_eq!(pre_swap.get(&1), Some(&34));
    assert_eq!(pre_swap.get(&2), Some(&36));

    let swap_c = make_study(&swap_svc, "swap-c", "000300.SH");
    attach_to_study(&swap_svc, swap_c.id, &[1, 2]);
    let swap_c_built = build_set(&swap_svc, swap_c.id, "swap_set_c", &mut mkt.data);
    assert_eq!(swap_c_built.factor_ids, vec![1]);
    let post_swap: BTreeMap<i64, (usize, String)> = swap_svc
        .list_fingerprints(&idx_fp_hash, &[1, 2])
        .unwrap()
        .into_iter()
        .map(|r| {
            (
                r.factor_id,
                (r.security_count, r.blob_sha256.as_str().to_owned()),
            )
        })
        .collect();
    // Factor 1 (111d) matches cold_fps[2], Factor 2 (110d) matches cold_fps[1], both 34 cols!
    assert_eq!(post_swap[&1], cold_fps[&2]);
    assert_eq!(post_swap[&2], cold_fps[&1]);

    // Study C3: Both 110d and 111d pre-stored as stale 36 cols, then Study C3 `{110, 111}`
    // reconciles BOTH back to exact canonical 34 cols!
    inject_stale_36(&shared_svc, 1);
    inject_stale_36(&shared_svc, 2);
    let pre_c3: BTreeMap<i64, usize> = shared_svc
        .list_fingerprints(&idx_fp_hash, &[1, 2])
        .unwrap()
        .into_iter()
        .map(|r| (r.factor_id, r.security_count))
        .collect();
    assert_eq!(pre_c3.get(&1), Some(&36));
    assert_eq!(pre_c3.get(&2), Some(&36));

    let study_c3 = make_study(&shared_svc, "study-c3-idx", "000300.SH");
    attach_to_study(&shared_svc, study_c3.id, &[1, 2]);
    let c3_built = build_set(&shared_svc, study_c3.id, "set_c3", &mut mkt.data);
    assert_eq!(c3_built.factor_ids, vec![1]);
    let post_c3: BTreeMap<i64, (usize, String)> = shared_svc
        .list_fingerprints(&idx_fp_hash, &[1, 2])
        .unwrap()
        .into_iter()
        .map(|r| {
            (
                r.factor_id,
                (r.security_count, r.blob_sha256.as_str().to_owned()),
            )
        })
        .collect();
    assert_eq!(post_c3, cold_fps);

    // Verify exact correlation bit pattern after reconciliation matches cold baseline bit-for-bit.
    let reused_corr_bits = KernelSession::with_local_cache(&mut mkt.data, &pool, |session| {
        let spec0 = FactorSpec::parse_toml(all_factors[0].1).unwrap();
        let spec1 = FactorSpec::parse_toml(all_factors[1].1).unwrap();
        let view = session
            .data
            .prepare_shared(
                &idx_eval
                    .data_request(111, qsuite_factor::FieldSet::from_factor(&spec0).unwrap())
                    .unwrap(),
            )
            .unwrap();
        let ctx = EvalContext(&view);
        let p0 = ctx.extract_dedup_panel(&spec0, &idx_eval).unwrap();
        let p1 = ctx.extract_dedup_panel(&spec1, &idx_eval).unwrap();
        p0.correlate(2, &p1).unwrap().abs_mean_rank_corr.to_bits()
    });
    assert_eq!(reused_corr_bits, cold_corr_bits);

    // All-stock universe control: Study A `{110, 250}` -> Study B `{111, 20}` -> Study C `{110, 111}`
    // matches cold-build all-stock with uniform 36-col fingerprints.
    let all_dir = tempdir().unwrap();
    let all_svc = FactorService::open_pool_default(all_dir.path().join("qsuite.db")).unwrap();
    seed_factors_table(&all_svc);
    let all_a = make_study(&all_svc, "all-a", "all-stock");
    attach_to_study(&all_svc, all_a.id, &[1, 3]);
    let _ = build_set(&all_svc, all_a.id, "all_set_a", &mut mkt.data);
    let all_b = make_study(&all_svc, "all-b", "all-stock");
    attach_to_study(&all_svc, all_b.id, &[2, 4]);
    let _ = build_set(&all_svc, all_b.id, "all_set_b", &mut mkt.data);
    let all_c = make_study(&all_svc, "all-c", "all-stock");
    attach_to_study(&all_svc, all_c.id, &[1, 2]);
    let all_c_built = build_set(&all_svc, all_c.id, "all_set_c", &mut mkt.data);

    let all_cold_dir = tempdir().unwrap();
    let all_cold_svc =
        FactorService::open_pool_default(all_cold_dir.path().join("qsuite.db")).unwrap();
    seed_factors_table(&all_cold_svc);
    let all_cold_c = make_study(&all_cold_svc, "all-cold-c", "all-stock");
    attach_to_study(&all_cold_svc, all_cold_c.id, &[1, 2]);
    let all_cold_built = build_set(
        &all_cold_svc,
        all_cold_c.id,
        "all_cold_set_c",
        &mut mkt.data,
    );
    assert_eq!(all_c_built.factor_ids, vec![1]);
    assert_eq!(all_c_built.factor_ids, all_cold_built.factor_ids);
}

/// Merge regression covering:
/// 1) Cross-version `v38 -> latest (v39)` migration + legacy pre-v39 `GpConfig` / `GpCheckpointState`
///    resume without data loss (legacy arena defaults to `ic_horizon = 1`, legacy `price_volume`
///    field_group parses cleanly, and resuming from gen-1 checkpoint matches bit-exact completion).
/// 2) 5d primary admission (`ic_horizon = 5`): verifies GP `EvalGpBatch` / `EvalCandidates` /
///    `ExactDedup` propagate `ic_horizon = 5`, isolates legacy `1d` factors in the same arena from
///    `5d` dedup, intercepts concurrent `5d` LLM admission (`ts_mean(amount, 11)`) with bit-exact
///    correlation parity against a direct `5d` `ExactDedup` baseline, and records `job_id` + 7
///    style/excess metrics on `5d` rejections.
#[test]
fn gp_5d_arena_horizon_isolation_legacy_checkpoint_and_v38_migration_compat() {
    let mut mkt = seed_index_market_28142();
    let fp_cfg = FingerprintConfig {
        sample_days: 60,
        ..FingerprintConfig::default()
    };
    let pool = ComputePool::new(2);
    let stop = AtomicBool::new(false);
    let pause = AtomicBool::new(false);

    // Part 1: Cross-version `v38 -> latest (v39)` migration + legacy config & checkpoint resume.
    let v38_dir = tempdir().unwrap();
    let v38_db = v38_dir.path().join("qsuite_v38.db");
    let start_s = mkt.days[270].to_string();
    let end_s = mkt.days.last().unwrap().to_string();
    {
        let mut conn = FactorService::open_at_version(&v38_db, 38).unwrap();
        conn.execute(
            "INSERT INTO mining_arenas(
                market, bar_interval, fee_bps, name, description,
                universe, benchmark, min_list_days, neutralize, exec_price,
                start_date, end_date, max_two_sided_turnover, min_margin_bps, min_rank_autocorr_1d,
                status, created_at, updated_at
            ) VALUES(
                'cn_a', '1d', 0.0, 'legacy-v38-arena', 'pre-v39 arena',
                '000300.SH', '000300.SH', 0, 'none', 'open',
                ?1, ?2, NULL, NULL, NULL,
                'active', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z'
            )",
            rusqlite::params![start_s, end_s],
        )
        .unwrap();
        let legacy_arena_row_id = conn.last_insert_rowid();
        // Seed a legacy v38 rejection row (no ic_horizon column yet) to verify post-migration read.
        conn.execute(
            "INSERT INTO expr_candidates(
                market, expr_toml, expr_hash, canonical_hash, oriented_canonical_hash,
                source, created_at
            ) VALUES(
                'cn_a', '[steps]\noutput = ''close''', 'legacy_hash_v38',
                'legacy_canon_v38', 'legacy_orient_v38', 'gp', '2026-01-01T00:00:00Z'
            )",
            [],
        )
        .unwrap();
        let legacy_cand_id = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO mining_arena_rejections(
                arena_id, candidate_id, origin, reason, summary_json, created_at
            ) VALUES(
                ?1, ?2, 'gp', 'quality_failed', '{\"rank_ic_mean\":0.001}', '2026-01-01T00:00:00Z'
            )",
            rusqlite::params![legacy_arena_row_id, legacy_cand_id],
        )
        .unwrap();
        qsuite_factor_service::migrate_factor_schema(&mut conn).unwrap();
    }

    let svc_up = FactorService::open_pool_default(&v38_db).unwrap();
    let up_arena = svc_up.get_mining_arena("legacy-v38-arena").unwrap().arena;
    assert_eq!(up_arena.ic_horizon, 1, "upgraded v38 arena defaults to 1d");
    let legacy_rejs = svc_up
        .list_arena_rejections(
            &up_arena.name,
            &qsuite_factor_service::ArenaRejectionQuery {
                limit: 10,
                ..Default::default()
            },
        )
        .unwrap();
    assert_eq!(legacy_rejs.items.len(), 1);
    assert_eq!(legacy_rejs.items[0].expr_hash, "legacy_hash_v38");

    // Verify legacy GP config JSON (using `price_volume` alias, no 5d fields) parses cleanly,
    // pauses after gen-0 to capture a real `GpCheckpointState`, and resumes cleanly to completion.
    let mut cfg: GpMineConfig = serde_json::from_value(serde_json::json!({
        "space": { "field_groups": ["price_volume"] },
        "evolution": { "generations": 2, "population_size": 10, "rng_seed": 28142, "elitism_count": 2, "tournament_size": 2, "max_accepted": 5 }
    }))
    .unwrap();
    let base_cfg = base_gp_config(0.95, 5);
    cfg.seed = base_cfg.seed;
    cfg.quality_gate = base_cfg.quality_gate;
    cfg.dedup_gate = base_cfg.dedup_gate;
    cfg.window_probe = base_cfg.window_probe;
    cfg.split = base_cfg.split;
    let legacy_run = svc_up
        .create_gp_mining_run(CreateGpMiningRunInput {
            mining_arena_id: up_arena.id,
            name: "legacy_v38_gp_run",
            config: &cfg,
            submitted_by: None,
        })
        .unwrap();
    let legacy_arena_id = up_arena.id;
    let legacy_run_id = legacy_run.task_id;
    let eval_1d = build_eval(&mkt.days, mkt.index);
    let blobs_up = svc_up.blobs_dir();
    let legacy_ckpt_json = {
        let pause_after_gen0 = AtomicBool::new(false);
        let saved_ckpt = Arc::new(Mutex::new(None::<String>));
        let saved_ckpt_c = saved_ckpt.clone();
        let pause_ref = &pause_after_gen0;
        let out_p = KernelSession::with_local_cache(&mut mkt.data, &pool, |session| {
            let mut backend = RealDedupGpBackend {
                session,
                eval: eval_1d.clone(),
                fp_cfg: fp_cfg.clone(),
                override_exprs: vec!["[steps]\noutput = 'cs_rank(ts_ret(close, 5))'".into()],
                per_candidate_warmup: false,
                on_after_first_evo: Some(Box::new(move |_| {
                    pause_ref.store(true, Ordering::Release);
                })),
                on_after_first_screen: None,
                on_after_first_exact: None,
                exact_error_mode: ExactErrorMode::None,
                evo_calls: 0,
                screen_calls: 0,
                exact_calls: 0,
                exact_warmups: Vec::new(),
                seq: AtomicUsize::new(0),
            };
            execute_gp_run(
                &svc_up,
                legacy_run_id,
                &mut backend,
                &blobs_up,
                None,
                &stop,
                &pause_after_gen0,
                |ckpt| {
                    *saved_ckpt_c.lock().unwrap() = Some(serde_json::to_string(ckpt).unwrap());
                    Ok(())
                },
                None,
            )
            .unwrap()
        });
        assert_eq!(out_p, GpRunOutcome::Paused);
        saved_ckpt
            .lock()
            .unwrap()
            .clone()
            .expect("gen-1 checkpoint must be persisted")
    };

    let resumed_out = KernelSession::with_local_cache(&mut mkt.data, &pool, |session| {
        let mut backend = RealDedupGpBackend {
            session,
            eval: eval_1d.clone(),
            fp_cfg: fp_cfg.clone(),
            override_exprs: vec!["[steps]\noutput = 'cs_rank(ts_ret(close, 5))'".into()],
            per_candidate_warmup: false,
            on_after_first_evo: None,
            on_after_first_screen: None,
            on_after_first_exact: None,
            exact_error_mode: ExactErrorMode::None,
            evo_calls: 0,
            screen_calls: 0,
            exact_calls: 0,
            exact_warmups: Vec::new(),
            seq: AtomicUsize::new(0),
        };
        execute_gp_run(
            &svc_up,
            legacy_run_id,
            &mut backend,
            &blobs_up,
            Some(&legacy_ckpt_json),
            &stop,
            &pause,
            |_| Ok(()),
            None,
        )
        .unwrap()
    });
    assert_eq!(resumed_out, GpRunOutcome::Completed);
    let up_detail = svc_up
        .get_gp_mining_run_detail(legacy_run_id, Some(legacy_arena_id))
        .unwrap();
    assert_eq!(up_detail.generations.len(), 2);
    assert!(
        up_detail
            .elites
            .iter()
            .any(|e| e.outcome == GpEliteOutcome::Accepted),
        "resumed v38 checkpoint run must accept valid elite on v39"
    );

    // Part 2: 5d primary admission (`ic_horizon = 5`) with cross-horizon isolation & bit-exact parity.
    let mut eval_5d = build_eval(&mkt.days, mkt.index);
    eval_5d.ic_horizon = 5;
    let cand0_close = "[steps]\noutput = 'cs_rank(ts_mean(close, 110))'";
    let cand1_amount = "[steps]\noutput = 'cs_rank(ts_mean(amount, 10))'";
    let llm_amount_11 = "[steps]\noutput = 'ts_mean(amount, 11)'";

    // Compute bit-exact 5d baseline correlation between cand1_amount and llm_amount_11 at 250d.
    let baseline_5d_bits = KernelSession::with_local_cache(&mut mkt.data, &pool, |session| {
        let spec_c = FactorSpec::parse_toml(cand1_amount).unwrap();
        let checked_c = check_factor(&spec_c).unwrap();
        let fields = qsuite_factor::FieldSet::from_factor(&spec_c).unwrap();
        let view = session
            .data
            .prepare_shared(&eval_5d.data_request(250, fields).unwrap())
            .unwrap();
        let scope = EvalContext(&view).panel_cache_scope(&eval_5d);
        let ComputeResponse::DedupCompleted(out) = session
            .execute(
                ComputeRequest::ExactDedup(ExactDedupBatch {
                    eval: eval_5d.clone(),
                    fp: fp_cfg.clone(),
                    dedup_gate: DedupGateConfig {
                        max_abs_rank_corr: 0.0,
                        allow_replace: false,
                        ..Default::default()
                    },
                    warmup_days: 250,
                    panel_scope: scope,
                    candidates: vec![DedupCandidateSpec {
                        candidate_pos: 0,
                        expr_toml: cand1_amount.into(),
                        expr_hash: checked_c.expr_hash,
                        historical_suspect_ids: vec![1],
                    }],
                    historical_factors: vec![(1, llm_amount_11.into())],
                    intra_round_pairs: Vec::new(),
                }),
                &stop,
            )
            .unwrap()
        else {
            panic!("expected DedupCompleted");
        };
        out.historical_conflicts_by_pos[&0][0].1.to_bits()
    });

    let dir_5d = tempdir().unwrap();
    let svc_5d = FactorService::open_pool_default(dir_5d.path().join("qsuite_5d.db")).unwrap();
    let blobs_5d = svc_5d.blobs_dir();
    let arena_5d = svc_5d
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "gp-5d-arena",
            description: "",
            universe: "000300.SH",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: &mkt.days[270].to_string(),
            end_date: &mkt.days.last().unwrap().to_string(),
            ic_horizon: Some(5),
            ..Default::default()
        })
        .unwrap();

    // Seed a 1d legacy accepted factor identical to cand0_close (using ic_horizon=1 eval,
    // bypassing arena horizon check via raw save_mined_factor_for_horizon) -> MUST NOT block
    // cand0_close on the 5d arena!
    {
        let spec = FactorSpec::parse_toml(cand0_close).unwrap();
        let checked = check_factor(&spec).unwrap();
        let fields = qsuite_factor::FieldSet::from_factor(&spec).unwrap();
        let view = mkt
            .data
            .prepare_shared(&eval_1d.data_request(110, fields).unwrap())
            .unwrap();
        let ctx = EvalContext(&view);
        let (report, signal) = ctx.evaluate_with_signal(&spec, &eval_1d).unwrap();
        let (_, fp) = ctx
            .dedup_panel_and_fingerprint(&signal, checked.warmup_days, &eval_1d, &fp_cfg)
            .unwrap();
        let sha = FactorService::prepare_fingerprint_blob_in(&blobs_5d, &fp).unwrap();
        let neut = fp.neutralize.to_string();
        let prepared_fp = PreparedRawFingerprint {
            factor_id: 0,
            fp_config_hash: fp.fp_config_hash.as_str(),
            data_latest_date: &fp.data_latest_date.to_string(),
            start_date: &fp.start_date.to_string(),
            end_date: &fp.end_date.to_string(),
            universe: &fp.universe,
            neutralize: neut.as_str(),
            sample_days: fp.sample_days,
            security_count: fp.security_count,
            coverage_ratio: fp.coverage_ratio,
            blob_sha256: &sha,
        };
        svc_5d
            .write_tx(|tx| {
                FactorService::save_mined_factor_with_horizon_check_in(
                    tx,
                    SaveMinedFactorCmd {
                        arena_id: arena_5d.id,
                        job_id: None,
                        factor: CreateFactorCmd {
                            market: MarketDomain::CnA,
                            name: Some("legacy_1d_close_110"),
                            description: None,
                            definition: FactorDefinition::Expr {
                                checked: &checked,
                                parents: &[],
                            },
                            origin: FactorCreateOrigin::Mined {
                                source: MinedFactorSource::Llm,
                                source_model: Some("test-llm"),
                                arena_id: arena_5d.id,
                            },
                            on_duplicate: DuplicatePolicy::ReuseOriented,
                        },
                        eval: EvalReportPayload::CrossSectional(&report),
                        fingerprint: Some(&prepared_fp),
                        status: MiningArenaFactorStatus::Accepted,
                        status_note: None,
                    },
                    false,
                )?;
                Ok(())
            })
            .unwrap();
    }
    assert!(
        svc_5d
            .accepted_factor_ids_in_arena_for_horizon(arena_5d.id, Some(5))
            .unwrap()
            .is_empty(),
        "1d legacy factor must be invisible to 5d arena horizon queries"
    );

    let mut cfg_5d = base_gp_config(0.97, 5);
    cfg_5d.quality_gate.auto_flip_sign = false;
    let run_5d = svc_5d
        .create_gp_mining_run(CreateGpMiningRunInput {
            mining_arena_id: arena_5d.id,
            name: "gp_5d_concurrent_dedup",
            config: &cfg_5d,
            submitted_by: None,
        })
        .unwrap();

    let llm_5d_id = Arc::new(Mutex::new(None::<i64>));
    let llm_5d_hook = llm_5d_id.clone();
    let seen_horizons = Arc::new(Mutex::new(Vec::<usize>::new()));
    let seen_horizons_c = seen_horizons.clone();

    struct HorizonSpyBackend<'a, 'b> {
        inner: RealDedupGpBackend<'a, 'b>,
        seen_horizons: Arc<Mutex<Vec<usize>>>,
    }
    impl KernelBackend for HorizonSpyBackend<'_, '_> {
        fn execute_request(
            &mut self,
            req: ComputeRequest,
            stop: &AtomicBool,
        ) -> Result<ComputeResponse, ProtoError> {
            match &req {
                ComputeRequest::EvalGpBatch(b) => {
                    self.seen_horizons.lock().unwrap().push(b.eval.ic_horizon);
                }
                ComputeRequest::EvalCandidates(b) => {
                    self.seen_horizons.lock().unwrap().push(b.eval.ic_horizon);
                }
                ComputeRequest::ExactDedup(b) => {
                    self.seen_horizons.lock().unwrap().push(b.eval.ic_horizon);
                }
                _ => {}
            }
            self.inner.execute_request(req, stop)
        }
    }

    let out_5d = KernelSession::with_local_cache(&mut mkt.data, &pool, |session| {
        let mut backend = HorizonSpyBackend {
            inner: RealDedupGpBackend {
                session,
                eval: eval_5d.clone(),
                fp_cfg: fp_cfg.clone(),
                override_exprs: vec![cand0_close.into(), cand1_amount.into()],
                per_candidate_warmup: false,
                on_after_first_evo: None,
                on_after_first_screen: Some(Box::new(|data: &mut DataEngine| {
                    let (fid, cols) = accept_real_llm_factor(
                        &svc_5d,
                        arena_5d.id,
                        &blobs_5d,
                        data,
                        &eval_5d,
                        &fp_cfg,
                        "concurrent_5d_llm_amount_11",
                        llm_amount_11,
                        250,
                    );
                    assert_eq!(cols, 34);
                    *llm_5d_hook.lock().unwrap() = Some(fid);
                })),
                on_after_first_exact: None,
                exact_error_mode: ExactErrorMode::None,
                evo_calls: 0,
                screen_calls: 0,
                exact_calls: 0,
                exact_warmups: Vec::new(),
                seq: AtomicUsize::new(0),
            },
            seen_horizons: seen_horizons_c,
        };
        execute_gp_run(
            &svc_5d,
            run_5d.task_id,
            &mut backend,
            &blobs_5d,
            None,
            &stop,
            &pause,
            |_| Ok(()),
            None,
        )
        .unwrap()
    });
    assert_eq!(out_5d, GpRunOutcome::Completed);

    let horizons = seen_horizons.lock().unwrap();
    assert!(!horizons.is_empty() && horizons.iter().all(|&h| h == 5));
    let llm_fid = llm_5d_id.lock().unwrap().unwrap();
    let detail_5d = svc_5d
        .get_gp_mining_run_detail(run_5d.task_id, Some(arena_5d.id))
        .unwrap();
    let e0 = detail_5d
        .elites
        .iter()
        .find(|e| e.elite_index == 0)
        .unwrap();
    let e1 = detail_5d
        .elites
        .iter()
        .find(|e| e.elite_index == 1)
        .unwrap();
    assert_eq!(
        e0.outcome,
        GpEliteOutcome::Accepted,
        "1d legacy factor must NOT block 5d GP elite 0"
    );
    assert_eq!(
        e1.outcome,
        GpEliteOutcome::Gate2Dup,
        "5d concurrent LLM amount_11 must block 5d GP elite 1"
    );
    let diag1: serde_json::Value = serde_json::from_str(&e1.diagnostic_json).unwrap();
    assert_eq!(
        diag1["historical_conflict"]["factor_id"].as_i64(),
        Some(llm_fid)
    );
    assert_eq!(
        diag1["historical_conflict"]["abs_corr"]
            .as_f64()
            .unwrap()
            .to_bits(),
        baseline_5d_bits,
        "5d concurrent Gate2Dup correlation must match direct 5d ExactDedup baseline bit-for-bit"
    );
    // Verify 5d GP rejection summary_json includes all 7 style/excess metrics + job_id attribution.
    let rejs_5d = svc_5d
        .list_arena_rejections(
            &arena_5d.name,
            &qsuite_factor_service::ArenaRejectionQuery {
                limit: 50,
                ..Default::default()
            },
        )
        .unwrap();
    let rej_item = rejs_5d
        .items
        .iter()
        .find(|r| r.job_id == Some(run_5d.task_id))
        .expect("5d GP rejection with job_id");
    let summary: serde_json::Value = serde_json::from_str(&rej_item.summary_json).unwrap();
    for k in [
        "corr_vol",
        "corr_size",
        "corr_liq",
        "ir",
        "margin_bps",
        "two_sided_turnover",
        "top5_ann_excess_5d",
    ] {
        assert!(
            summary.get(k).is_some(),
            "missing {k} in 5d GP rejection: {summary}"
        );
    }
    assert_eq!(
        svc_5d
            .accepted_factor_ids_in_arena_for_horizon(arena_5d.id, Some(5))
            .unwrap()
            .len(),
        2
    );
}
