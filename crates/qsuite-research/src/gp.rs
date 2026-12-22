use super::*;
use chrono::{Duration, NaiveDate};
use qsuite_core::MarketDomain;
use qsuite_factor::{FactorSpec, check_factor_for_market};
use qsuite_factor_store::gp::{GpMiningRunRecord, InsertGpEliteInput};
use qsuite_factor_types::gp::{
    GpEliteOutcome, GpFastMetrics, GpLiveProgress, GpMineConfig, GpSeedSource, GpStage,
};
use qsuite_gp::{EvalScoreInput, GpEngine, Individual, SeedInput, check_evo_val_gate};
use qsuite_storage::blobs::put_blob;
use qsuite_worker_proto::{DedupCandidateSpec, ExactDedupBatch};
use std::collections::{BTreeMap, BTreeSet};

pub use qsuite_gp::GpCheckpointState;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GpRunOutcome {
    Completed,
    Paused,
    Cancelled,
}

#[derive(Debug, Clone)]
pub struct GpSplitDates {
    pub train_start: TradeDate,
    pub train_end: TradeDate,
    pub val_start: TradeDate,
    pub val_end: TradeDate,
}

/// Deterministically splits a closed `[start_date, end_date]` mining range into non-overlapping
/// `evo_train` (prefix) and `evo_val` (suffix) calendar spans.
pub fn compute_split_dates(
    start_date: &str,
    end_date: &str,
    evo_train_ratio: f64,
) -> Result<GpSplitDates> {
    let start = NaiveDate::parse_from_str(start_date, "%Y-%m-%d")
        .map_err(|_| invalid(format!("invalid range start_date {start_date:?}")))?;
    let end = NaiveDate::parse_from_str(end_date, "%Y-%m-%d")
        .map_err(|_| invalid(format!("invalid range end_date {end_date:?}")))?;
    if start >= end {
        return Err(invalid(
            "mining range must span at least 2 days for GP train/val split",
        ));
    }
    let total_days = (end - start).num_days();
    let train_days = ((total_days as f64) * evo_train_ratio).round() as i64;
    let val_days = total_days - train_days;
    if val_days < 45 {
        return Err(invalid(format!(
            "GP internal holdout window is too short ({val_days} calendar days < 45); widen range or lower evo_train_ratio"
        )));
    }
    let train_end = start + Duration::days(train_days);
    let val_start = train_end + Duration::days(1);
    let to_td = |d: NaiveDate| -> Result<TradeDate> {
        d.format("%Y-%m-%d")
            .to_string()
            .parse::<TradeDate>()
            .map_err(|_| invalid(format!("invalid split date {d}")))
    };
    Ok(GpSplitDates {
        train_start: to_td(start)?,
        train_end: to_td(train_end)?,
        val_start: to_td(val_start)?,
        val_end: to_td(end)?,
    })
}

fn build_eval_config(
    range: &MiningArenaRecord,
    start: TradeDate,
    end: TradeDate,
) -> Result<EvalConfig> {
    let universe: UniverseSpec = range.universe.parse().map_err(invalid)?;
    let benchmark: qsuite_core::SecurityId = range.benchmark.parse().map_err(invalid)?;
    let neutralize: NeutralizeMode = range.neutralize.parse().map_err(invalid)?;
    let exec_price: ExecPriceMode = range.exec_price.parse().map_err(invalid)?;
    Ok(EvalConfig {
        start,
        end: Some(end),
        universe,
        benchmark: Some(benchmark),
        min_list_days: range.min_list_days,
        neutralize: Some(neutralize),
        exec_price,
        truncation: 0.08,
        decay: 0,
        booksize: 10_000_000.0,
        ic_horizon: 1,
        quantiles: true,
        custom_head: None,
        periods_per_year: None,
        param_overrides: Vec::new(),
    })
}

fn default_fp_config() -> FingerprintConfig {
    FingerprintConfig {
        sample_days: 60,
        ..FingerprintConfig::default()
    }
}

fn emit_progress(
    on_progress: &mut Option<&mut dyn FnMut(GpLiveProgress)>,
    generation: usize,
    generations_total: usize,
    stage: GpStage,
    evaluated: usize,
    dedup_skipped: usize,
    best_train_icir: Option<f64>,
) {
    if let Some(cb) = on_progress.as_deref_mut() {
        cb(GpLiveProgress {
            generation,
            generations_total,
            stage,
            evaluated,
            dedup_skipped,
            best_train_icir,
            updated_at: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
        });
    }
}

struct GpSupplyGuard<'a> {
    backend: &'a mut dyn KernelBackend,
    kind: ComputeKind,
}

impl<'a> GpSupplyGuard<'a> {
    fn new(
        backend: &'a mut dyn KernelBackend,
        kind: ComputeKind,
        units: usize,
        parallelism: usize,
    ) -> Self {
        backend.report_supply(kind, units, parallelism);
        Self { backend, kind }
    }
    fn backend(&mut self) -> &mut dyn KernelBackend {
        self.backend
    }
}

impl Drop for GpSupplyGuard<'_> {
    fn drop(&mut self) {
        self.backend.report_supply(self.kind, 0, 0);
    }
}

#[allow(clippy::too_many_arguments)]
fn run_gp_batch(
    backend: &mut dyn KernelBackend,
    eval: &EvalConfig,
    fp: Option<FingerprintConfig>,
    warmup_days: usize,
    subperiod_count: usize,
    fitness: &qsuite_factor_types::gp::GpFitnessConfig,
    items: Vec<EvalGpBatchItem>,
    stop: &AtomicBool,
) -> Result<EvalGpBatchOutput> {
    check_stop(Some(stop))?;
    let req = EvalGpBatchRequest {
        eval: eval.clone(),
        fp,
        warmup_days,
        extra_fields: Vec::new(),
        subperiod_count,
        min_coverage_ratio: fitness.min_coverage_ratio,
        max_tie_ratio: fitness.max_tie_ratio,
        min_ic_periods: fitness.min_ic_periods,
        min_rank_autocorr: fitness.min_rank_autocorr,
        items,
    };
    let ComputeResponse::GpBatchEvaluated(out) =
        compute(backend, ComputeRequest::EvalGpBatch(req), Some(stop))?
    else {
        return Err(invalid("expected GpBatchEvaluated"));
    };
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
pub fn execute_gp_run(
    store: &FactorStore,
    run_id: i64,
    backend: &mut dyn KernelBackend,
    blobs_dir: &Path,
    checkpoint_json: Option<&str>,
    stop: &AtomicBool,
    pause: &AtomicBool,
    mut on_checkpoint: impl FnMut(&GpCheckpointState) -> Result<()>,
    mut on_progress: Option<&mut dyn FnMut(GpLiveProgress)>,
) -> Result<GpRunOutcome> {
    let run: GpMiningRunRecord = store.get_gp_mining_run_detail(run_id, None)?.run;
    let range = store
        .get_mining_arena(&run.mining_arena_id.to_string())?
        .arena;
    if range.status != MiningArenaStatus::Active {
        return Err(FactorStoreError::Conflict(format!(
            "mining range {:?} is archived and read-only",
            range.name
        )));
    }
    if range.market != MarketDomain::CnA.as_str() {
        return Err(invalid(
            "GP mining currently supports cn_a mining ranges only",
        ));
    }
    let config: GpMineConfig = serde_json::from_str(&run.config_json)
        .map_err(|e| invalid(format!("invalid gp config_json: {e}")))?;
    config.validate().map_err(invalid)?;

    let split = compute_split_dates(
        &range.start_date,
        &range.end_date,
        config.split.evo_train_ratio,
    )?;
    let train_eval = build_eval_config(&range, split.train_start, split.train_end)?;
    let val_eval = build_eval_config(&range, split.val_start, split.val_end)?;
    let full_start = range
        .start_date
        .parse::<TradeDate>()
        .map_err(|_| invalid("invalid range start_date"))?;
    let full_end = range
        .end_date
        .parse::<TradeDate>()
        .map_err(|_| invalid("invalid range end_date"))?;
    let full_eval = build_eval_config(&range, full_start, full_end)?;
    let fp_cfg = default_fp_config();

    emit_progress(
        &mut on_progress,
        run.generations_completed,
        config.evolution.generations,
        GpStage::GpSeeding,
        run.total_evaluated,
        run.total_dedup_skipped,
        run.best_train_icir,
    );

    let mut engine = if let Some(raw_ckpt) = checkpoint_json
        && !raw_ckpt.trim().is_empty()
        && let Ok(state) = serde_json::from_str::<GpCheckpointState>(raw_ckpt)
    {
        GpEngine::from_checkpoint(MarketDomain::CnA, config.clone(), state)
            .map_err(|e| invalid(e.to_string()))?
    } else {
        let explicit = match config.seed.source {
            GpSeedSource::Explicit => Some(config.seed.seed_factor_ids.as_slice()),
            GpSeedSource::RangeAccepted => None,
        };
        let seeds: Vec<SeedInput> = store
            .list_accepted_expr_seeds_in_arena(range.id, explicit)?
            .into_iter()
            .map(|(factor_id, expr_toml)| SeedInput {
                factor_id,
                expr_toml,
            })
            .collect();
        let mut preloaded = std::collections::HashSet::new();
        let mut f_cur = None;
        loop {
            let page = store.list_arena_factor_hashes(range.id, f_cur, 1000)?;
            if page.is_empty() {
                break;
            }
            for row in page {
                f_cur = Some(row.factor_id);
                preloaded.insert(row.canonical_hash);
                preloaded.insert(row.oriented_canonical_hash);
            }
        }
        let mut r_cur = None;
        loop {
            let page = store.list_arena_rejection_hashes(range.id, r_cur, 1000)?;
            if page.is_empty() {
                break;
            }
            for row in page {
                r_cur = Some(row.candidate_id);
                preloaded.insert(row.canonical_hash);
                preloaded.insert(row.oriented_canonical_hash);
            }
        }
        let (eng, _initial_batch) =
            GpEngine::new(MarketDomain::CnA, config.clone(), &seeds, preloaded)
                .map_err(|e| invalid(e.to_string()))?;
        eng
    };

    // Historical fingerprint orthogonal pressure requires the exact `fp_config_hash`
    // returned by the worker for `evo_train` (populated lazily from `output.meta.fp_config_hash`
    // after the first generation batch).
    let mut range_fp_hash: Option<String> = None;
    let mut range_fp_rows: Vec<(i64, Vec<u8>)> = Vec::new();
    let accepted_ids = store.accepted_factor_ids_in_arena(range.id)?;

    // 1. Evolution loop strictly on evo_train.
    let mut best_train_icir: Option<f64> = run.best_train_icir;
    while !engine.is_finished() {
        if stop.load(Ordering::Acquire) {
            return Ok(GpRunOutcome::Cancelled);
        }
        if pause.load(Ordering::Acquire) {
            on_checkpoint(&engine.snapshot_checkpoint())?;
            return Ok(GpRunOutcome::Paused);
        }
        let gen_idx = engine.current_generation();
        let pop: Vec<Individual> = engine.pending_population().to_vec();
        if pop.is_empty() {
            break;
        }
        emit_progress(
            &mut on_progress,
            gen_idx,
            config.evolution.generations,
            GpStage::GpEvolving,
            engine.total_evaluated(),
            engine.total_dedup_skipped(),
            best_train_icir,
        );

        let started = Instant::now();
        let warmup_days = pop.iter().map(|p| p.warmup_days).max().unwrap_or(0);
        let items: Vec<EvalGpBatchItem> = pop
            .iter()
            .enumerate()
            .map(|(i, ind)| EvalGpBatchItem {
                key_id: i,
                expr_toml: ind.expr_toml.clone(),
            })
            .collect();
        let remaining_gens = config.evolution.generations.saturating_sub(gen_idx);
        let expected_units = remaining_gens.saturating_mul(pop.len()).max(1);
        let output = {
            let mut guard = GpSupplyGuard::new(
                backend,
                ComputeKind::EvalGpBatch,
                expected_units,
                pop.len().max(1),
            );
            run_gp_batch(
                guard.backend(),
                &train_eval,
                (!accepted_ids.is_empty()).then(|| fp_cfg.clone()),
                warmup_days,
                4,
                &config.fitness,
                items,
                stop,
            )?
        };

        let mut scores_by_key: BTreeMap<usize, GpFastMetrics> = BTreeMap::new();
        let mut viable_fps: Vec<(usize, WireFingerprint)> = Vec::new();
        for item in output.items {
            if let Ok(m) = item.metrics {
                if m.viable
                    && let Some(fp) = item.fingerprint
                {
                    viable_fps.push((item.key_id, fp));
                }
                scores_by_key.insert(item.key_id, m);
            }
        }

        // Lazily load historical range fingerprints matching the worker's exact `fp_config_hash`.
        if range_fp_hash.is_none() && !accepted_ids.is_empty() {
            let hash = output.meta.fp_config_hash.clone();
            if let Ok(rows) = store.load_raw_fingerprint_rows(&hash, &accepted_ids) {
                range_fp_rows = rows
                    .into_iter()
                    .map(|row| (row.factor_id, row.compressed_blob))
                    .collect();
            }
            range_fp_hash = Some(hash);
        }

        // Compute coarse max absolute correlation against accepted range factors when available.
        let mut max_corr_by_key: BTreeMap<usize, f64> = BTreeMap::new();
        if !viable_fps.is_empty() && !range_fp_rows.is_empty() {
            let fp_hash = output.meta.fp_config_hash.clone();
            let mut screen_blobs = Vec::new();
            let mut candidates = Vec::new();
            for (key_id, mut fp) in viable_fps {
                let Ok(bytes) = fp.data.bytes(&output.blobs) else {
                    continue;
                };
                if screen_blobs.len().saturating_add(bytes.len()) > MAX_MESSAGE_BYTES / 2 {
                    break;
                }
                let offset = screen_blobs.len() as u32;
                let len = bytes.len() as u32;
                screen_blobs.extend_from_slice(bytes);
                fp.data = BlobRef { offset, len };
                candidates.push(WireCurationRep {
                    factor_id: key_id as i64,
                    fingerprint: fp,
                });
            }
            if !candidates.is_empty() {
                let mut added_reps = Vec::new();
                for (fid, blob) in &range_fp_rows {
                    if screen_blobs.len().saturating_add(blob.len())
                        > MAX_MESSAGE_BYTES - 1024 * 1024
                    {
                        break;
                    }
                    let offset = screen_blobs.len() as u32;
                    let len = blob.len() as u32;
                    screen_blobs.extend_from_slice(blob);
                    added_reps.push(WireCurationRep {
                        factor_id: *fid,
                        fingerprint: WireFingerprint {
                            fp_config_hash: fp_hash.clone(),
                            data_latest_date: split.train_end.to_string(),
                            start_date: split.train_start.to_string(),
                            end_date: split.train_end.to_string(),
                            universe: range.universe.clone(),
                            neutralize: train_eval.neutralize.unwrap_or(NeutralizeMode::None),
                            sample_days: fp_cfg.sample_days,
                            security_count: output.meta.expected_dims.0,
                            coverage_ratio: 1.0,
                            encoding: FingerprintEncoding::Zlib,
                            expanded_len: output
                                .meta
                                .expected_dims
                                .0
                                .saturating_mul(output.meta.expected_dims.1),
                            blob_sha256: String::new(),
                            data: BlobRef { offset, len },
                        },
                    });
                }
                if !added_reps.is_empty() {
                    let rep_count = added_reps.len();
                    let screen_req = CurateScreenBatch {
                        bucket_key: None,
                        include_intra_candidates: false,
                        scope: ScreenScope::Frame,
                        fp_config_hash: fp_hash,
                        threshold: config.fitness.corr_threshold,
                        fp: fp_cfg.clone(),
                        base_revision: 0,
                        new_revision: 0,
                        representative_count: rep_count,
                        added_reps,
                        removed_rep_ids: Vec::new(),
                        candidates,
                        blobs: screen_blobs,
                    };
                    if let Ok(ComputeResponse::CurationScreened(CurateScreenOutput::Screened {
                        matches,
                        ..
                    })) = compute(
                        backend,
                        ComputeRequest::CurateScreen(screen_req),
                        Some(stop),
                    ) {
                        for (c_pos, row_matches) in matches.into_iter().enumerate() {
                            if let Some(m) = row_matches.first() {
                                max_corr_by_key.insert(c_pos, m.approx_abs_corr);
                            }
                        }
                    }
                }
            }
        }

        let scores: Vec<EvalScoreInput> = (0..pop.len())
            .map(|i| EvalScoreInput {
                index: i,
                metrics: scores_by_key.remove(&i),
                max_range_corr: max_corr_by_key.get(&i).copied().unwrap_or(0.0),
            })
            .collect();
        let elapsed_ms = started.elapsed().as_millis() as u64;
        let step = engine
            .apply_generation_scores(&scores, elapsed_ms)
            .map_err(|e| invalid(e.to_string()))?;
        if let Some(ir) = step.summary.best_train_icir
            && best_train_icir.is_none_or(|cur| ir.abs() > cur.abs())
        {
            best_train_icir = Some(ir);
        }
        let summary = step.summary;
        let total_evaluated = engine.total_evaluated();
        let total_dedup_skipped = engine.total_dedup_skipped();
        let hof_len = engine.hall_of_fame().len();
        store.write_tx(|tx| {
            FactorStore::record_gp_generation_in(
                tx,
                run_id,
                &summary,
                total_evaluated,
                total_dedup_skipped,
                hof_len,
                best_train_icir,
            )
        })?;
        on_checkpoint(&engine.snapshot_checkpoint())?;
    }

    if stop.load(Ordering::Acquire) {
        return Ok(GpRunOutcome::Cancelled);
    }

    // 2. One-shot blind evo_val circuit-breaker on Hall-of-Fame Top-K.
    let elites = engine.hall_of_fame().entries.clone();
    emit_progress(
        &mut on_progress,
        config.evolution.generations,
        config.evolution.generations,
        GpStage::GpScreening,
        engine.total_evaluated(),
        engine.total_dedup_skipped(),
        best_train_icir,
    );
    if elites.is_empty() {
        return Ok(GpRunOutcome::Completed);
    }
    let val_warmup = elites
        .iter()
        .map(|e| e.individual.warmup_days)
        .max()
        .unwrap_or(0);
    let val_items: Vec<EvalGpBatchItem> = elites
        .iter()
        .enumerate()
        .map(|(i, e)| EvalGpBatchItem {
            key_id: i,
            expr_toml: e.individual.expr_toml.clone(),
        })
        .collect();
    let val_out = run_gp_batch(
        backend,
        &val_eval,
        None,
        val_warmup,
        2,
        &config.fitness,
        val_items,
        stop,
    )?;
    let val_by_key: BTreeMap<usize, GpFastMetrics> = val_out
        .items
        .into_iter()
        .filter_map(|it| it.metrics.ok().map(|m| (it.key_id, m)))
        .collect();

    let mut survivors: Vec<(usize, &qsuite_gp::ScoredIndividual, f64)> = Vec::new();
    for (idx, entry) in elites.iter().enumerate() {
        let val_m = val_by_key.get(&idx);
        let train_m = entry.train_icir.map(|ir| GpFastMetrics {
            coverage_ratio: 1.0,
            max_tie_ratio: 0.0,
            ic_periods: config.fitness.min_ic_periods,
            rank_ic_mean: ir,
            rank_ic_std: 1.0,
            rank_ic_ann_ir: ir,
            pos_subperiod_ratio: 1.0,
            rank_autocorr_1d: entry.rank_autocorr_1d.unwrap_or(0.0),
            viable: true,
        });
        let gate_res = match (train_m.as_ref(), val_m) {
            (Some(t), Some(v)) => check_evo_val_gate(t, v, &config.split),
            _ => Err("missing train or val metrics".into()),
        };
        match gate_res {
            Ok(()) => {
                let val_icir = val_m.map_or(0.0, |v| v.rank_ic_ann_ir);
                survivors.push((idx, entry, val_icir));
            }
            Err(reason) => {
                let diag = serde_json::json!({ "reason": reason }).to_string();
                let spec = FactorSpec::parse_toml(&entry.individual.expr_toml)
                    .map_err(|e| invalid(e.to_string()))?;
                let checked = check_factor_for_market(&spec, MarketDomain::CnA)
                    .map_err(|e| invalid(e.to_string()))?;
                store.write_tx(|tx| {
                    FactorStore::record_gp_elite_in(
                        tx,
                        run_id,
                        InsertGpEliteInput {
                            elite_index: idx,
                            generation_found: entry.individual.generation_found,
                            factor_id: None,
                            expr_hash: &checked.expr_hash,
                            expr_toml: &entry.individual.expr_toml,
                            parent_factor_ids: &entry.individual.ancestors,
                            ast_nodes: entry.individual.ast_nodes,
                            ast_depth: entry.individual.ast_depth,
                            train_icir: entry.train_icir,
                            val_icir: val_m.map(|v| v.rank_ic_ann_ir),
                            rank_autocorr_1d: entry.rank_autocorr_1d,
                            max_range_corr: Some(entry.max_range_corr),
                            outcome: GpEliteOutcome::ValFailed,
                            diagnostic_json: &diag,
                            elapsed_ms: 0,
                        },
                    )
                })?;
            }
        }
    }

    if survivors.is_empty() {
        return Ok(GpRunOutcome::Completed);
    }

    // 3. Full-range Gate 1 simulation + Gate 2 exact dedup & atomic commit.
    emit_progress(
        &mut on_progress,
        config.evolution.generations,
        config.evolution.generations,
        GpStage::GpFinalizing,
        engine.total_evaluated(),
        engine.total_dedup_skipped(),
        best_train_icir,
    );
    let cand_items: Vec<EvalCandidateItem> = survivors
        .iter()
        .enumerate()
        .map(|(pos, (_, entry, _))| EvalCandidateItem {
            key_id: pos,
            candidate_index: pos,
            expr_toml: entry.individual.expr_toml.clone(),
            unflipped_toml: None,
        })
        .collect();
    let cand_warmup = survivors
        .iter()
        .map(|(_, e, _)| e.individual.warmup_days)
        .max()
        .unwrap_or(0);
    let eval_req = EvalCandidatesBatch {
        eval: full_eval.clone(),
        fp: fp_cfg.clone(),
        quality_gate: config.quality_gate.clone(),
        warmup_days: cand_warmup,
        probe: false,
        extra_fields: Vec::new(),
        items: cand_items,
    };
    let ComputeResponse::CandidatesEvaluated(cand_out) = compute(
        backend,
        ComputeRequest::EvalCandidates(eval_req),
        Some(stop),
    )?
    else {
        return Err(invalid("expected CandidatesEvaluated"));
    };

    let existing_in_arena: BTreeSet<i64> = accepted_ids.iter().copied().collect();
    let mut res_by_key: BTreeMap<usize, EvalCandidateResult> = cand_out
        .items
        .into_iter()
        .map(|it| (it.key_id, it))
        .collect();

    struct Gate1Survivor<'a> {
        pos: usize,
        elite_index: usize,
        entry: &'a qsuite_gp::ScoredIndividual,
        val_icir: f64,
        checked: qsuite_factor::CheckedFactor,
        expr_toml: String,
        eval_res: qsuite_worker_proto::CandidateEvaluation,
    }

    let mut gate1_passed: Vec<Gate1Survivor<'_>> = Vec::new();
    for (pos, (elite_index, entry, val_icir)) in survivors.into_iter().enumerate() {
        if stop.load(Ordering::Acquire) {
            return Ok(GpRunOutcome::Cancelled);
        }
        let Some(res) = res_by_key.remove(&pos) else {
            continue;
        };
        let spec = FactorSpec::parse_toml(&res.expr_toml).map_err(|e| invalid(e.to_string()))?;
        let checked = check_factor_for_market(&spec, MarketDomain::CnA)
            .map_err(|e| invalid(e.to_string()))?;
        let eval_res = match res.evaluation {
            Ok(Some(eval)) => eval,
            Ok(None) => {
                store.write_tx(|tx| {
                    FactorStore::record_gp_elite_in(
                        tx,
                        run_id,
                        InsertGpEliteInput {
                            elite_index,
                            generation_found: entry.individual.generation_found,
                            factor_id: None,
                            expr_hash: &checked.expr_hash,
                            expr_toml: &res.expr_toml,
                            parent_factor_ids: &entry.individual.ancestors,
                            ast_nodes: entry.individual.ast_nodes,
                            ast_depth: entry.individual.ast_depth,
                            train_icir: entry.train_icir,
                            val_icir: Some(val_icir),
                            rank_autocorr_1d: entry.rank_autocorr_1d,
                            max_range_corr: Some(entry.max_range_corr),
                            outcome: GpEliteOutcome::Gate1Failed,
                            diagnostic_json: "{}",
                            elapsed_ms: 0,
                        },
                    )
                })?;
                continue;
            }
            Err(e) => {
                let diag = serde_json::json!({ "error": e.message }).to_string();
                store.write_tx(|tx| {
                    FactorStore::record_gp_elite_in(
                        tx,
                        run_id,
                        InsertGpEliteInput {
                            elite_index,
                            generation_found: entry.individual.generation_found,
                            factor_id: None,
                            expr_hash: &checked.expr_hash,
                            expr_toml: &res.expr_toml,
                            parent_factor_ids: &entry.individual.ancestors,
                            ast_nodes: entry.individual.ast_nodes,
                            ast_depth: entry.individual.ast_depth,
                            train_icir: entry.train_icir,
                            val_icir: Some(val_icir),
                            rank_autocorr_1d: entry.rank_autocorr_1d,
                            max_range_corr: Some(entry.max_range_corr),
                            outcome: GpEliteOutcome::EvalFailed,
                            diagnostic_json: &diag,
                            elapsed_ms: 0,
                        },
                    )
                })?;
                continue;
            }
        };

        if !eval_res.verdict.passed {
            let diag = serde_json::to_string(&eval_res.verdict).unwrap_or_else(|_| "{}".into());
            let market = range
                .market
                .parse::<MarketDomain>()
                .map_err(|e| invalid(e.to_string()))?;
            let compiled = qsuite_factor::compile_expr(market, &res.expr_toml)
                .map_err(FactorStoreError::Factor)?;
            store.write_tx(|tx| {
                FactorStore::save_rejected_candidate_in(
                    tx,
                    qsuite_factor_store::SaveArenaRejectionCmd {
                        arena_id: range.id,
                        checked: &compiled,
                        origin: qsuite_factor_store::ArenaRejectionOrigin::Gp,
                        source_model: Some("stgp"),
                        hypothesis: None,
                        reason: qsuite_factor_store::ArenaRejectReason::QualityFailed,
                        summary_json: &diag,
                    },
                )?;
                FactorStore::record_gp_elite_in(
                    tx,
                    run_id,
                    InsertGpEliteInput {
                        elite_index,
                        generation_found: entry.individual.generation_found,
                        factor_id: None,
                        expr_hash: &checked.expr_hash,
                        expr_toml: &res.expr_toml,
                        parent_factor_ids: &entry.individual.ancestors,
                        ast_nodes: entry.individual.ast_nodes,
                        ast_depth: entry.individual.ast_depth,
                        train_icir: entry.train_icir,
                        val_icir: Some(val_icir),
                        rank_autocorr_1d: entry.rank_autocorr_1d,
                        max_range_corr: Some(entry.max_range_corr),
                        outcome: GpEliteOutcome::Gate1Failed,
                        diagnostic_json: &diag,
                        elapsed_ms: 0,
                    },
                )
            })?;
            continue;
        }

        let market = range
            .market
            .parse::<MarketDomain>()
            .map_err(|e| invalid(e.to_string()))?;
        let existing_factor_id: Option<i64> = store
            .check_expr_presence(market, &checked)
            .map(|o| o.map(|m| m.factor_id))?;
        if let Some(fid) = existing_factor_id
            && existing_in_arena.contains(&fid)
        {
            store.write_tx(|tx| {
                FactorStore::record_gp_elite_in(
                    tx,
                    run_id,
                    InsertGpEliteInput {
                        elite_index,
                        generation_found: entry.individual.generation_found,
                        factor_id: Some(fid),
                        expr_hash: &checked.expr_hash,
                        expr_toml: &res.expr_toml,
                        parent_factor_ids: &entry.individual.ancestors,
                        ast_nodes: entry.individual.ast_nodes,
                        ast_depth: entry.individual.ast_depth,
                        train_icir: entry.train_icir,
                        val_icir: Some(val_icir),
                        rank_autocorr_1d: entry.rank_autocorr_1d,
                        max_range_corr: Some(entry.max_range_corr),
                        outcome: GpEliteOutcome::HashDup,
                        diagnostic_json: "{}",
                        elapsed_ms: 0,
                    },
                )
            })?;
            continue;
        }

        gate1_passed.push(Gate1Survivor {
            pos,
            elite_index,
            entry,
            val_icir,
            checked,
            expr_toml: res.expr_toml,
            eval_res,
        });
    }

    // Gate 2: coarse fingerprint screening + exact rank correlation dedup against range & intra-batch survivors.
    let mut historical_conflicts: BTreeMap<usize, Vec<(i64, f64)>> = BTreeMap::new();
    let mut intra_conflicts: BTreeMap<usize, Vec<(usize, f64)>> = BTreeMap::new();
    if !gate1_passed.is_empty() {
        let full_fp_hash = cand_out.meta.fp_config_hash.clone();
        if range_fp_hash.as_deref() != Some(full_fp_hash.as_str())
            && !accepted_ids.is_empty()
            && let Ok(rows) = store.load_raw_fingerprint_rows(&full_fp_hash, &accepted_ids)
        {
            range_fp_rows = rows
                .into_iter()
                .map(|row| (row.factor_id, row.compressed_blob))
                .collect();
        }

        let mut screen_blobs = Vec::new();
        let mut screen_candidates = Vec::new();
        let mut cand_pos_map: Vec<usize> = Vec::new();
        for (idx, item) in gate1_passed.iter().enumerate() {
            if let Some(mut fp) = item.eval_res.fingerprint.clone()
                && let Ok(bytes) = fp.data.bytes(&cand_out.blobs)
                && screen_blobs.len().saturating_add(bytes.len()) <= MAX_MESSAGE_BYTES / 2
            {
                let offset = screen_blobs.len() as u32;
                let len = bytes.len() as u32;
                screen_blobs.extend_from_slice(bytes);
                fp.data = BlobRef { offset, len };
                // Negative candidate IDs distinguish intra-batch matches from positive DB factor IDs.
                screen_candidates.push(WireCurationRep {
                    factor_id: -(1 + idx as i64),
                    fingerprint: fp,
                });
                cand_pos_map.push(item.pos);
            }
        }

        let mut suspect_hist_by_pos: BTreeMap<usize, Vec<i64>> = BTreeMap::new();
        let mut suspect_hist_ids: BTreeSet<i64> = BTreeSet::new();
        let mut suspect_intra_pairs: Vec<(usize, usize)> = Vec::new();
        let mut suspect_positions: BTreeSet<usize> = BTreeSet::new();

        if !screen_candidates.is_empty()
            && (!range_fp_rows.is_empty() || screen_candidates.len() > 1)
        {
            let mut added_reps = Vec::new();
            for (fid, blob) in &range_fp_rows {
                if screen_blobs.len().saturating_add(blob.len()) > MAX_MESSAGE_BYTES - 1024 * 1024 {
                    break;
                }
                let offset = screen_blobs.len() as u32;
                let len = blob.len() as u32;
                screen_blobs.extend_from_slice(blob);
                added_reps.push(WireCurationRep {
                    factor_id: *fid,
                    fingerprint: WireFingerprint {
                        fp_config_hash: full_fp_hash.clone(),
                        data_latest_date: range.end_date.clone(),
                        start_date: range.start_date.clone(),
                        end_date: range.end_date.clone(),
                        universe: range.universe.clone(),
                        neutralize: full_eval.neutralize.unwrap_or(NeutralizeMode::None),
                        sample_days: fp_cfg.sample_days,
                        security_count: cand_out.meta.expected_dims.0,
                        coverage_ratio: 1.0,
                        encoding: FingerprintEncoding::Zlib,
                        expanded_len: cand_out
                            .meta
                            .expected_dims
                            .0
                            .saturating_mul(cand_out.meta.expected_dims.1),
                        blob_sha256: String::new(),
                        data: BlobRef { offset, len },
                    },
                });
            }
            let threshold =
                (config.dedup_gate.max_abs_rank_corr - config.dedup_gate.coarse_margin).max(0.0);
            let rep_count = added_reps.len();
            let screen_req = CurateScreenBatch {
                bucket_key: None,
                include_intra_candidates: screen_candidates.len() > 1,
                scope: ScreenScope::Frame,
                fp_config_hash: full_fp_hash,
                threshold,
                fp: fp_cfg.clone(),
                base_revision: 0,
                new_revision: 0,
                representative_count: rep_count,
                added_reps,
                removed_rep_ids: Vec::new(),
                candidates: screen_candidates,
                blobs: screen_blobs,
            };
            if let Ok(ComputeResponse::CurationScreened(CurateScreenOutput::Screened {
                matches,
                ..
            })) = compute(
                backend,
                ComputeRequest::CurateScreen(screen_req),
                Some(stop),
            ) {
                for (c_idx, row_matches) in matches.into_iter().enumerate() {
                    let Some(&c_pos) = cand_pos_map.get(c_idx) else {
                        continue;
                    };
                    for m in row_matches {
                        if m.id < 0 {
                            let other_idx = (-m.id - 1) as usize;
                            if let Some(&o_pos) = cand_pos_map.get(other_idx)
                                && o_pos != c_pos
                            {
                                let pair = (o_pos.min(c_pos), o_pos.max(c_pos));
                                suspect_intra_pairs.push(pair);
                                suspect_positions.insert(pair.0);
                                suspect_positions.insert(pair.1);
                            }
                        } else {
                            suspect_hist_ids.insert(m.id);
                            suspect_hist_by_pos.entry(c_pos).or_default().push(m.id);
                            suspect_positions.insert(c_pos);
                        }
                    }
                }
            }
        }
        suspect_intra_pairs.sort_unstable();
        suspect_intra_pairs.dedup();

        if !suspect_positions.is_empty() {
            let suspect_id_vec: Vec<i64> = suspect_hist_ids.into_iter().collect();
            let historical_factors = if suspect_id_vec.is_empty() {
                Vec::new()
            } else {
                store.list_accepted_expr_seeds_in_arena(range.id, Some(&suspect_id_vec))?
            };
            let pos_lookup: BTreeMap<usize, &Gate1Survivor<'_>> =
                gate1_passed.iter().map(|s| (s.pos, s)).collect();
            let candidates: Vec<DedupCandidateSpec> = suspect_positions
                .into_iter()
                .filter_map(|p| {
                    let s = pos_lookup.get(&p)?;
                    Some(DedupCandidateSpec {
                        candidate_pos: p,
                        expr_toml: s.expr_toml.clone(),
                        expr_hash: s.checked.expr_hash.clone(),
                        historical_suspect_ids: suspect_hist_by_pos.remove(&p).unwrap_or_default(),
                    })
                })
                .collect();
            if !candidates.is_empty() {
                let mut dedup_gate = config.dedup_gate.clone();
                dedup_gate.allow_replace = false;
                let exact_req = ExactDedupBatch {
                    eval: full_eval.clone(),
                    fp: fp_cfg.clone(),
                    dedup_gate,
                    warmup_days: cand_warmup,
                    panel_scope: cand_out.meta.panel_scope.clone(),
                    candidates,
                    historical_factors,
                    intra_round_pairs: suspect_intra_pairs,
                };
                if let ComputeResponse::DedupCompleted(exact_out) =
                    compute(backend, ComputeRequest::ExactDedup(exact_req), Some(stop))?
                {
                    historical_conflicts = exact_out.historical_conflicts_by_pos;
                    for (a, b, corr) in exact_out.intra_round_corrs {
                        let (lo, hi) = (a.min(b), a.max(b));
                        intra_conflicts
                            .entry(hi)
                            .or_default()
                            .push((lo, corr.abs()));
                    }
                } else {
                    return Err(invalid("expected ExactDeduped"));
                }
            }
        }
    }

    let mut accepted_count = 0usize;
    let mut accepted_positions: BTreeSet<usize> = BTreeSet::new();
    let max_corr_limit = config.dedup_gate.max_abs_rank_corr;

    for item in gate1_passed {
        if stop.load(Ordering::Acquire) {
            return Ok(GpRunOutcome::Cancelled);
        }
        let Gate1Survivor {
            pos,
            elite_index,
            entry,
            val_icir,
            checked,
            expr_toml,
            eval_res,
        } = item;

        if accepted_count >= config.evolution.max_accepted {
            store.write_tx(|tx| {
                FactorStore::record_gp_elite_in(
                    tx,
                    run_id,
                    InsertGpEliteInput {
                        elite_index,
                        generation_found: entry.individual.generation_found,
                        factor_id: None,
                        expr_hash: &checked.expr_hash,
                        expr_toml: &expr_toml,
                        parent_factor_ids: &entry.individual.ancestors,
                        ast_nodes: entry.individual.ast_nodes,
                        ast_depth: entry.individual.ast_depth,
                        train_icir: entry.train_icir,
                        val_icir: Some(val_icir),
                        rank_autocorr_1d: entry.rank_autocorr_1d,
                        max_range_corr: Some(entry.max_range_corr),
                        outcome: GpEliteOutcome::Gate1Failed,
                        diagnostic_json: r#"{"reason":"max_accepted_reached"}"#,
                        elapsed_ms: 0,
                    },
                )
            })?;
            continue;
        }

        // Check Gate 2 exact historical and intra-batch conflicts against already-accepted survivors.
        let mut worst_hist: Option<(i64, f64)> = None;
        if let Some(hits) = historical_conflicts.get(&pos) {
            for &(fid, corr) in hits {
                let abs_c = corr.abs();
                if abs_c >= max_corr_limit && worst_hist.is_none_or(|(_, prev)| abs_c > prev) {
                    worst_hist = Some((fid, abs_c));
                }
            }
        }
        let mut worst_intra: Option<(usize, f64)> = None;
        if let Some(hits) = intra_conflicts.get(&pos) {
            for &(other_pos, abs_c) in hits {
                if accepted_positions.contains(&other_pos)
                    && abs_c >= max_corr_limit
                    && worst_intra.is_none_or(|(_, prev)| abs_c > prev)
                {
                    worst_intra = Some((other_pos, abs_c));
                }
            }
        }
        if worst_hist.is_some() || worst_intra.is_some() {
            let max_c = worst_hist
                .map(|(_, c)| c)
                .into_iter()
                .chain(worst_intra.map(|(_, c)| c))
                .fold(entry.max_range_corr, f64::max);
            let diag = serde_json::json!({
                "historical_conflict": worst_hist.map(|(fid, c)| serde_json::json!({"factor_id": fid, "abs_corr": c})),
                "intra_conflict": worst_intra.map(|(other_pos, c)| serde_json::json!({"candidate_pos": other_pos, "abs_corr": c})),
                "threshold": max_corr_limit,
            })
            .to_string();
            let market = range
                .market
                .parse::<MarketDomain>()
                .map_err(|e| invalid(e.to_string()))?;
            let compiled = qsuite_factor::compile_expr(market, &expr_toml)
                .map_err(FactorStoreError::Factor)?;
            store.write_tx(|tx| {
                FactorStore::save_rejected_candidate_in(
                    tx,
                    qsuite_factor_store::SaveArenaRejectionCmd {
                        arena_id: range.id,
                        checked: &compiled,
                        origin: qsuite_factor_store::ArenaRejectionOrigin::Gp,
                        source_model: Some("stgp"),
                        hypothesis: None,
                        reason: qsuite_factor_store::ArenaRejectReason::TooCorrelated,
                        summary_json: &diag,
                    },
                )?;
                FactorStore::record_gp_elite_in(
                    tx,
                    run_id,
                    InsertGpEliteInput {
                        elite_index,
                        generation_found: entry.individual.generation_found,
                        factor_id: None,
                        expr_hash: &checked.expr_hash,
                        expr_toml: &expr_toml,
                        parent_factor_ids: &entry.individual.ancestors,
                        ast_nodes: entry.individual.ast_nodes,
                        ast_depth: entry.individual.ast_depth,
                        train_icir: entry.train_icir,
                        val_icir: Some(val_icir),
                        rank_autocorr_1d: entry.rank_autocorr_1d,
                        max_range_corr: Some(max_c),
                        outcome: GpEliteOutcome::Gate2Dup,
                        diagnostic_json: &diag,
                        elapsed_ms: 0,
                    },
                )
            })?;
            continue;
        }

        // Write compressed fingerprint CAS blob outside the SQLite write transaction.
        let mut fp_sha: Option<(String, WireFingerprint)> = None;
        if let Some(fp) = eval_res.fingerprint
            && let Ok(bytes) = fp.data.bytes(&cand_out.blobs)
            && let Ok(sha) = put_blob(blobs_dir, bytes)
        {
            fp_sha = Some((sha, fp));
        }

        let desc = format!(
            "GP evolved (run #{run_id}, gen {}, train ICIR {:.2}, val ICIR {:.2})",
            entry.individual.generation_found,
            entry.train_icir.unwrap_or(0.0),
            val_icir
        );
        let arena_id = range.id;
        let ancestors = entry.individual.ancestors.clone();
        let report = eval_res.report;
        let max_range_corr = worst_hist
            .map(|(_, c)| c)
            .or_else(|| {
                historical_conflicts
                    .get(&pos)
                    .and_then(|v| v.iter().map(|(_, c)| c.abs()).reduce(f64::max))
            })
            .unwrap_or(entry.max_range_corr);
        let market = range
            .market
            .parse::<MarketDomain>()
            .map_err(|e| invalid(e.to_string()))?;
        let compiled =
            qsuite_factor::compile_expr(market, &expr_toml).map_err(FactorStoreError::Factor)?;
        let outcome = store.write_tx(|tx| {
            let neutralize_s = fp_sha.as_ref().map(|(_, fp)| fp.neutralize.to_string());
            let prepared_fp = match (fp_sha.as_ref(), neutralize_s.as_deref()) {
                (Some((sha, fp)), Some(neut)) => {
                    Some(qsuite_factor_store::PreparedRawFingerprint {
                        factor_id: 0,
                        fp_config_hash: &fp.fp_config_hash,
                        data_latest_date: &fp.data_latest_date,
                        start_date: &fp.start_date,
                        end_date: &fp.end_date,
                        universe: &fp.universe,
                        neutralize: neut,
                        sample_days: fp.sample_days,
                        security_count: fp.security_count,
                        coverage_ratio: fp.coverage_ratio,
                        blob_sha256: sha,
                    })
                }
                _ => None,
            };
            let saved = FactorStore::save_mined_factor_in(
                tx,
                qsuite_factor_store::SaveMinedFactorCmd {
                    arena_id,
                    factor: CreateFactorCmd {
                        market,
                        name: None,
                        description: Some(&desc),
                        definition: FactorDefinition::Expr {
                            checked: &compiled,
                            parents: &ancestors,
                        },
                        origin: FactorCreateOrigin::Mined {
                            source: MinedFactorSource::Gp,
                            source_model: Some("stgp"),
                            arena_id,
                        },
                        on_duplicate: DuplicatePolicy::ReuseOriented,
                    },
                    eval: qsuite_factor_store::EvalReportPayload::CrossSectional(&report),
                    fingerprint: prepared_fp.as_ref(),
                    status: MiningArenaFactorStatus::Accepted,
                    status_note: None,
                },
            )?;
            let factor_id = saved.factor.id;
            FactorStore::record_gp_elite_in(
                tx,
                run_id,
                InsertGpEliteInput {
                    elite_index,
                    generation_found: entry.individual.generation_found,
                    factor_id: Some(factor_id),
                    expr_hash: &checked.expr_hash,
                    expr_toml: &expr_toml,
                    parent_factor_ids: &ancestors,
                    ast_nodes: entry.individual.ast_nodes,
                    ast_depth: entry.individual.ast_depth,
                    train_icir: entry.train_icir,
                    val_icir: Some(val_icir),
                    rank_autocorr_1d: entry.rank_autocorr_1d,
                    max_range_corr: Some(max_range_corr),
                    outcome: GpEliteOutcome::Accepted,
                    diagnostic_json: "{}",
                    elapsed_ms: 0,
                },
            )?;
            Ok(GpEliteOutcome::Accepted)
        })?;
        if outcome == GpEliteOutcome::Accepted {
            accepted_count += 1;
            accepted_positions.insert(pos);
        }
    }

    Ok(GpRunOutcome::Completed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compute_split_dates_produces_non_overlapping_windows_and_rejects_short_holdout() {
        let s = compute_split_dates("2020-01-01", "2022-12-31", 0.70).unwrap();
        assert_eq!(s.train_start.to_string(), "2020-01-01");
        assert_eq!(s.val_end.to_string(), "2022-12-31");
        assert!(s.train_end < s.val_start);

        let err = compute_split_dates("2022-10-01", "2022-12-31", 0.70).unwrap_err();
        assert!(err.to_string().contains("too short"));
    }
}
