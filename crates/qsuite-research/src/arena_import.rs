use super::*;
use qsuite_core::MarketDomain;
use qsuite_eval::{EvalConfig, EvalSummaryConfig, cross_sectional_eval_config_hash};
use qsuite_factor::{CheckedFactor, compile_expr};
use qsuite_factor_service::{
    AdmitImportedFactorCmd, AdmitImportedFactorResult, ArenaImportCandidate,
    ArenaImportExecutionOutcome, ArenaImportOptions, ArenaImportOutcome, ArenaImportRunPhase,
    ArenaImportRunStatus, ArenaRejectReason, DEFAULT_ARENA_IMPORT_MAX_ABS_RANK_CORR, FactorService,
    FactorServiceError, MiningArenaFactorStatus, MiningArenaRecord, PreparedRawFingerprint,
};
use qsuite_factor_types::eval::{
    CompressedFingerprint, FactorEvalReport, TimeSeriesEvalConfig, TimeSeriesEvalReport,
};
use qsuite_factor_types::gate::{DedupGateConfig, QualityGateConfig, TimeSeriesQualityGateConfig};
use qsuite_storage::blobs::put_blob;
use qsuite_worker_proto::gate::{
    evaluate_quality_gate, evaluate_time_series_quality_gate, validate_crypto_eval_report,
    verify_eval_report_fee_bps,
};
use qsuite_worker_proto::{
    BlobAttachmentBuilder, ComputeKind, ComputeRequest, ComputeResponse, ContextMeta,
    DedupCandidateSpec, EvalCryptoFactorRequest, EvalGruRequest, EvalGruResponse, EvalSeedBatch,
    EvalSeedItem, ExactDedupBatch, GruEvalTask, LogicalScreenRequest, LogicalScreenShard,
    PrepareSeedEvalRequest, ProtoError, ScreenRepChunk, ScreenShardDelta, ScreenShardProvider,
    StreamDecision, WireCurationRep, compute_screen_shard_revision, pack_wire_fingerprint,
    screen_shard_index,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};

const LOAD_REPS_BATCH: usize = 64;
const META_PAGE_SIZE: usize = 512;
const MAX_DRIFT_RETRIES: usize = 5;
const SCREEN_DOMAIN: &str = "arena_import";

type ScreenPlan = (
    Vec<LogicalScreenShard>,
    Vec<Vec<i64>>,
    Vec<BTreeMap<i64, String>>,
);
type PackedCandidateFps = (Vec<WireCurationRep>, Vec<u8>, BTreeMap<i64, usize>);
type CoarseScreenMatches = (BTreeMap<usize, BTreeSet<i64>>, BTreeSet<(usize, usize)>);
type ExactDedupMatches = (
    BTreeMap<usize, Vec<(i64, f64)>>,
    BTreeMap<(usize, usize), f64>,
);
type EvalJobMeta = (
    ArenaImportCandidate,
    CheckedFactor,
    Option<(i64, FactorEvalReport)>,
);

struct SpecSupplyGuard<'a> {
    backend: &'a mut dyn KernelBackend,
    spec: ComputeDemandSpec,
}

impl<'a> SpecSupplyGuard<'a> {
    fn new(backend: &'a mut dyn KernelBackend, kind: ComputeKind, units: usize) -> Self {
        let spec = ComputeDemandSpec::for_kind(kind);
        backend.report_supply_spec(SCREEN_DOMAIN, spec.clone(), units, units);
        Self { backend, spec }
    }
}

impl Drop for SpecSupplyGuard<'_> {
    fn drop(&mut self) {
        self.backend
            .report_supply_spec(SCREEN_DOMAIN, self.spec.clone(), 0, 0);
    }
}

fn check_import_stop(store: &FactorService, run_id: i64, stop: Option<&AtomicBool>) -> Result<()> {
    if stop.is_some_and(|s| s.load(Ordering::Acquire)) {
        return Err(FactorServiceError::Interrupted("cancelled".into()));
    }
    if !store.is_arena_import_active_running(run_id)? {
        return Err(FactorServiceError::Interrupted("cancelled".into()));
    }
    Ok(())
}

fn arena_asset_scope(arena: &MiningArenaRecord) -> &'static str {
    if arena.universe == "all-etf" {
        "etf_only"
    } else {
        "stock_only"
    }
}

fn build_crypto_ts_eval(arena: &MiningArenaRecord) -> Result<(Vec<String>, TimeSeriesEvalConfig)> {
    let interval = arena
        .bar_interval
        .parse::<qsuite_core::BarInterval>()
        .map_err(|e| invalid(format!("invalid bar_interval: {e}")))?;
    let start_date = chrono::NaiveDate::parse_from_str(&arena.start_date, "%Y-%m-%d")
        .map_err(|e| invalid(format!("invalid start_date: {e}")))?;
    let end_date = chrono::NaiveDate::parse_from_str(&arena.end_date, "%Y-%m-%d")
        .map_err(|e| invalid(format!("invalid end_date: {e}")))?;
    let start_time_ms = start_date
        .and_hms_opt(0, 0, 0)
        .ok_or_else(|| invalid("invalid start_date boundary"))?
        .and_utc()
        .timestamp_millis();
    let end_time_ms = end_date
        .succ_opt()
        .and_then(|d| d.and_hms_opt(0, 0, 0))
        .ok_or_else(|| invalid("invalid end_date boundary"))?
        .and_utc()
        .timestamp_millis()
        - 1;
    if start_time_ms > end_time_ms {
        return Err(invalid(format!(
            "start_time_ms ({start_time_ms}) exceeds end_time_ms ({end_time_ms})"
        )));
    }
    let exec_price = arena
        .exec_price
        .parse::<ExecPriceMode>()
        .map_err(|e| invalid(format!("invalid exec_price: {e}")))?;
    let ts_cfg = TimeSeriesEvalConfig {
        interval,
        start_time_ms,
        end_time_ms: Some(end_time_ms),
        fee_bps: arena.fee_bps,
        exec_price,
        ..TimeSeriesEvalConfig::new(interval, start_time_ms)
    };
    ts_cfg.validate().map_err(invalid)?;
    Ok((vec![arena.universe.clone()], ts_cfg))
}

struct ArenaImportShardProvider<'a> {
    store: &'a FactorService,
    fp_config_hash: &'a str,
    expected_dims: (usize, usize),
    groups: &'a [Vec<i64>],
    expected_shas: &'a [BTreeMap<i64, String>],
}

impl ScreenShardProvider for ArenaImportShardProvider<'_> {
    fn delta_for(&self, _shard_id: u32, _base_revision: u64) -> Option<ScreenShardDelta> {
        None
    }

    fn full_ids(
        &self,
        shard_id: u32,
        range: std::ops::Range<usize>,
    ) -> std::result::Result<Vec<i64>, ProtoError> {
        let Some(ids) = self.groups.get(shard_id as usize) else {
            return Err(ProtoError::Invalid("unknown logical shard"));
        };
        let start = range.start.min(ids.len());
        let end = range.end.min(ids.len());
        Ok(ids[start..end].to_vec())
    }

    fn load_reps(
        &self,
        ids: &[i64],
        max_expanded_bytes: usize,
        max_blob_bytes: usize,
        stop: &AtomicBool,
    ) -> std::result::Result<(usize, ScreenRepChunk), ProtoError> {
        if stop.load(Ordering::Acquire) {
            return Err(ProtoError::Cancelled);
        }
        if ids.is_empty() {
            return Ok((0, ScreenRepChunk::default()));
        }
        let max_expanded = max_expanded_bytes.max(1);
        let max_blob = max_blob_bytes.max(1);
        let batch = &ids[..ids.len().min(LOAD_REPS_BATCH)];
        let rows = self
            .store
            .list_fingerprints(self.fp_config_hash, batch)
            .map_err(|e| ProtoError::Storage(e.to_string()))?;
        let mut by_id: BTreeMap<i64, qsuite_factor_types::FingerprintRecord> =
            rows.into_iter().map(|r| (r.factor_id, r)).collect();
        let blobs_dir = self.store.blobs_dir();
        let mut reps = Vec::new();
        let mut builder = BlobAttachmentBuilder::with_max_bytes(max_blob);
        let mut expanded = 0usize;
        let mut consumed = 0usize;
        for &id in batch {
            if stop.load(Ordering::Acquire) {
                return Err(ProtoError::Cancelled);
            }
            let Some(rec) = by_id.remove(&id) else {
                return Err(ProtoError::Storage(format!(
                    "missing representative fingerprint blob for factor #{id}"
                )));
            };
            if rec.fp_config_hash.as_str() != self.fp_config_hash
                || (rec.security_count, rec.sample_days) != self.expected_dims
            {
                return Err(ProtoError::Storage(format!(
                    "fingerprint context mismatch for factor #{id}"
                )));
            }
            if let Some(expected_sha) = self
                .expected_shas
                .get(screen_shard_index(id, self.expected_shas.len()))
                .and_then(|m| m.get(&id))
                && rec.blob_sha256.as_str() != *expected_sha
            {
                return Err(ProtoError::Storage(format!(
                    "fingerprint blob sha256 mismatch for factor #{id}"
                )));
            }
            let est = rec
                .sample_days
                .checked_mul(rec.security_count)
                .ok_or(ProtoError::TooLarge)?;
            if consumed > 0 && expanded.saturating_add(est) > max_expanded {
                break;
            }
            if est > max_expanded {
                return Err(ProtoError::TooLarge);
            }
            let snap = builder.clone();
            let wire = match pack_wire_fingerprint(&rec, &blobs_dir, &mut builder) {
                Ok(w) => w,
                Err(ProtoError::TooLarge) if consumed > 0 => {
                    builder = snap;
                    break;
                }
                Err(e) => return Err(e),
            };
            expanded = expanded.saturating_add(est);
            reps.push(WireCurationRep {
                factor_id: id,
                fingerprint: wire,
            });
            consumed += 1;
        }
        Ok((
            consumed,
            ScreenRepChunk {
                reps,
                blobs: builder.into_bytes(),
            },
        ))
    }
}

fn load_accepted_hashes(
    store: &FactorService,
    arena_id: i64,
    ic_horizon: u32,
) -> Result<(BTreeSet<i64>, BTreeMap<String, i64>)> {
    let mut ids = BTreeSet::new();
    let mut by_canonical: BTreeMap<String, i64> = BTreeMap::new();
    let mut cursor = None;
    loop {
        let page = store.list_arena_factor_hashes_for_horizon(
            arena_id,
            cursor,
            META_PAGE_SIZE,
            Some(ic_horizon),
        )?;
        if page.is_empty() {
            break;
        }
        let last = page.last().unwrap().factor_id;
        let len = page.len();
        for row in page {
            if row.status == MiningArenaFactorStatus::Accepted {
                ids.insert(row.factor_id);
                by_canonical
                    .entry(row.canonical_hash)
                    .or_insert(row.factor_id);
            }
        }
        if len < META_PAGE_SIZE {
            break;
        }
        cursor = Some(last);
    }
    Ok((ids, by_canonical))
}

fn load_accepted_fp_meta(
    store: &FactorService,
    arena_id: i64,
    fp_config_hash: &str,
    expected_dims: (usize, usize),
    ic_horizon: u32,
) -> Result<(BTreeMap<i64, String>, Vec<i64>)> {
    let mut fp_shas = BTreeMap::new();
    let mut missing = Vec::new();
    let mut after_id = 0i64;
    loop {
        let page = store.list_accepted_expr_fingerprint_meta_page_in_arena_for_horizon(
            arena_id,
            fp_config_hash,
            expected_dims,
            after_id,
            META_PAGE_SIZE,
            Some(ic_horizon),
        )?;
        if page.is_empty() {
            break;
        }
        let last = page.last().unwrap().factor_id;
        let len = page.len();
        for row in page {
            match row.fp {
                Some((sha, _)) => {
                    fp_shas.insert(row.factor_id, sha);
                }
                None => missing.push(row.factor_id),
            }
        }
        if len < META_PAGE_SIZE {
            break;
        }
        after_id = last;
    }
    Ok((fp_shas, missing))
}

fn build_screen_plan(
    fp_config_hash: &str,
    fp_shas: &BTreeMap<i64, String>,
    expected_dims: (usize, usize),
) -> ScreenPlan {
    let total = DEFAULT_SCREEN_SHARDS.max(1);
    let mut groups = vec![Vec::new(); total];
    let mut shas = vec![BTreeMap::new(); total];
    for (&id, sha) in fp_shas {
        let idx = screen_shard_index(id, total);
        groups[idx].push(id);
        shas[idx].insert(id, sha.clone());
    }
    let sample_bytes = expected_dims.0.saturating_mul(expected_dims.1).max(1024);
    let mut logical_shards = Vec::new();
    for (idx, ids) in groups.iter().enumerate() {
        if ids.is_empty() {
            continue;
        }
        let target_revision = compute_screen_shard_revision(
            fp_config_hash,
            idx,
            total,
            ids.iter()
                .map(|&id| (id, shas[idx].get(&id).map(String::as_str))),
        );
        logical_shards.push(LogicalScreenShard {
            shard_id: idx as u32,
            total_shards: total as u32,
            probe_base_revision: None,
            target_revision,
            representative_count: ids.len(),
            estimated_bytes: (ids.len() as u64)
                .saturating_mul(sample_bytes.saturating_add(4096) as u64),
        });
    }
    (logical_shards, groups, shas)
}

fn pack_candidate_fingerprints(
    store: &FactorService,
    fp_config_hash: &str,
    expected_dims: (usize, usize),
    passer_ids: &[(usize, i64)],
) -> Result<PackedCandidateFps> {
    let ids: Vec<i64> = passer_ids.iter().map(|&(_, fid)| fid).collect();
    let rows = store.list_fingerprints(fp_config_hash, &ids)?;
    let by_id: BTreeMap<i64, _> = rows.into_iter().map(|r| (r.factor_id, r)).collect();
    let blobs_dir = store.blobs_dir();
    let mut builder = BlobAttachmentBuilder::new();
    let mut packed = Vec::with_capacity(passer_ids.len());
    let mut pos_by_temp_id = BTreeMap::new();
    for &(pos, fid) in passer_ids {
        let Some(rec) = by_id.get(&fid) else {
            return Err(invalid(format!(
                "missing persisted fingerprint for import candidate #{fid}"
            )));
        };
        if (rec.security_count, rec.sample_days) != expected_dims {
            return Err(invalid(format!(
                "fingerprint dims mismatch for import candidate #{fid}: expected {expected_dims:?}, got {:?}",
                (rec.security_count, rec.sample_days)
            )));
        }
        let wire = pack_wire_fingerprint(rec, &blobs_dir, &mut builder).map_err(proto_error)?;
        let temp_id = -(1 + pos as i64);
        pos_by_temp_id.insert(temp_id, pos);
        packed.push(WireCurationRep {
            factor_id: temp_id,
            fingerprint: wire,
        });
    }
    Ok((packed, builder.into_bytes(), pos_by_temp_id))
}

#[expect(
    clippy::too_many_arguments,
    reason = "runs sharded coarse screen and returns suspect historical ids + intra-batch pairs"
)]
fn run_coarse_screen(
    store: &FactorService,
    backend: &mut dyn KernelBackend,
    meta: &ContextMeta,
    fp_shas: &BTreeMap<i64, String>,
    passers: &[CnAPasser],
    threshold: f64,
    fp_cfg: &FingerprintConfig,
    stop: &AtomicBool,
) -> Result<CoarseScreenMatches> {
    let mut hist_suspects: BTreeMap<usize, BTreeSet<i64>> = BTreeMap::new();
    let mut intra_pairs: BTreeSet<(usize, usize)> = BTreeSet::new();
    if passers.is_empty() || (fp_shas.is_empty() && passers.len() <= 1) {
        return Ok((hist_suspects, intra_pairs));
    }
    let passer_ids: Vec<(usize, i64)> = passers
        .iter()
        .enumerate()
        .map(|(pos, p)| (pos, p.factor_id))
        .collect();
    let (candidates, candidate_blobs, pos_by_temp_id) =
        pack_candidate_fingerprints(store, &meta.fp_config_hash, meta.expected_dims, &passer_ids)?;
    let (shards, groups, expected_shas) =
        build_screen_plan(&meta.fp_config_hash, fp_shas, meta.expected_dims);
    let provider = ArenaImportShardProvider {
        store,
        fp_config_hash: &meta.fp_config_hash,
        expected_dims: meta.expected_dims,
        groups: &groups,
        expected_shas: &expected_shas,
    };
    // Ensure at least one empty shard when screening intra-batch candidates against an empty arena.
    let mut req_shards = shards;
    let include_intra = passers.len() > 1;
    if req_shards.is_empty() && include_intra {
        req_shards.push(LogicalScreenShard {
            shard_id: 0,
            total_shards: DEFAULT_SCREEN_SHARDS.max(1) as u32,
            probe_base_revision: None,
            target_revision: 0,
            representative_count: 0,
            estimated_bytes: 0,
        });
    }
    let units = candidates.len().saturating_mul(fp_shas.len().max(1)).max(1);
    let guard = SpecSupplyGuard::new(backend, ComputeKind::CurateScreen, units);
    let req = LogicalScreenRequest {
        domain: SCREEN_DOMAIN.to_owned(),
        snapshot_ref: None,
        fp_config_hash: meta.fp_config_hash.clone(),
        expected_dims: Some(meta.expected_dims),
        threshold,
        fp: fp_cfg.clone(),
        include_intra_candidates: include_intra,
        signed: false,
        shards: req_shards,
        candidates,
        candidate_blobs,
    };
    let screen_res = guard
        .backend
        .execute_screen_stream(req, &provider, stop, &mut |chunk| {
            if stop.load(Ordering::Acquire) {
                return Err(ProtoError::Cancelled);
            }
            for (offset, hits) in chunk.matches.into_iter().enumerate() {
                let c_pos = chunk.candidate_range.start + offset;
                for h in hits {
                    if h.id < 0 {
                        if let Some(&o_pos) = pos_by_temp_id.get(&h.id)
                            && o_pos != c_pos
                        {
                            intra_pairs.insert((o_pos.min(c_pos), o_pos.max(c_pos)));
                        }
                    } else {
                        hist_suspects.entry(c_pos).or_default().insert(h.id);
                    }
                }
            }
            Ok(StreamDecision::Continue)
        });
    drop(guard);
    screen_res.map_err(proto_error)?;
    Ok((hist_suspects, intra_pairs))
}

#[expect(
    clippy::too_many_arguments,
    reason = "executes ExactDedup batch on suspect historical and intra-batch pairs"
)]
fn run_exact_dedup_batch(
    store: &FactorService,
    backend: &mut dyn KernelBackend,
    eval: &EvalConfig,
    fp_cfg: &FingerprintConfig,
    dedup_gate: &DedupGateConfig,
    panel_scope: &str,
    passers: &[CnAPasser],
    hist_suspects: &BTreeMap<usize, BTreeSet<i64>>,
    intra_pairs: &BTreeSet<(usize, usize)>,
    stop: &AtomicBool,
) -> Result<ExactDedupMatches> {
    let mut all_hist_ids: BTreeSet<i64> = BTreeSet::new();
    for set in hist_suspects.values() {
        all_hist_ids.extend(set.iter().copied());
    }
    let hist_vec: Vec<i64> = all_hist_ids.iter().copied().collect();
    let hist_tomls = store.load_arena_import_expr_tomls(&hist_vec)?;
    let mut exact_warmup = 0usize;
    let mut valid_historical = Vec::with_capacity(hist_tomls.len());
    let mut valid_hist_ids = BTreeSet::new();
    for (fid, toml) in hist_tomls {
        if let Ok(checked) = compile_expr(MarketDomain::CnA, &toml) {
            exact_warmup = exact_warmup.max(checked.warmup_days);
            valid_hist_ids.insert(fid);
            valid_historical.push((fid, toml));
        }
    }
    let intra_endpoints: BTreeSet<usize> = intra_pairs.iter().flat_map(|&(a, b)| [a, b]).collect();
    let mut candidates = Vec::new();
    for (pos, p) in passers.iter().enumerate() {
        let hist_ids: Vec<i64> = hist_suspects
            .get(&pos)
            .map(|s| {
                s.iter()
                    .copied()
                    .filter(|id| valid_hist_ids.contains(id))
                    .collect()
            })
            .unwrap_or_default();
        if hist_ids.is_empty() && !intra_endpoints.contains(&pos) {
            continue;
        }
        exact_warmup = exact_warmup.max(p.checked.warmup_days);
        candidates.push(DedupCandidateSpec {
            candidate_pos: pos,
            expr_hash: p.checked.expr_hash.clone(),
            expr_toml: p.expr_toml.clone(),
            historical_suspect_ids: hist_ids,
        });
    }
    let pair_vec: Vec<(usize, usize)> = intra_pairs.iter().copied().collect();
    if candidates.is_empty() {
        return Ok((BTreeMap::new(), BTreeMap::new()));
    }
    let units = candidates
        .iter()
        .map(|c| c.historical_suspect_ids.len())
        .sum::<usize>()
        .saturating_add(pair_vec.len())
        .max(1);
    let guard = SpecSupplyGuard::new(backend, ComputeKind::ExactDedup, units);
    let req = ComputeRequest::ExactDedup(ExactDedupBatch {
        eval: eval.clone(),
        fp: fp_cfg.clone(),
        dedup_gate: dedup_gate.clone(),
        warmup_days: exact_warmup,
        panel_scope: panel_scope.to_owned(),
        candidates,
        historical_factors: valid_historical,
        intra_round_pairs: pair_vec,
    });
    let res = guard.backend.execute_request(req, stop);
    drop(guard);
    let ComputeResponse::DedupCompleted(out) = res.map_err(proto_error)? else {
        return Err(invalid("expected DedupCompleted"));
    };
    let mut intra_map = BTreeMap::new();
    for (a, b, corr) in out.intra_round_corrs {
        let key = (a.min(b), a.max(b));
        let abs = corr.abs();
        intra_map
            .entry(key)
            .and_modify(|prev: &mut f64| {
                if abs > prev.abs() {
                    *prev = corr;
                }
            })
            .or_insert(corr);
    }
    Ok((out.historical_conflicts_by_pos, intra_map))
}

struct CnAReady {
    factor_id: i64,
    expr_toml: String,
    checked: CheckedFactor,
    eval_id: i64,
    eval_cache_hit: bool,
    report: FactorEvalReport,
}

struct CnAPasser {
    factor_id: i64,
    expr_toml: String,
    checked: CheckedFactor,
    eval_id: i64,
    eval_cache_hit: bool,
    rank_ic_mean: Option<f64>,
    rank_ic_ann_ir: Option<f64>,
}

struct CryptoReady {
    factor_id: i64,
    canonical_hash: String,
    checked: CheckedFactor,
    eval_id: i64,
    eval_cache_hit: bool,
    report: TimeSeriesEvalReport,
}

fn persist_compressed_fp(store: &FactorService, compressed: &CompressedFingerprint) -> Result<()> {
    let sha = put_blob(&store.blobs_dir(), &compressed.blob_bytes)?;
    if sha != compressed.blob_sha256.as_str() {
        return Err(FactorServiceError::Storage(format!(
            "fingerprint blob sha256 mismatch after CAS write: expected {}, got {sha}",
            compressed.blob_sha256.as_str()
        )));
    }
    Ok(())
}

pub fn execute_arena_import_run_with_backend(
    store: &FactorService,
    run_id: i64,
    backend: &mut dyn KernelBackend,
    stop: Option<&AtomicBool>,
) -> Result<ArenaImportExecutionOutcome> {
    match execute_inner(store, run_id, backend, stop) {
        Ok(ArenaImportExecutionOutcome::Interrupted) | Err(FactorServiceError::Interrupted(_)) => {
            let _ = store.finalize_cancelling_arena_import_run(run_id);
            Ok(ArenaImportExecutionOutcome::Interrupted)
        }
        result => result,
    }
}

fn execute_inner(
    store: &FactorService,
    run_id: i64,
    backend: &mut dyn KernelBackend,
    stop: Option<&AtomicBool>,
) -> Result<ArenaImportExecutionOutcome> {
    let mut run = store.get_arena_import_run(run_id)?;
    if run.status == ArenaImportRunStatus::Queued {
        run = store.mark_arena_import_run_running(run_id)?;
    }
    match run.status {
        ArenaImportRunStatus::Completed => {
            return Ok(ArenaImportExecutionOutcome::Completed(Box::new(run)));
        }
        ArenaImportRunStatus::Running => {}
        _ => return Ok(ArenaImportExecutionOutcome::Interrupted),
    }

    let arena = store.get_mining_arena(&run.arena_id.to_string())?.arena;
    if !store.set_arena_import_stage(run_id, ArenaImportRunPhase::Selecting)? {
        return Ok(ArenaImportExecutionOutcome::Interrupted);
    }
    check_import_stop(store, run_id, stop)?;

    let selection = store.select_arena_import_candidates(arena.id, &run.options)?;
    if !store.init_arena_import_items(run_id, &selection)? {
        return Ok(ArenaImportExecutionOutcome::Interrupted);
    }
    if selection.eligible.is_empty() {
        let done = store.complete_arena_import_run(run_id)?;
        return Ok(ArenaImportExecutionOutcome::Completed(Box::new(done)));
    }

    let idle = AtomicBool::new(false);
    let stop_flag = stop.unwrap_or(&idle);
    if arena.market == "crypto" {
        execute_crypto(
            store,
            run_id,
            &arena,
            &run.options,
            selection,
            backend,
            stop_flag,
        )?;
    } else {
        execute_cn_a(
            store,
            run_id,
            &arena,
            &run.options,
            selection,
            backend,
            stop_flag,
        )?;
    }

    check_import_stop(store, run_id, stop)?;
    let done = store.complete_arena_import_run(run_id)?;
    Ok(ArenaImportExecutionOutcome::Completed(Box::new(done)))
}

fn execute_cn_a(
    store: &FactorService,
    run_id: i64,
    arena: &MiningArenaRecord,
    opts: &ArenaImportOptions,
    selection: qsuite_factor_service::ArenaImportSelection,
    backend: &mut dyn KernelBackend,
    stop: &AtomicBool,
) -> Result<()> {
    let scope = arena_asset_scope(arena);
    let mut compiled: Vec<(ArenaImportCandidate, CheckedFactor)> = Vec::new();
    for cand in selection.eligible {
        check_import_stop(store, run_id, Some(stop))?;
        match compile_expr(MarketDomain::CnA, &cand.expr_toml) {
            Ok(checked) => {
                let compat = matches!(checked.asset_scope.as_str(), "universal")
                    || checked.asset_scope.as_str() == scope;
                if !compat {
                    let detail = serde_json::json!({
                        "reason": format!(
                            "asset_scope {} incompatible with arena universe {}",
                            checked.asset_scope.as_str(),
                            arena.universe
                        )
                    })
                    .to_string();
                    store.record_arena_import_non_accepted_item(
                        run_id,
                        arena.id,
                        cand.factor_id,
                        ArenaImportOutcome::EvalFailed,
                        None,
                        false,
                        None,
                        None,
                        None,
                        None,
                        Some(&detail),
                        None,
                    )?;
                } else {
                    compiled.push((cand, checked));
                }
            }
            Err(err) => {
                let detail = serde_json::json!({"reason": err.to_string()}).to_string();
                store.record_arena_import_non_accepted_item(
                    run_id,
                    arena.id,
                    cand.factor_id,
                    ArenaImportOutcome::EvalFailed,
                    None,
                    false,
                    None,
                    None,
                    None,
                    None,
                    Some(&detail),
                    None,
                )?;
            }
        }
    }
    if compiled.is_empty() {
        return Ok(());
    }

    if !store.set_arena_import_stage(run_id, ArenaImportRunPhase::Evaluating)? {
        return Err(FactorServiceError::Interrupted("cancelled".into()));
    }

    let start_date: TradeDate = arena
        .start_date
        .parse()
        .map_err(|e| invalid(format!("invalid arena start_date: {e}")))?;
    let end_date: TradeDate = arena
        .end_date
        .parse()
        .map_err(|e| invalid(format!("invalid arena end_date: {e}")))?;
    let prep_seed_req = PrepareSeedEvalRequest {
        segment_start: start_date,
        segment_end: Some(end_date),
        universe: arena.universe.parse().map_err(invalid)?,
        benchmark: arena.benchmark.parse().map_err(invalid)?,
        min_list_days: arena
            .min_list_days
            .try_into()
            .map_err(|_| invalid("invalid min_list_days"))?,
        neutralize: arena.neutralize.parse().map_err(invalid)?,
        exec_price: arena.exec_price.parse().map_err(invalid)?,
        fee_bps: qsuite_eval::normalize_fee_bps(arena.fee_bps),
        custom_head: None,
        periods_per_year: None,
    };
    let ComputeResponse::SeedEvalPrepared(prep_seed) = compute(
        backend,
        ComputeRequest::PrepareSeedEval(prep_seed_req),
        Some(stop),
    )?
    else {
        return Err(invalid("expected SeedEvalPrepared"));
    };
    let mut eval_cfg = prep_seed.eval;
    eval_cfg.ic_horizon = arena.ic_horizon as usize;
    eval_cfg.quantiles = true;
    let fp_cfg = FingerprintConfig::default();

    let ComputeResponse::EvalGru(prep_gru_boxed) = compute(
        backend,
        ComputeRequest::EvalGru(EvalGruRequest {
            eval: eval_cfg.clone(),
            fp: fp_cfg.clone(),
            task: GruEvalTask::Prepare,
            blobs: Vec::new(),
        }),
        Some(stop),
    )?
    else {
        return Err(invalid("expected EvalGru Prepared"));
    };
    let EvalGruResponse::Prepared {
        meta,
        universe_avg,
        resolved_end,
        data_latest_date,
        manifest_id,
    } = *prep_gru_boxed
    else {
        return Err(invalid("expected EvalGruResponse::Prepared"));
    };
    let resolved_start = prep_seed
        .calendar_dates
        .iter()
        .filter_map(|s| s.parse::<TradeDate>().ok())
        .find(|&d| d >= eval_cfg.start)
        .unwrap_or(eval_cfg.start);
    let eval_summary = EvalSummaryConfig {
        start_date: resolved_start,
        end_date: resolved_end,
        data_latest_date,
        trading_days: 0,
        warmup_days: 0,
        universe: eval_cfg.universe.to_string(),
        benchmark: eval_cfg.resolved_benchmark().to_string(),
        min_list_days: eval_cfg.min_list_days,
        neutralize: eval_cfg
            .neutralize
            .unwrap_or_else(|| NeutralizeMode::default_for(&eval_cfg.universe)),
        exec_price: eval_cfg.exec_price,
        fee_bps: qsuite_eval::normalize_fee_bps(eval_cfg.fee_bps),
        truncation: eval_cfg.truncation,
        decay: eval_cfg.decay,
        booksize: eval_cfg.booksize,
        ic_horizon: eval_cfg.ic_horizon,
        quantiles: eval_cfg.quantiles,
    };
    let eval_config_hash = cross_sectional_eval_config_hash(
        &eval_summary,
        &BTreeMap::new(),
        &manifest_id,
        Some((eval_cfg.custom_head, eval_cfg.periods_per_year)),
    )?;

    let ids: Vec<i64> = compiled.iter().map(|(c, _)| c.factor_id).collect();
    let cache = store.load_cn_a_import_cache(
        &ids,
        &eval_config_hash,
        &meta.fp_config_hash,
        meta.expected_dims,
    )?;

    let mut ready: Vec<CnAReady> = Vec::with_capacity(compiled.len());
    let mut jobs: Vec<EvalSeedItem> = Vec::new();
    let mut job_meta: Vec<EvalJobMeta> = Vec::new();
    let mut warmup_days = 0usize;

    for (cand, checked) in compiled {
        match cache.get(&cand.factor_id) {
            Some(hit) if hit.has_fingerprint => {
                store.record_arena_import_eval_cache_hit(run_id, cand.factor_id, hit.eval_id)?;
                ready.push(CnAReady {
                    factor_id: cand.factor_id,
                    expr_toml: cand.expr_toml,
                    checked,
                    eval_id: hit.eval_id,
                    eval_cache_hit: true,
                    report: hit.report.clone(),
                });
            }
            Some(hit) => {
                warmup_days = warmup_days.max(checked.warmup_days);
                jobs.push(EvalSeedItem {
                    factor_id: cand.factor_id,
                    expr_toml: cand.expr_toml.clone(),
                    need_eval: false,
                    need_fingerprint: true,
                });
                job_meta.push((cand, checked, Some((hit.eval_id, hit.report.clone()))));
            }
            None => {
                warmup_days = warmup_days.max(checked.warmup_days);
                jobs.push(EvalSeedItem {
                    factor_id: cand.factor_id,
                    expr_toml: cand.expr_toml.clone(),
                    need_eval: true,
                    need_fingerprint: true,
                });
                job_meta.push((cand, checked, None));
            }
        }
    }

    if !jobs.is_empty() {
        let guard = SpecSupplyGuard::new(backend, ComputeKind::EvalSeeds, jobs.len());
        let req = ComputeRequest::EvalSeeds(EvalSeedBatch {
            fp: fp_cfg.clone(),
            eval: eval_cfg.clone(),
            warmup_days,
            omit_series: true,
            items: jobs,
        });
        let stream_res = stream_compute(
            guard.backend,
            req,
            None,
            Some(stop),
            |_, range, response| {
                let ComputeResponse::SeedsEvaluated(out) = response else {
                    return Err(invalid("expected SeedsEvaluated"));
                };
                if out.meta.panel_scope != meta.panel_scope
                    || out.meta.fp_config_hash != meta.fp_config_hash
                    || out.meta.expected_dims != meta.expected_dims
                    || out.items.len() != range.len()
                {
                    return Err(invalid("arena import batch context or dims mismatch"));
                }
                for (idx, item) in range.zip(out.items) {
                    check_import_stop(store, run_id, Some(stop))?;
                    let (cand, checked, cached) = &job_meta[idx];
                    if cand.factor_id != item.factor_id {
                        return Err(invalid("arena import EvalSeeds factor_id mismatch"));
                    }
                    let need_eval = cached.is_none();
                    if need_eval != item.report.is_some() {
                        return Err(invalid("arena import EvalSeeds report presence mismatch"));
                    }
                    let Some(wire_fp) = item.fingerprint else {
                        return Err(invalid("arena import EvalSeeds missing fingerprint"));
                    };
                    if wire_fp.fp_config_hash != meta.fp_config_hash
                        || (wire_fp.security_count, wire_fp.sample_days) != meta.expected_dims
                    {
                        return Err(invalid(
                            "arena import EvalSeeds fingerprint context mismatch",
                        ));
                    }
                    if let Some(ref rep) = item.report {
                        verify_eval_report_fee_bps(rep, eval_cfg.fee_bps).map_err(proto_error)?;
                    }
                    // Persist compressed blob to CAS STRICTLY OUTSIDE write_tx.
                    let compressed = wire_fp.to_compressed(&out.blobs).map_err(proto_error)?;
                    persist_compressed_fp(store, &compressed)?;
                    let data_latest_str = compressed.data_latest_date.to_string();
                    let start_str = compressed.start_date.to_string();
                    let end_str = compressed.end_date.to_string();
                    let neut_str = compressed.neutralize.to_string();
                    let fp_ref = PreparedRawFingerprint {
                        factor_id: cand.factor_id,
                        fp_config_hash: compressed.fp_config_hash.as_str(),
                        data_latest_date: &data_latest_str,
                        start_date: &start_str,
                        end_date: &end_str,
                        universe: &compressed.universe,
                        neutralize: &neut_str,
                        sample_days: compressed.sample_days,
                        security_count: compressed.security_count,
                        coverage_ratio: compressed.coverage_ratio,
                        blob_sha256: compressed.blob_sha256.as_str(),
                    };
                    let (eval_id, eval_cache_hit, report) = match cached {
                        Some((cached_id, cached_rep)) => {
                            store.archive_arena_import_cn_a_eval_and_fp(
                                run_id,
                                arena.id,
                                cand.factor_id,
                                None,
                                Some(&fp_ref),
                                true,
                            )?;
                            (*cached_id, true, cached_rep.clone())
                        }
                        None => {
                            let rep = item.report.unwrap();
                            let eid = store
                                .archive_arena_import_cn_a_eval_and_fp(
                                    run_id,
                                    arena.id,
                                    cand.factor_id,
                                    Some(&rep),
                                    Some(&fp_ref),
                                    false,
                                )?
                                .ok_or_else(|| invalid("missing archived eval_id"))?;
                            (eid, false, rep)
                        }
                    };
                    ready.push(CnAReady {
                        factor_id: cand.factor_id,
                        expr_toml: cand.expr_toml.clone(),
                        checked: checked.clone(),
                        eval_id,
                        eval_cache_hit,
                        report,
                    });
                }
                Ok(())
            },
        );
        drop(guard);
        stream_res?;
    }

    if !store.set_arena_import_stage(run_id, ArenaImportRunPhase::Screening)? {
        return Err(FactorServiceError::Interrupted("cancelled".into()));
    }
    check_import_stop(store, run_id, Some(stop))?;

    // Gate 1: 100% aligned with LLM/GP mining (14 checks + arena tighten, auto_flip_sign = false).
    let mut quality_gate = QualityGateConfig {
        auto_flip_sign: false,
        ..QualityGateConfig::default()
    };
    arena.tighten_quality_gate(&mut quality_gate);
    let style_gate = arena.style_gate();

    let mut passers = Vec::new();
    for item in ready {
        check_import_stop(store, run_id, Some(stop))?;
        let verdict = evaluate_quality_gate(&item.report, universe_avg, &quality_gate);
        let style_failures = style_gate.evaluate(&item.report);
        if !verdict.passed || !style_failures.is_empty() {
            let mut detail = serde_json::json!({
                "failures": verdict.failures,
                "coverage_ratio": verdict.coverage_ratio,
                "positive_period_ratio": verdict.positive_period_ratio,
                "max_single_period_share": verdict.max_single_period_share,
            });
            if !style_failures.is_empty() {
                detail["style_failures"] = serde_json::json!(style_failures);
                detail["corr_vol"] =
                    serde_json::json!(item.report.research.and_then(|r| r.corr_vol));
                detail["corr_size"] =
                    serde_json::json!(item.report.research.and_then(|r| r.corr_size));
            }
            let detail = detail.to_string();
            let reject_arg = opts.record_rejections.then_some((
                &item.checked,
                ArenaRejectReason::QualityFailed,
                arena.ic_horizon,
            ));
            store.record_arena_import_non_accepted_item(
                run_id,
                arena.id,
                item.factor_id,
                ArenaImportOutcome::QualityFailed,
                Some(item.eval_id),
                item.eval_cache_hit,
                item.report.rank_ic.mean,
                item.report.rank_ic.annualized_ir,
                None,
                None,
                Some(&detail),
                reject_arg,
            )?;
        } else {
            passers.push(CnAPasser {
                factor_id: item.factor_id,
                expr_toml: item.expr_toml,
                checked: item.checked,
                eval_id: item.eval_id,
                eval_cache_hit: item.eval_cache_hit,
                rank_ic_mean: item.report.rank_ic.mean,
                rank_ic_ann_ir: item.report.rank_ic.annualized_ir,
            });
        }
    }

    if passers.is_empty() {
        return Ok(());
    }

    // Deterministic order: rank_ic_ann_ir DESC NULLS LAST, factor_id ASC.
    passers.sort_by(|a, b| {
        match (a.rank_ic_ann_ir, b.rank_ic_ann_ir) {
            (Some(x), Some(y)) => y.total_cmp(&x),
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (None, None) => std::cmp::Ordering::Equal,
        }
        .then_with(|| a.factor_id.cmp(&b.factor_id))
    });

    // Gate 2: sharded coarse screen + ExactDedup against existing accepted + intra-batch admitted.
    let max_abs_rank_corr = opts
        .max_abs_rank_corr
        .unwrap_or(DEFAULT_ARENA_IMPORT_MAX_ABS_RANK_CORR);
    let coarse_threshold = (max_abs_rank_corr - fp_cfg.coarse_margin).max(0.0);
    let dedup_gate = DedupGateConfig {
        max_abs_rank_corr,
        coarse_margin: fp_cfg.coarse_margin,
        sample_days: fp_cfg.sample_days,
        low_coverage_fallback: fp_cfg.low_coverage_fallback,
        allow_replace: false,
        ..DedupGateConfig::default()
    };

    let mut seen_generation = store.arena_accepted_generation(arena.id)?;
    let (mut known_accepted_ids, mut existing_by_canonical) =
        load_accepted_hashes(store, arena.id, arena.ic_horizon)?;
    let (fp_shas, missing_fp_hist_ids) = load_accepted_fp_meta(
        store,
        arena.id,
        &meta.fp_config_hash,
        meta.expected_dims,
        arena.ic_horizon,
    )?;
    let (mut hist_suspects, intra_pairs) = run_coarse_screen(
        store,
        backend,
        &meta,
        &fp_shas,
        &passers,
        coarse_threshold,
        &fp_cfg,
        stop,
    )?;
    if !missing_fp_hist_ids.is_empty() {
        for pos in 0..passers.len() {
            hist_suspects
                .entry(pos)
                .or_default()
                .extend(missing_fp_hist_ids.iter().copied());
        }
    }
    let (mut hist_conflicts, intra_corrs) = run_exact_dedup_batch(
        store,
        backend,
        &eval_cfg,
        &fp_cfg,
        &dedup_gate,
        &meta.panel_scope,
        &passers,
        &hist_suspects,
        &intra_pairs,
        stop,
    )?;

    let watermark_cutoff = opts
        .max_discovery_end_date
        .as_deref()
        .unwrap_or(&arena.end_date);
    let mut admitted_positions: Vec<(usize, i64)> = Vec::new();
    let mut admitted_by_canonical: BTreeMap<String, i64> = BTreeMap::new();

    for (pos, p) in passers.iter().enumerate() {
        check_import_stop(store, run_id, Some(stop))?;

        let mut conflict: Option<(i64, f64)> = None;
        let check_conflict = |cur: &mut Option<(i64, f64)>, cid: i64, abs_c: f64| {
            if abs_c >= max_abs_rank_corr && cur.is_none_or(|(_, best)| abs_c > best) {
                *cur = Some((cid, abs_c));
            }
        };

        if let Some(&cid) = existing_by_canonical.get(&p.checked.canonical_hash) {
            check_conflict(&mut conflict, cid, 1.0);
        }
        if let Some(&cid) = admitted_by_canonical.get(&p.checked.canonical_hash) {
            check_conflict(&mut conflict, cid, 1.0);
        }
        if let Some(hits) = hist_conflicts.get(&pos) {
            for &(cid, corr) in hits {
                check_conflict(&mut conflict, cid, corr.abs());
            }
        }
        for &(earlier_pos, earlier_fid) in &admitted_positions {
            let key = (earlier_pos.min(pos), earlier_pos.max(pos));
            if let Some(&corr) = intra_corrs.get(&key) {
                check_conflict(&mut conflict, earlier_fid, corr.abs());
            }
        }

        let mut retries = 0usize;
        loop {
            if let Some((cid, abs_corr)) = conflict {
                let detail = serde_json::json!({
                    "conflict_factor_id": cid,
                    "max_abs_corr": abs_corr,
                    "threshold": max_abs_rank_corr,
                })
                .to_string();
                let reject_arg = opts.record_rejections.then_some((
                    &p.checked,
                    ArenaRejectReason::TooCorrelated,
                    arena.ic_horizon,
                ));
                store.record_arena_import_non_accepted_item(
                    run_id,
                    arena.id,
                    p.factor_id,
                    ArenaImportOutcome::TooCorrelated,
                    Some(p.eval_id),
                    p.eval_cache_hit,
                    p.rank_ic_mean,
                    p.rank_ic_ann_ir,
                    Some(cid),
                    Some(abs_corr),
                    Some(&detail),
                    reject_arg,
                )?;
                break;
            }

            let res = store.admit_imported_factor(AdmitImportedFactorCmd {
                run_id,
                arena_id: arena.id,
                factor_id: p.factor_id,
                eval_id: p.eval_id,
                eval_cache_hit: p.eval_cache_hit,
                watermark_cutoff,
                expected_generation: Some(seen_generation),
                rank_ic_mean: p.rank_ic_mean,
                rank_ic_ann_ir: p.rank_ic_ann_ir,
                fingerprint: None, // Already persisted during evaluating stage.
                detail_json: None,
            })?;
            match res {
                AdmitImportedFactorResult::Admitted => {
                    seen_generation += 1;
                    known_accepted_ids.insert(p.factor_id);
                    existing_by_canonical
                        .entry(p.checked.canonical_hash.clone())
                        .or_insert(p.factor_id);
                    admitted_by_canonical
                        .entry(p.checked.canonical_hash.clone())
                        .or_insert(p.factor_id);
                    admitted_positions.push((pos, p.factor_id));
                    break;
                }
                AdmitImportedFactorResult::FirewallBlocked(_) => break,
                AdmitImportedFactorResult::GenerationDrift { current_generation } => {
                    retries += 1;
                    if retries > MAX_DRIFT_RETRIES {
                        return Err(FactorServiceError::Conflict(
                            "concurrent arena mutations exceeded drift recheck limit".into(),
                        ));
                    }
                    check_import_stop(store, run_id, Some(stop))?;
                    let (latest_ids, latest_canon) =
                        load_accepted_hashes(store, arena.id, arena.ic_horizon)?;
                    let delta_ids: BTreeSet<i64> = latest_ids
                        .difference(&known_accepted_ids)
                        .copied()
                        .collect();
                    if let Some(&cid) = latest_canon.get(&p.checked.canonical_hash) {
                        check_conflict(&mut conflict, cid, 1.0);
                    }
                    if !delta_ids.is_empty() && conflict.is_none() {
                        let mut delta_suspects = BTreeMap::new();
                        delta_suspects.insert(pos, delta_ids);
                        let (delta_hits, _) = run_exact_dedup_batch(
                            store,
                            backend,
                            &eval_cfg,
                            &fp_cfg,
                            &dedup_gate,
                            &meta.panel_scope,
                            &passers,
                            &delta_suspects,
                            &BTreeSet::new(),
                            stop,
                        )?;
                        if let Some(hits) = delta_hits.get(&pos) {
                            hist_conflicts
                                .entry(pos)
                                .or_default()
                                .extend(hits.iter().copied());
                            for &(cid, corr) in hits {
                                check_conflict(&mut conflict, cid, corr.abs());
                            }
                        }
                    }
                    known_accepted_ids = latest_ids;
                    existing_by_canonical = latest_canon;
                    seen_generation = current_generation;
                }
            }
        }
    }

    Ok(())
}

fn execute_crypto(
    store: &FactorService,
    run_id: i64,
    arena: &MiningArenaRecord,
    opts: &ArenaImportOptions,
    selection: qsuite_factor_service::ArenaImportSelection,
    backend: &mut dyn KernelBackend,
    stop: &AtomicBool,
) -> Result<()> {
    let (instruments, ts_cfg) = build_crypto_ts_eval(arena)?;
    if !store.set_arena_import_stage(run_id, ArenaImportRunPhase::Evaluating)? {
        return Err(FactorServiceError::Interrupted("cancelled".into()));
    }
    let mut compiled: Vec<(ArenaImportCandidate, CheckedFactor)> = Vec::new();
    for cand in selection.eligible {
        check_import_stop(store, run_id, Some(stop))?;
        match compile_expr(MarketDomain::Crypto, &cand.expr_toml) {
            Ok(checked) => compiled.push((cand, checked)),
            Err(err) => {
                let detail = serde_json::json!({"reason": err.to_string()}).to_string();
                store.record_arena_import_non_accepted_item(
                    run_id,
                    arena.id,
                    cand.factor_id,
                    ArenaImportOutcome::EvalFailed,
                    None,
                    false,
                    None,
                    None,
                    None,
                    None,
                    Some(&detail),
                    None,
                )?;
            }
        }
    }
    if compiled.is_empty() {
        return Ok(());
    }
    let ids: Vec<i64> = compiled.iter().map(|(c, _)| c.factor_id).collect();
    let cache = store.load_crypto_import_cache(arena, &ids)?;
    let mut ready: Vec<CryptoReady> = Vec::with_capacity(compiled.len());
    for (cand, checked) in compiled {
        check_import_stop(store, run_id, Some(stop))?;
        if let Some(hit) = cache.get(&cand.factor_id) {
            store.record_arena_import_eval_cache_hit(run_id, cand.factor_id, hit.eval_id)?;
            ready.push(CryptoReady {
                factor_id: cand.factor_id,
                canonical_hash: cand.canonical_hash,
                checked,
                eval_id: hit.eval_id,
                eval_cache_hit: true,
                report: hit.report.clone(),
            });
            continue;
        }
        let req = EvalCryptoFactorRequest {
            spec_toml: cand.expr_toml.clone(),
            params: BTreeMap::new(),
            instruments: instruments.clone(),
            eval_config: ts_cfg.clone(),
            include_series: false,
        };
        match compute(
            backend,
            ComputeRequest::EvalCryptoFactor(Box::new(req.clone())),
            Some(stop),
        ) {
            Ok(ComputeResponse::CryptoFactorEvaluated(boxed)) => {
                validate_crypto_eval_report(&req, &boxed).map_err(proto_error)?;
                let eval_id = store.archive_arena_import_crypto_eval(
                    run_id,
                    arena.id,
                    cand.factor_id,
                    &boxed,
                )?;
                ready.push(CryptoReady {
                    factor_id: cand.factor_id,
                    canonical_hash: cand.canonical_hash,
                    checked,
                    eval_id,
                    eval_cache_hit: false,
                    report: *boxed,
                });
            }
            Ok(_) => return Err(invalid("expected CryptoFactorEvaluated")),
            Err(err) => {
                if matches!(err, FactorServiceError::Interrupted(_)) {
                    return Err(err);
                }
                let detail = serde_json::json!({"reason": err.to_string()}).to_string();
                store.record_arena_import_non_accepted_item(
                    run_id,
                    arena.id,
                    cand.factor_id,
                    ArenaImportOutcome::EvalFailed,
                    None,
                    false,
                    None,
                    None,
                    None,
                    None,
                    Some(&detail),
                    None,
                )?;
            }
        }
    }

    if !store.set_arena_import_stage(run_id, ArenaImportRunPhase::Screening)? {
        return Err(FactorServiceError::Interrupted("cancelled".into()));
    }
    let ts_gate = TimeSeriesQualityGateConfig {
        auto_flip_sign: false,
        ..TimeSeriesQualityGateConfig::default()
    };
    let mut passers = Vec::new();
    for item in ready {
        check_import_stop(store, run_id, Some(stop))?;
        let verdict = evaluate_time_series_quality_gate(&item.report, &ts_gate);
        if !verdict.passed {
            let detail = serde_json::json!({"failures": verdict.failures}).to_string();
            let reject_arg = opts.record_rejections.then_some((
                &item.checked,
                ArenaRejectReason::QualityFailed,
                arena.ic_horizon,
            ));
            store.record_arena_import_non_accepted_item(
                run_id,
                arena.id,
                item.factor_id,
                ArenaImportOutcome::QualityFailed,
                Some(item.eval_id),
                item.eval_cache_hit,
                None,
                item.report.metrics.net_sharpe,
                None,
                None,
                Some(&detail),
                reject_arg,
            )?;
        } else {
            passers.push(item);
        }
    }
    passers.sort_by(|a, b| {
        match (a.report.metrics.net_sharpe, b.report.metrics.net_sharpe) {
            (Some(x), Some(y)) => y.total_cmp(&x),
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (None, None) => std::cmp::Ordering::Equal,
        }
        .then_with(|| a.factor_id.cmp(&b.factor_id))
    });

    let (_, mut existing_by_canonical) = load_accepted_hashes(store, arena.id, arena.ic_horizon)?;
    let watermark_cutoff = opts
        .max_discovery_end_date
        .as_deref()
        .unwrap_or(&arena.end_date);
    for item in passers {
        check_import_stop(store, run_id, Some(stop))?;
        if let Some(&cid) = existing_by_canonical.get(&item.canonical_hash) {
            let detail = serde_json::json!({
                "conflict_factor_id": cid,
                "max_abs_corr": 1.0,
            })
            .to_string();
            let reject_arg = opts.record_rejections.then_some((
                &item.checked,
                ArenaRejectReason::TooCorrelated,
                arena.ic_horizon,
            ));
            store.record_arena_import_non_accepted_item(
                run_id,
                arena.id,
                item.factor_id,
                ArenaImportOutcome::TooCorrelated,
                Some(item.eval_id),
                item.eval_cache_hit,
                None,
                item.report.metrics.net_sharpe,
                Some(cid),
                Some(1.0),
                Some(&detail),
                reject_arg,
            )?;
            continue;
        }
        let res = store.admit_imported_factor(AdmitImportedFactorCmd {
            run_id,
            arena_id: arena.id,
            factor_id: item.factor_id,
            eval_id: item.eval_id,
            eval_cache_hit: item.eval_cache_hit,
            watermark_cutoff,
            expected_generation: None,
            rank_ic_mean: None,
            rank_ic_ann_ir: item.report.metrics.net_sharpe,
            fingerprint: None,
            detail_json: None,
        })?;
        if res == AdmitImportedFactorResult::Admitted {
            existing_by_canonical.insert(item.canonical_hash, item.factor_id);
        }
    }
    Ok(())
}
