mod correlation;
mod screen;
use super::*;
use chrono::{Duration, NaiveDate};
use correlation::{TrainingHistory, save_stats};
use qsuite_core::MarketDomain;
use qsuite_factor::{FactorSpec, check_factor_for_market};
use qsuite_factor_service::{GpMiningRunRecord, InsertGpEliteInput};
use qsuite_factor_types::gp::{
    GpEliteOutcome, GpFastMetrics, GpLiveProgress, GpMineConfig, GpSeedSource, GpStage,
};
use qsuite_gp::{
    EvalScoreInput, GpEngine, GpProbeSample, GpWindowProbeAudit, Individual, SeedInput,
    check_evo_val_gate_with_sign, find_single_window_in_expr, rewrite_window_in_expr,
    select_best_gp_probe_window, should_trigger_gp_window_probe,
};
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
        scope_universe: None,
        benchmark: Some(benchmark),
        min_list_days: range.min_list_days,
        neutralize: Some(neutralize),
        exec_price,
        fee_bps: normalize_fee_bps(range.fee_bps),
        truncation: 0.08,
        decay: 0,
        booksize: 10_000_000.0,
        ic_horizon: range.ic_horizon as usize,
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

const SCREEN_ENVELOPE_HEADROOM_BYTES: usize = 4096;

#[derive(Debug, Clone, Copy)]
pub(crate) struct ScreenFrameLimits {
    pub(crate) max_frame_bytes: usize,
    pub(crate) max_expanded_bytes: usize,
    pub(crate) envelope_headroom_bytes: usize,
}

impl Default for ScreenFrameLimits {
    fn default() -> Self {
        Self {
            max_frame_bytes: MAX_MESSAGE_BYTES,
            max_expanded_bytes: MAX_MESSAGE_BYTES,
            envelope_headroom_bytes: SCREEN_ENVELOPE_HEADROOM_BYTES,
        }
    }
}

struct CountingWriter(usize);

impl std::io::Write for CountingWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0 = self.0.saturating_add(buf.len());
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn json_encoded_len<T: serde::Serialize>(value: &T) -> Result<usize> {
    let mut writer = CountingWriter(0);
    serde_json::to_writer(&mut writer, value).map_err(|e| invalid(e.to_string()))?;
    Ok(writer.0)
}

fn estimate_rep_json_bytes(factor_id: i64, fp: &WireFingerprint, blob_len: usize) -> Result<usize> {
    let len = u32::try_from(blob_len).map_err(|_| proto_error(ProtoError::TooLarge))?;
    let mut probe_fp = fp.clone();
    probe_fp.data = BlobRef {
        offset: u32::MAX,
        len,
    };
    let probe = WireCurationRep {
        factor_id,
        fingerprint: probe_fp,
    };
    // +1 accounts for the JSON array comma separator.
    Ok(json_encoded_len(&probe)?.saturating_add(1))
}

fn curate_screen_base_frame_bytes(
    fp_config_hash: &str,
    threshold: f64,
    fp: &FingerprintConfig,
    limits: ScreenFrameLimits,
) -> Result<usize> {
    let probe = MasterToWorker::Request {
        req_id: u64::MAX,
        manifest_id: Some("0".repeat(256)),
        estimated_core_secs: Some(-1.797_693_134_862_315_7e308),
        payload: ComputeRequest::CurateScreen(CurateScreenBatch {
            bucket_key: None,
            include_intra_candidates: false,
            signed: false,
            scope: ScreenScope::Frame,
            fp_config_hash: fp_config_hash.to_owned(),
            threshold,
            fp: fp.clone(),
            base_revision: 0,
            new_revision: 0,
            representative_count: usize::MAX,
            added_reps: Vec::new(),
            removed_rep_ids: Vec::new(),
            candidates: Vec::new(),
            blobs: Vec::new(),
        }),
    };
    // +4 accounts for the u32 JSON length prefix written by `encode_frame`.
    Ok(json_encoded_len(&probe)?
        .saturating_add(4)
        .saturating_add(limits.envelope_headroom_bytes))
}

pub(crate) struct ScreenCandidate<'a> {
    pub(crate) factor_id: i64,
    pub(crate) fp: WireFingerprint,
    pub(crate) bytes: &'a [u8],
    pub(crate) expanded_len: usize,
    pub(crate) est_json_bytes: usize,
}

impl<'a> ScreenCandidate<'a> {
    pub(crate) fn new(factor_id: i64, fp: WireFingerprint, src_blobs: &'a [u8]) -> Result<Self> {
        let bytes = fp.data.bytes(src_blobs).map_err(proto_error)?;
        let expanded_len = fp.expanded_len().map_err(proto_error)?;
        let est_json_bytes = estimate_rep_json_bytes(factor_id, &fp, bytes.len())?;
        Ok(Self {
            factor_id,
            fp,
            bytes,
            expanded_len,
            est_json_bytes,
        })
    }
}

struct ScreenFramePacker {
    builder: BlobAttachmentBuilder,
    limits: ScreenFrameLimits,
    json_bytes: usize,
    expanded_bytes: usize,
    added_reps: Vec<WireCurationRep>,
    candidates: Vec<WireCurationRep>,
}

impl ScreenFramePacker {
    fn with_candidates(
        base_frame_bytes: usize,
        limits: ScreenFrameLimits,
        candidates: &[ScreenCandidate<'_>],
    ) -> Result<Self> {
        if base_frame_bytes > limits.max_frame_bytes {
            return Err(proto_error(ProtoError::TooLarge));
        }
        let mut packer = Self {
            builder: BlobAttachmentBuilder::with_max_bytes(limits.max_frame_bytes),
            limits,
            json_bytes: base_frame_bytes,
            expanded_bytes: 0,
            added_reps: Vec::new(),
            candidates: Vec::with_capacity(candidates.len()),
        };
        for cand in candidates {
            if !packer.try_push(cand.factor_id, &cand.fp, cand.bytes, true)? {
                return Err(proto_error(ProtoError::TooLarge));
            }
        }
        Ok(packer)
    }

    fn try_push(
        &mut self,
        factor_id: i64,
        fp: &WireFingerprint,
        bytes: &[u8],
        is_candidate: bool,
    ) -> Result<bool> {
        let extra_blob = if self.builder.contains(&fp.blob_sha256) {
            0
        } else {
            bytes.len()
        };
        let rep_expanded = fp.expanded_len().map_err(proto_error)?;
        let est_json = estimate_rep_json_bytes(factor_id, fp, bytes.len())?;
        let next_frame = self
            .json_bytes
            .checked_add(est_json)
            .and_then(|n| n.checked_add(self.builder.len()))
            .and_then(|n| n.checked_add(extra_blob))
            .ok_or_else(|| proto_error(ProtoError::TooLarge))?;
        let next_expanded = self
            .expanded_bytes
            .checked_add(rep_expanded)
            .ok_or_else(|| proto_error(ProtoError::TooLarge))?;
        if next_frame > self.limits.max_frame_bytes
            || next_expanded > self.limits.max_expanded_bytes
        {
            return Ok(false);
        }
        let data = self
            .builder
            .attach_bytes(&fp.blob_sha256, bytes)
            .map_err(proto_error)?;
        let mut attached_fp = fp.clone();
        attached_fp.data = data;
        let rep = WireCurationRep {
            factor_id,
            fingerprint: attached_fp,
        };
        let exact_json = json_encoded_len(&rep)?.saturating_add(1);
        self.json_bytes = self.json_bytes.saturating_add(exact_json);
        self.expanded_bytes = next_expanded;
        if is_candidate {
            self.candidates.push(rep);
        } else {
            self.added_reps.push(rep);
        }
        Ok(true)
    }

    fn into_parts(self) -> (Vec<WireCurationRep>, Vec<WireCurationRep>, Vec<u8>) {
        (self.added_reps, self.candidates, self.builder.into_bytes())
    }
}

fn slice_candidates_for_screen(
    candidates: &[ScreenCandidate<'_>],
    base_frame_bytes: usize,
    limits: ScreenFrameLimits,
) -> Result<Vec<std::ops::Range<usize>>> {
    if candidates.is_empty() {
        return Ok(Vec::new());
    }
    let frame_avail = limits
        .max_frame_bytes
        .checked_sub(base_frame_bytes)
        .ok_or_else(|| proto_error(ProtoError::TooLarge))?;
    let half_frame = (frame_avail / 2).max(1);
    let half_expanded = (limits.max_expanded_bytes / 2).max(1);
    let mut ranges = Vec::new();
    let mut start = 0usize;
    let mut used_frame = 0usize;
    let mut used_expanded = 0usize;
    let mut seen_shas: HashSet<&str> = HashSet::new();
    for (i, cand) in candidates.iter().enumerate() {
        if cand.est_json_bytes.saturating_add(cand.bytes.len()) > frame_avail
            || cand.expanded_len > limits.max_expanded_bytes
        {
            return Err(proto_error(ProtoError::TooLarge));
        }
        let mut extra_blob = if seen_shas.contains(cand.fp.blob_sha256.as_str()) {
            0
        } else {
            cand.bytes.len()
        };
        let next_frame = used_frame
            .saturating_add(extra_blob)
            .saturating_add(cand.est_json_bytes);
        let next_expanded = used_expanded.saturating_add(cand.expanded_len);
        if i > start && (next_frame > half_frame || next_expanded > half_expanded) {
            ranges.push(start..i);
            start = i;
            used_frame = 0;
            used_expanded = 0;
            seen_shas.clear();
            extra_blob = cand.bytes.len();
        }
        seen_shas.insert(cand.fp.blob_sha256.as_str());
        used_frame = used_frame
            .saturating_add(extra_blob)
            .saturating_add(cand.est_json_bytes);
        used_expanded = used_expanded.saturating_add(cand.expanded_len);
    }
    ranges.push(start..candidates.len());
    Ok(ranges)
}

fn load_historical_rep(
    rec: &qsuite_factor_types::FingerprintRecord,
    blobs_dir: &Path,
    max_bytes: usize,
) -> Result<Option<(i64, WireFingerprint, Vec<u8>)>> {
    let mut tmp = BlobAttachmentBuilder::with_max_bytes(max_bytes);
    match pack_wire_fingerprint(rec, blobs_dir, &mut tmp) {
        Ok(fp) => Ok(Some((rec.factor_id, fp, tmp.into_bytes()))),
        Err(ProtoError::TooLarge) => Err(proto_error(ProtoError::TooLarge)),
        Err(e) => {
            tracing::warn!(
                factor_id = rec.factor_id,
                error = %e,
                "skipping unreadable historical fingerprint during GP CurateScreen"
            );
            Ok(None)
        }
    }
}

pub(crate) struct ScreenBatchCtx<'a> {
    pub(crate) backend: &'a mut dyn KernelBackend,
    pub(crate) blobs_dir: &'a Path,
    pub(crate) fp_hash: &'a str,
    pub(crate) threshold: f64,
    pub(crate) fp_cfg: &'a FingerprintConfig,
    pub(crate) include_intra_candidates: bool,
    pub(crate) limits: ScreenFrameLimits,
    pub(crate) stop: &'a AtomicBool,
}

fn dispatch_screen_frame(
    ctx: &mut ScreenBatchCtx<'_>,
    include_intra_candidates: bool,
    cand_count: usize,
    added_reps: Vec<WireCurationRep>,
    candidates: Vec<WireCurationRep>,
    blobs: Vec<u8>,
) -> Result<Vec<Vec<CoarseMatchWire>>> {
    check_stop(Some(ctx.stop))?;
    let rep_count = added_reps.len();
    let screen_req = CurateScreenBatch {
        bucket_key: None,
        include_intra_candidates,
        signed: false,
        scope: ScreenScope::Frame,
        fp_config_hash: ctx.fp_hash.to_owned(),
        threshold: ctx.threshold,
        fp: ctx.fp_cfg.clone(),
        base_revision: 0,
        new_revision: 0,
        representative_count: rep_count,
        added_reps,
        removed_rep_ids: Vec::new(),
        candidates,
        blobs,
    };
    let ComputeResponse::CurationScreened(CurateScreenOutput::Screened { matches, .. }) = compute(
        ctx.backend,
        ComputeRequest::CurateScreen(screen_req),
        Some(ctx.stop),
    )?
    else {
        return Err(invalid("expected CurateScreen Screened response"));
    };
    if matches.len() != cand_count {
        return Err(invalid(format!(
            "CurateScreen response length mismatch: expected {cand_count}, got {}",
            matches.len()
        )));
    }
    Ok(matches)
}

type ScreenMatchesFn<'a> =
    dyn FnMut(&std::ops::Range<usize>, Vec<Vec<CoarseMatchWire>>) -> Result<()> + 'a;

struct RepChunkCursor<'a> {
    packer: ScreenFramePacker,
    base_frame_bytes: usize,
    cand_range: &'a std::ops::Range<usize>,
    cand_slice: &'a [ScreenCandidate<'a>],
    frame_include_intra: bool,
    sent_any: bool,
}

impl<'a> RepChunkCursor<'a> {
    fn new(
        base_frame_bytes: usize,
        limits: ScreenFrameLimits,
        cand_range: &'a std::ops::Range<usize>,
        cand_slice: &'a [ScreenCandidate<'a>],
        frame_include_intra: bool,
    ) -> Result<Self> {
        let packer = ScreenFramePacker::with_candidates(base_frame_bytes, limits, cand_slice)?;
        Ok(Self {
            packer,
            base_frame_bytes,
            cand_range,
            cand_slice,
            frame_include_intra,
            sent_any: false,
        })
    }

    fn push(
        &mut self,
        ctx: &mut ScreenBatchCtx<'_>,
        rep_id: i64,
        fp: &WireFingerprint,
        bytes: &[u8],
        on_matches: &mut ScreenMatchesFn<'_>,
    ) -> Result<()> {
        if self.packer.try_push(rep_id, fp, bytes, false)? {
            return Ok(());
        }
        if self.packer.added_reps.is_empty() {
            return Err(proto_error(ProtoError::TooLarge));
        }
        let full = std::mem::replace(
            &mut self.packer,
            ScreenFramePacker::with_candidates(self.base_frame_bytes, ctx.limits, self.cand_slice)?,
        );
        let (added_reps, batch_cands, blobs) = full.into_parts();
        let matches = dispatch_screen_frame(
            ctx,
            self.frame_include_intra && !self.sent_any,
            self.cand_slice.len(),
            added_reps,
            batch_cands,
            blobs,
        )?;
        self.sent_any = true;
        on_matches(self.cand_range, matches)?;
        if !self.packer.try_push(rep_id, fp, bytes, false)? {
            return Err(proto_error(ProtoError::TooLarge));
        }
        Ok(())
    }

    fn finish(
        self,
        ctx: &mut ScreenBatchCtx<'_>,
        on_matches: &mut ScreenMatchesFn<'_>,
    ) -> Result<()> {
        if self.packer.added_reps.is_empty()
            && !(self.frame_include_intra && !self.sent_any && self.cand_slice.len() > 1)
        {
            return Ok(());
        }
        let (added_reps, batch_cands, blobs) = self.packer.into_parts();
        let matches = dispatch_screen_frame(
            ctx,
            self.frame_include_intra && !self.sent_any,
            self.cand_slice.len(),
            added_reps,
            batch_cands,
            blobs,
        )?;
        on_matches(self.cand_range, matches)
    }
}

fn screen_candidates_chunked(
    ctx: &mut ScreenBatchCtx<'_>,
    candidates: &[ScreenCandidate<'_>],
    range_fp_rows: &[qsuite_factor_types::FingerprintRecord],
    mut skipped_reps: Option<&mut BTreeSet<i64>>,
    on_matches: &mut ScreenMatchesFn<'_>,
) -> Result<()> {
    let base_frame_bytes =
        curate_screen_base_frame_bytes(ctx.fp_hash, ctx.threshold, ctx.fp_cfg, ctx.limits)?;
    let cand_ranges = slice_candidates_for_screen(candidates, base_frame_bytes, ctx.limits)?;
    for cand_range in cand_ranges {
        check_stop(Some(ctx.stop))?;
        let cand_slice = &candidates[cand_range.clone()];
        let mut cursor = RepChunkCursor::new(
            base_frame_bytes,
            ctx.limits,
            &cand_range,
            cand_slice,
            ctx.include_intra_candidates,
        )?;
        for rec in range_fp_rows {
            check_stop(Some(ctx.stop))?;
            let Some((rep_id, rep_fp, rep_bytes)) =
                load_historical_rep(rec, ctx.blobs_dir, ctx.limits.max_frame_bytes)?
            else {
                if let Some(skipped) = skipped_reps.as_deref_mut() {
                    skipped.insert(rec.factor_id);
                }
                continue;
            };
            cursor.push(ctx, rep_id, &rep_fp, &rep_bytes, on_matches)?;
        }
        cursor.finish(ctx, on_matches)?;
        if ctx.include_intra_candidates && cand_range.start > 0 {
            let mut intra_cursor =
                RepChunkCursor::new(base_frame_bytes, ctx.limits, &cand_range, cand_slice, false)?;
            for prev in &candidates[..cand_range.start] {
                check_stop(Some(ctx.stop))?;
                intra_cursor.push(ctx, prev.factor_id, &prev.fp, prev.bytes, on_matches)?;
            }
            intra_cursor.finish(ctx, on_matches)?;
        }
    }
    Ok(())
}

#[derive(Debug, Default)]
pub(crate) struct Gate2ScreenSuspects {
    screened: BTreeSet<usize>,
    pub(crate) hist_by_pos: BTreeMap<usize, Vec<i64>>,
    pub(crate) hist_ids: BTreeSet<i64>,
    pub(crate) intra_pairs: Vec<(usize, usize)>,
    pub(crate) positions: BTreeSet<usize>,
}

#[cfg(test)]
pub(crate) fn screen_gate2_suspects(
    ctx: &mut ScreenBatchCtx<'_>,
    candidates: &[ScreenCandidate<'_>],
    cand_pos_map: &[usize],
    range_fp_rows: &[qsuite_factor_types::FingerprintRecord],
) -> Result<Gate2ScreenSuspects> {
    screen_gate2_suspects_with_pool(ctx, candidates, cand_pos_map, range_fp_rows, &[])
}

pub(crate) fn screen_gate2_suspects_with_pool(
    ctx: &mut ScreenBatchCtx<'_>,
    candidates: &[ScreenCandidate<'_>],
    cand_pos_map: &[usize],
    range_fp_rows: &[qsuite_factor_types::FingerprintRecord],
    all_historical_ids: &[i64],
) -> Result<Gate2ScreenSuspects> {
    let mut out = Gate2ScreenSuspects::default();
    if candidates.is_empty()
        || (range_fp_rows.is_empty() && all_historical_ids.is_empty() && candidates.len() <= 1)
    {
        return Ok(out);
    }

    let fp_row_ids: BTreeSet<i64> = range_fp_rows.iter().map(|r| r.factor_id).collect();
    let missing_fp_ids: Vec<i64> = all_historical_ids
        .iter()
        .copied()
        .filter(|id| !fp_row_ids.contains(id))
        .collect();

    // Group candidates by exact `(security_count, sample_days)` so every `CurateScreen` batch
    // satisfies `dedup.rs`'s strict dimension equality check. Historical factors with mismatched
    // dimensions (e.g., index constituent turnover across 110d vs 250d warmups) or missing/
    // unreadable fingerprints are routed directly into `ExactDedup` suspects instead of failing
    // or being skipped.
    let mut buckets: BTreeMap<(usize, usize), Vec<usize>> = BTreeMap::new();
    for (idx, cand) in candidates.iter().enumerate() {
        buckets
            .entry((cand.fp.security_count, cand.fp.sample_days))
            .or_default()
            .push(idx);
    }

    if ctx.include_intra_candidates && buckets.len() > 1 {
        let bucket_lists: Vec<&[usize]> = buckets.values().map(Vec::as_slice).collect();
        for (bi, a_idxs) in bucket_lists.iter().enumerate() {
            for b_idxs in &bucket_lists[bi + 1..] {
                for &ai in *a_idxs {
                    for &bi_idx in *b_idxs {
                        let pa = cand_pos_map[ai];
                        let pb = cand_pos_map[bi_idx];
                        if pa != pb {
                            let pair = (pa.min(pb), pa.max(pb));
                            out.intra_pairs.push(pair);
                            out.positions.insert(pair.0);
                            out.positions.insert(pair.1);
                        }
                    }
                }
            }
        }
    }

    for (dims, idxs) in buckets {
        let mut bucket_cands = Vec::with_capacity(idxs.len());
        let mut bucket_pos_map = Vec::with_capacity(idxs.len());
        let mut bucket_local_by_factor_id: BTreeMap<i64, usize> = BTreeMap::new();
        for (local_i, &orig_idx) in idxs.iter().enumerate() {
            let orig = &candidates[orig_idx];
            let local_factor_id = -(1 + local_i as i64);
            bucket_local_by_factor_id.insert(local_factor_id, cand_pos_map[orig_idx]);
            bucket_cands.push(ScreenCandidate {
                factor_id: local_factor_id,
                fp: orig.fp.clone(),
                bytes: orig.bytes,
                expanded_len: orig.expanded_len,
                est_json_bytes: orig.est_json_bytes,
            });
            bucket_pos_map.push(cand_pos_map[orig_idx]);
        }

        let mut matching_rows = Vec::new();
        let mut direct_exact_ids: Vec<i64> = missing_fp_ids.clone();
        for rec in range_fp_rows {
            if (rec.security_count, rec.sample_days) == dims {
                matching_rows.push(rec.clone());
            } else {
                direct_exact_ids.push(rec.factor_id);
            }
        }

        let mut skipped_reps = BTreeSet::new();
        let need_screen =
            !matching_rows.is_empty() || (ctx.include_intra_candidates && bucket_cands.len() > 1);
        if need_screen {
            let prev_intra = ctx.include_intra_candidates;
            ctx.include_intra_candidates = prev_intra && bucket_cands.len() > 1;
            let res = screen_candidates_chunked(
                ctx,
                &bucket_cands,
                &matching_rows,
                Some(&mut skipped_reps),
                &mut |cand_range, matches| {
                    for (local_idx, row_matches) in matches.into_iter().enumerate() {
                        let c_pos = bucket_pos_map[cand_range.start + local_idx];
                        out.screened.insert(c_pos);
                        for m in row_matches {
                            if m.id < 0 {
                                let Some(&o_pos) = bucket_local_by_factor_id.get(&m.id) else {
                                    return Err(invalid(format!(
                                        "invalid negative CurateScreen match id {}",
                                        m.id
                                    )));
                                };
                                if o_pos != c_pos {
                                    let pair = (o_pos.min(c_pos), o_pos.max(c_pos));
                                    out.intra_pairs.push(pair);
                                    out.positions.insert(pair.0);
                                    out.positions.insert(pair.1);
                                }
                            } else {
                                out.hist_ids.insert(m.id);
                                out.hist_by_pos.entry(c_pos).or_default().push(m.id);
                                out.positions.insert(c_pos);
                            }
                        }
                    }
                    Ok(())
                },
            );
            ctx.include_intra_candidates = prev_intra;
            res?;
        }

        direct_exact_ids.extend(skipped_reps);
        if !direct_exact_ids.is_empty() {
            direct_exact_ids.sort_unstable();
            direct_exact_ids.dedup();
            for &c_pos in &bucket_pos_map {
                let entry = out.hist_by_pos.entry(c_pos).or_default();
                entry.extend(direct_exact_ids.iter().copied());
                out.positions.insert(c_pos);
            }
            out.hist_ids.extend(direct_exact_ids);
        }
    }

    for ids in out.hist_by_pos.values_mut() {
        ids.sort_unstable();
        ids.dedup();
    }
    out.intra_pairs.sort_unstable();
    out.intra_pairs.dedup();
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
fn run_gp_batch(
    backend: &mut dyn KernelBackend,
    eval: &EvalConfig,
    fp: Option<FingerprintConfig>,
    warmup_days: usize,
    training: bool,
    config: &GpMineConfig,
    items: Vec<EvalGpBatchItem>,
    stop: &AtomicBool,
) -> Result<EvalGpBatchOutput> {
    check_stop(Some(stop))?;
    let fitness = &config.fitness;
    let req = EvalGpBatchRequest {
        eval: eval.clone(),
        fp,
        warmup_days,
        extra_fields: Vec::new(),
        subperiod_count: if training { 4 } else { 2 },
        min_coverage_ratio: fitness.min_coverage_ratio,
        max_tie_ratio: fitness.max_tie_ratio,
        min_ic_periods: fitness.min_ic_periods,
        min_rank_autocorr: fitness.min_rank_autocorr,
        // The holdout is only an IC stability test. Never use its style to select parents.
        style_gate: if training {
            config.style_gate
        } else {
            StyleGateConfig::default()
        },
        auto_flip_sign: config.quality_gate.auto_flip_sign,
        items,
    };
    let ComputeResponse::GpBatchEvaluated(out) =
        compute(backend, ComputeRequest::EvalGpBatch(req), Some(stop))?
    else {
        return Err(invalid("expected GpBatchEvaluated"));
    };
    Ok(out)
}

#[derive(Debug, Default)]
pub(crate) struct GpFinalists {
    pub(crate) checked: BTreeMap<usize, qsuite_factor::CheckedFactor>,
    proposals: BTreeMap<usize, String>,
}

impl GpFinalists {
    pub(crate) fn diagnostic(&self, pos: usize, mut detail: serde_json::Value) -> String {
        if let Some(raw) = self.proposals.get(&pos) {
            detail["raw_expr_toml"] = raw.as_str().into();
        }
        detail.to_string()
    }
}

fn eval_candidates_batch(
    backend: &mut dyn KernelBackend,
    stop: &AtomicBool,
    batch: EvalCandidatesBatch,
) -> Result<EvalCandidatesOutput> {
    match compute(backend, ComputeRequest::EvalCandidates(batch), Some(stop))? {
        ComputeResponse::CandidatesEvaluated(out) => Ok(out),
        _ => Err(invalid("expected CandidatesEvaluated")),
    }
}

pub(crate) fn eval_gp_finalists(
    store: &FactorService,
    backend: &mut dyn KernelBackend,
    stop: &AtomicBool,
    mut batch: EvalCandidatesBatch,
) -> Result<(EvalCandidatesOutput, GpFinalists)> {
    let mut out = eval_candidates_batch(backend, stop, batch.clone())?;
    let mut finalists = GpFinalists::default();
    for item in &out.items {
        let mut factor = qsuite_factor::compile_expr(MarketDomain::CnA, &item.expr_toml)
            .map_err(FactorServiceError::Factor)?;
        if let Ok(Some(eval)) = &item.evaluation {
            if eval.report.expr_hash != factor.expr_hash {
                return Err(invalid("GP candidate report hash mismatch"));
            }
            if let Some(old) = store.stored_equivalent_expr(&factor)? {
                factor = old;
                finalists.proposals.insert(
                    item.key_id,
                    item.unflipped_toml
                        .as_ref()
                        .unwrap_or(&item.expr_toml)
                        .clone(),
                );
            }
        }
        finalists.checked.insert(item.key_id, factor);
    }
    if !finalists.proposals.is_empty() {
        // Keep one panel scope and attachment buffer for all Gate 2 candidates.
        batch.quality_gate.auto_flip_sign = false;
        for item in &mut batch.items {
            let factor = finalists
                .checked
                .get(&item.key_id)
                .ok_or_else(|| invalid("missing GP candidate"))?;
            batch.warmup_days = batch.warmup_days.max(factor.warmup_days);
            item.expr_toml.clone_from(&factor.expr_toml);
        }
        drop(out);
        out = eval_candidates_batch(backend, stop, batch)?;
        for item in &out.items {
            let factor = finalists
                .checked
                .get(&item.key_id)
                .ok_or_else(|| invalid("unknown GP candidate"))?;
            if item.expr_toml != factor.expr_toml
                || matches!(&item.evaluation, Ok(Some(eval)) if eval.report.expr_hash != factor.expr_hash)
            {
                return Err(invalid("GP candidate expression or report hash mismatch"));
            }
        }
    }
    Ok((out, finalists))
}

fn attach_rejection_report_metrics(
    detail: &mut serde_json::Value,
    report: &qsuite_eval::FactorEvalReport,
) {
    let Some(obj) = detail.as_object_mut() else {
        return;
    };
    let research = report.research.as_ref();
    obj.insert(
        "corr_vol".into(),
        serde_json::json!(research.and_then(|r| r.corr_vol)),
    );
    obj.insert(
        "corr_size".into(),
        serde_json::json!(research.and_then(|r| r.corr_size)),
    );
    obj.insert(
        "corr_liq".into(),
        serde_json::json!(research.and_then(|r| r.corr_liq)),
    );
    obj.insert("ir".into(), serde_json::json!(report.portfolio.ir));
    obj.insert(
        "margin_bps".into(),
        serde_json::json!(report.portfolio.margin_bps),
    );
    obj.insert(
        "two_sided_turnover".into(),
        serde_json::json!(report.portfolio.two_sided_turnover),
    );
    obj.insert(
        "top5_ann_excess_5d".into(),
        serde_json::json!(research.and_then(|r| r.top5_ann_excess_5d)),
    );
}

/// Evaluate the oriented report returned by the worker. A task-only rejection
/// must not prevent other jobs from trying this expression in the same arena.
struct GpStyleCheck {
    failures: Vec<StyleFailure>,
    task_only: bool,
}

impl GpStyleCheck {
    fn apply(
        eval: &mut CandidateEvaluation,
        config: &GpMineConfig,
        range: &MiningArenaRecord,
    ) -> Self {
        let failures = config.style_gate.evaluate(&eval.report);
        let task_only = qsuite_worker_proto::gate::is_task_only_rejection(
            &failures,
            &eval.verdict,
            &eval.report,
            eval.universe_avg,
            range.admission_gate().as_ref(),
        );
        if !failures.is_empty() {
            eval.verdict.passed = false;
        }
        Self {
            failures,
            task_only,
        }
    }

    fn detail(&self, eval: &CandidateEvaluation) -> serde_json::Value {
        let mut detail = serde_json::json!(eval.verdict);
        if !self.failures.is_empty() {
            detail["style_failures"] = serde_json::json!(self.failures);
        }
        attach_rejection_report_metrics(&mut detail, &eval.report);
        detail
    }
}

fn gp_gate1_rejection<'a>(
    arena_id: i64,
    run_id: i64,
    checked: &'a qsuite_factor::CheckedFactor,
    summary_json: &'a str,
    task_only: bool,
) -> Option<SaveArenaRejectionCmd<'a>> {
    (!task_only).then_some(SaveArenaRejectionCmd {
        arena_id,
        job_id: Some(run_id),
        checked,
        origin: ArenaRejectionOrigin::Gp,
        source_model: Some("stgp"),
        hypothesis: None,
        reason: ArenaRejectReason::QualityFailed,
        summary_json,
    })
}

#[derive(Default)]
struct GpExactDedupResult {
    historical_conflicts: BTreeMap<usize, Vec<(i64, f64)>>,
    intra_conflicts: BTreeMap<usize, Vec<(usize, f64)>>,
    failed_candidates: BTreeMap<usize, String>,
    compared: BTreeSet<usize>,
}

fn record_intra_corrs(
    intra_conflicts: &mut BTreeMap<usize, Vec<(usize, f64)>>,
    corrs: Vec<(usize, usize, f64)>,
) {
    for (a, b, corr) in corrs {
        let abs_c = corr.abs();
        // Record symmetrically because `gate1_passed` order is not guaranteed
        // to be ascending by `pos` (window_probe winners are appended after
        // initial Gate 1 survivors).
        intra_conflicts.entry(a).or_default().push((b, abs_c));
        intra_conflicts.entry(b).or_default().push((a, abs_c));
    }
}

fn is_isolatable_candidate_proto_error(err: &ProtoError) -> bool {
    match err {
        ProtoError::Factor(fe) => !matches!(fe, qsuite_factor::FactorError::DataError(_)),
        ProtoError::Parse(_) | ProtoError::Config(_) => true,
        ProtoError::Invalid(msg) => *msg == "candidate hash",
        ProtoError::Eval(eval_err) => match eval_err {
            qsuite_eval::EvalError::InvalidConfig(_) => true,
            qsuite_eval::EvalError::Factor(fe) => {
                !matches!(fe, qsuite_factor::FactorError::DataError(_))
            }
            qsuite_eval::EvalError::DataError(_) => false,
        },
        ProtoError::UpgradeRequired { .. }
        | ProtoError::Unauthorized
        | ProtoError::UnreadableFingerprint(_)
        | ProtoError::Io(_)
        | ProtoError::Json(_)
        | ProtoError::TooLarge
        | ProtoError::Storage(_)
        | ProtoError::MarketLockTimeout(_)
        | ProtoError::InsufficientMemory(_)
        | ProtoError::ResourceBusy(_)
        | ProtoError::ResourceLimitExceeded(_)
        | ProtoError::InsufficientTemporaryDisk(_)
        | ProtoError::CapabilityUnavailable(_)
        | ProtoError::AbiMismatch(_)
        | ProtoError::PluginCacheMiss(_)
        | ProtoError::ManifestMismatch(_)
        | ProtoError::DrainingRejected
        | ProtoError::Cancelled => false,
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "coordinates GP exact dedup dynamic warmup adaptation and per-item fault isolation"
)]
fn run_gp_exact_dedup(
    backend: &mut dyn KernelBackend,
    stop: &AtomicBool,
    run_id: i64,
    eval: &EvalConfig,
    fp: &FingerprintConfig,
    dedup_gate: &qsuite_factor_types::gate::DedupGateConfig,
    base_warmup: usize,
    panel_scope: &str,
    raw_candidates: Vec<DedupCandidateSpec>,
    raw_historical_factors: Vec<(i64, String)>,
    raw_intra_pairs: Vec<(usize, usize)>,
) -> Result<GpExactDedupResult> {
    let mut out = GpExactDedupResult::default();
    let mut exact_warmup = base_warmup;

    let mut valid_historical = Vec::with_capacity(raw_historical_factors.len());
    let mut valid_hist_ids = BTreeSet::new();
    for (fid, expr_toml) in raw_historical_factors {
        let checked = FactorSpec::parse_toml(&expr_toml)
            .and_then(|s| s.with_param_overrides(&eval.param_overrides))
            .and_then(|s| check_factor_for_market(&s, MarketDomain::CnA));
        match checked {
            Ok(c) => {
                exact_warmup = exact_warmup.max(c.warmup_days);
                valid_hist_ids.insert(fid);
                valid_historical.push((fid, expr_toml));
            }
            Err(err) => {
                tracing::warn!(
                    run_id,
                    factor_id = fid,
                    error = %err,
                    "skipping invalid historical factor during GP ExactDedup"
                );
            }
        }
    }

    let mut valid_candidates = Vec::with_capacity(raw_candidates.len());
    for mut c in raw_candidates {
        c.historical_suspect_ids
            .retain(|id| valid_hist_ids.contains(id));
        valid_candidates.push(c);
    }

    let valid_intra_pairs = raw_intra_pairs;
    let intra_endpoints: BTreeSet<usize> = valid_intra_pairs
        .iter()
        .flat_map(|&(a, b)| [a, b])
        .collect();
    valid_candidates.retain(|c| {
        !c.historical_suspect_ids.is_empty() || intra_endpoints.contains(&c.candidate_pos)
    });
    if valid_candidates.is_empty() {
        return Ok(out);
    }

    let exact_req = ExactDedupBatch {
        eval: eval.clone(),
        fp: fp.clone(),
        dedup_gate: dedup_gate.clone(),
        warmup_days: exact_warmup,
        panel_scope: panel_scope.to_owned(),
        candidates: valid_candidates.clone(),
        historical_factors: valid_historical.clone(),
        intra_round_pairs: valid_intra_pairs.clone(),
    };
    match backend.execute_request(ComputeRequest::ExactDedup(exact_req), stop) {
        Ok(ComputeResponse::DedupCompleted(exact_out)) => {
            out.compared
                .extend(valid_candidates.iter().map(|c| c.candidate_pos));
            out.historical_conflicts = exact_out.historical_conflicts_by_pos;
            record_intra_corrs(&mut out.intra_conflicts, exact_out.intra_round_corrs);
            return Ok(out);
        }
        Ok(_) => return Err(invalid("expected ExactDeduped")),
        Err(proto_err) => {
            if stop.load(Ordering::Acquire) || matches!(proto_err, ProtoError::Cancelled) {
                return Err(proto_error(ProtoError::Cancelled));
            }
            if !is_isolatable_candidate_proto_error(&proto_err) {
                return Err(proto_error(proto_err));
            }
            tracing::warn!(
                run_id,
                candidate_count = valid_candidates.len(),
                error = %proto_err,
                "GP ExactDedup batch failed with candidate error; isolating candidates individually"
            );
        }
    }

    let hist_map: BTreeMap<i64, String> = valid_historical.into_iter().collect();
    let mut surviving = Vec::new();
    let mut surviving_positions = BTreeSet::new();
    for c in valid_candidates {
        if stop.load(Ordering::Acquire) {
            return Err(proto_error(ProtoError::Cancelled));
        }
        let pos = c.candidate_pos;
        let single_hist: Vec<(i64, String)> = c
            .historical_suspect_ids
            .iter()
            .filter_map(|id| hist_map.get(id).map(|t| (*id, t.clone())))
            .collect();
        let single_req = ExactDedupBatch {
            eval: eval.clone(),
            fp: fp.clone(),
            dedup_gate: dedup_gate.clone(),
            warmup_days: exact_warmup,
            panel_scope: panel_scope.to_owned(),
            candidates: vec![c.clone()],
            historical_factors: single_hist,
            intra_round_pairs: Vec::new(),
        };
        match backend.execute_request(ComputeRequest::ExactDedup(single_req), stop) {
            Ok(ComputeResponse::DedupCompleted(single_out)) => {
                if let Some(hits) = single_out.historical_conflicts_by_pos.get(&pos) {
                    out.historical_conflicts.insert(pos, hits.clone());
                }
                out.compared.insert(pos);
                surviving_positions.insert(pos);
                surviving.push(DedupCandidateSpec {
                    historical_suspect_ids: Vec::new(),
                    ..c
                });
            }
            Ok(_) => return Err(invalid("expected ExactDeduped")),
            Err(proto_err) => {
                if stop.load(Ordering::Acquire) || matches!(proto_err, ProtoError::Cancelled) {
                    return Err(proto_error(ProtoError::Cancelled));
                }
                if !is_isolatable_candidate_proto_error(&proto_err) {
                    return Err(proto_error(proto_err));
                }
                tracing::warn!(
                    run_id,
                    candidate_pos = pos,
                    error = %proto_err,
                    "isolating GP candidate elite that failed ExactDedup"
                );
                out.failed_candidates.insert(pos, proto_err.to_string());
            }
        }
    }

    let surviving_intra: Vec<(usize, usize)> = valid_intra_pairs
        .into_iter()
        .filter(|(a, b)| surviving_positions.contains(a) && surviving_positions.contains(b))
        .collect();
    if !surviving_intra.is_empty() {
        let intra_endpoints: BTreeSet<usize> =
            surviving_intra.iter().flat_map(|&(a, b)| [a, b]).collect();
        surviving.retain(|c| intra_endpoints.contains(&c.candidate_pos));
        let intra_req = ExactDedupBatch {
            eval: eval.clone(),
            fp: fp.clone(),
            dedup_gate: dedup_gate.clone(),
            warmup_days: exact_warmup,
            panel_scope: panel_scope.to_owned(),
            candidates: surviving,
            historical_factors: Vec::new(),
            intra_round_pairs: surviving_intra,
        };
        if let ComputeResponse::DedupCompleted(intra_out) =
            compute(backend, ComputeRequest::ExactDedup(intra_req), Some(stop))?
        {
            record_intra_corrs(&mut out.intra_conflicts, intra_out.intra_round_corrs);
        } else {
            return Err(invalid("expected ExactDeduped"));
        }
    }

    Ok(out)
}

#[allow(clippy::too_many_arguments)]
pub fn execute_gp_run(
    store: &FactorService,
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
        return Err(FactorServiceError::Conflict(format!(
            "mining range {:?} is archived and read-only",
            range.name
        )));
    }
    if range.market != MarketDomain::CnA.as_str() {
        return Err(invalid(
            "GP mining currently supports cn_a mining ranges only",
        ));
    }
    let mut config: GpMineConfig = serde_json::from_str(&run.config_json)
        .map_err(|e| invalid(format!("invalid gp config_json: {e}")))?;
    config.validate().map_err(invalid)?;
    range.enforce_gp_floors(&mut config);
    config.validate().map_err(invalid)?;
    config
        .style_gate
        .validate_for_market(MarketDomain::CnA, &range.universe)
        .map_err(invalid)?;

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
            GpSeedSource::ArenaAccepted => None,
        };
        let seeds: Vec<SeedInput> = store
            .list_accepted_expr_seeds_in_arena_for_horizon(
                range.id,
                explicit,
                Some(range.ic_horizon),
            )?
            .into_iter()
            .map(|(factor_id, expr_toml)| SeedInput {
                factor_id,
                expr_toml,
            })
            .collect();
        let mut preloaded = std::collections::HashSet::new();
        let mut f_cur = None;
        loop {
            let page = store.list_arena_factor_hashes_for_horizon(
                range.id,
                f_cur,
                1000,
                Some(range.ic_horizon),
            )?;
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
            let page = store.list_arena_rejection_hashes_for_horizon(
                range.id,
                r_cur,
                1000,
                Some(range.ic_horizon),
            )?;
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

    let history = TrainingHistory {
        store,
        eval: &train_eval,
        fp: &fp_cfg,
        stop,
        arena_id: range.id,
    };
    let mut inventory: Option<correlation::TrainingInventory<'_>> = None;
    let mut correlation = store.gp_correlation_stats(run_id)?.unwrap_or_default();
    correlation.final_review = Default::default();
    let accepted_ids = if engine.is_finished() {
        Vec::new()
    } else {
        let stats = &mut correlation.evolution;
        *stats = qsuite_factor_types::gp::GpEvolutionCorrelationStats {
            compared: stats.compared,
            penalized: stats.penalized,
            ..Default::default()
        };
        let ids = history.accepted_ids(stats);
        if ids.is_err() {
            save_stats(store, run_id, &correlation)?;
        }
        ids?
    };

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
                true,
                &config,
                items,
                stop,
            )?
        };

        if !accepted_ids.is_empty() {
            if let Some(prepared) = &inventory {
                if prepared.screen.hash != output.meta.fp_config_hash
                    || prepared.screen.dims != output.meta.expected_dims
                {
                    return Err(invalid(format!(
                        "GP training fingerprint context changed (affected={})",
                        accepted_ids.len()
                    )));
                }
            } else {
                let prepared = history.prepare(
                    backend,
                    &output.meta,
                    &accepted_ids,
                    &mut correlation.evolution,
                );
                if !matches!(prepared, Err(FactorServiceError::Interrupted(_))) {
                    save_stats(store, run_id, &correlation)?;
                }
                inventory = Some(prepared?);
            }
        }
        let mut scores_by_key = BTreeMap::new();
        let mut candidates = Vec::new();
        let mut missing = 0usize;
        for item in output.items {
            if item.key_id >= pop.len() {
                return Err(invalid("invalid GP training candidate key"));
            }
            if let Ok(m) = item.metrics {
                if m.viable && inventory.is_some() {
                    match item.fingerprint {
                        Some(fp) if history.matches_context(&fp, &output.meta) => {
                            candidates.push(WireCurationRep {
                                factor_id: -1 - item.key_id as i64,
                                fingerprint: fp,
                            });
                        }
                        _ => missing += 1,
                    }
                }
                if scores_by_key.insert(item.key_id, m).is_some() {
                    return Err(invalid("invalid GP training candidate key"));
                }
            }
        }
        if missing > 0 {
            return Err(invalid(format!(
                "GP training candidate fingerprint missing or incompatible (affected={missing})"
            )));
        }
        let max_corr_by_key = if let Some(prepared) = &mut inventory {
            let result = history.compare(
                backend,
                prepared,
                &output.meta,
                (candidates, output.blobs),
                config.fitness.corr_threshold,
                &mut correlation.evolution,
            );
            if result.is_err() && !stop.load(Ordering::Acquire) {
                save_stats(store, run_id, &correlation)?;
            }
            result?
        } else {
            BTreeMap::new()
        };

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
            && best_train_icir.is_none_or(|cur| {
                if config.quality_gate.auto_flip_sign {
                    ir.abs() > cur.abs()
                } else {
                    ir > cur
                }
            })
        {
            best_train_icir = Some(ir);
        }
        correlation.evolution.compared += max_corr_by_key.len();
        correlation.evolution.penalized += step.penalized;
        let summary = step.summary;
        let total_evaluated = engine.total_evaluated();
        let total_dedup_skipped = engine.total_dedup_skipped();
        let hof_len = engine.hall_of_fame().len();
        store.write_tx(|tx| {
            FactorService::record_gp_generation_in(
                tx,
                run_id,
                &summary,
                total_evaluated,
                total_dedup_skipped,
                hof_len,
                best_train_icir,
            )?;
            FactorService::record_gp_correlation_stats_in(tx, run_id, &correlation)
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
        backend, &val_eval, None, val_warmup, false, &config, val_items, stop,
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
            rank_ic_mean: Some(ir),
            rank_ic_std: Some(1.0),
            rank_ic_ann_ir: Some(ir),
            pos_subperiod_ratio: 1.0,
            rank_autocorr_1d: entry.rank_autocorr_1d,
            viable: true,
        });
        let gate_res = match (train_m.as_ref(), val_m) {
            (Some(t), Some(v)) => check_evo_val_gate_with_sign(
                t,
                v,
                &config.split,
                config.quality_gate.auto_flip_sign,
            ),
            _ => Err("missing train or val metrics".into()),
        };
        match gate_res {
            Ok(()) => {
                let val_icir = val_m.and_then(|v| v.rank_ic_ann_ir).unwrap_or(0.0);
                survivors.push((idx, entry, val_icir));
            }
            Err(reason) => {
                let diag = serde_json::json!({ "reason": reason }).to_string();
                let spec = FactorSpec::parse_toml(&entry.individual.expr_toml)
                    .map_err(|e| invalid(e.to_string()))?;
                let checked = check_factor_for_market(&spec, MarketDomain::CnA)
                    .map_err(|e| invalid(e.to_string()))?;
                store.write_tx(|tx| {
                    FactorService::record_gp_elite_in(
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
                            val_icir: val_m.and_then(|v| v.rank_ic_ann_ir),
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
    let (cand_out, mut finalists) = eval_gp_finalists(store, backend, stop, eval_req)?;

    let existing_in_arena: BTreeSet<i64> = store
        .accepted_factor_ids_in_arena_for_horizon(range.id, Some(range.ic_horizon))?
        .into_iter()
        .collect();
    let mut res_by_key: BTreeMap<usize, EvalCandidateResult> = cand_out
        .items
        .into_iter()
        .map(|it| (it.key_id, it))
        .collect();

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum SurvivorBlobs {
        Main,
        Probe,
        ProbeStored,
    }

    struct Gate1Survivor<'a> {
        pos: usize,
        elite_index: usize,
        entry: &'a qsuite_gp::ScoredIndividual,
        val_icir: f64,
        checked: qsuite_factor::CheckedFactor,
        expr_toml: String,
        eval_res: qsuite_worker_proto::CandidateEvaluation,
        blob_source: SurvivorBlobs,
    }

    struct ProbeCandidate<'a> {
        pos: usize,
        elite_index: usize,
        entry: &'a qsuite_gp::ScoredIndividual,
        val_icir: f64,
        original_window: i64,
        original_ic: f64,
        original_expr_hash: String,
        original_expr_toml: String,
        original_diag: String,
        original_report: Box<qsuite_eval::FactorEvalReport>,
        task_only: bool,
        candidate_windows: Vec<i64>,
        variants: Vec<(i64, String, usize)>,
    }

    let mut gate1_passed: Vec<Gate1Survivor<'_>> = Vec::new();
    let mut probe_candidates: Vec<ProbeCandidate<'_>> = Vec::new();
    let mut probe_items: Vec<EvalCandidateItem> = Vec::new();
    let mut probe_warmup: usize = cand_out.meta.warmup_days;
    for (pos, (elite_index, entry, val_icir)) in survivors.into_iter().enumerate() {
        if stop.load(Ordering::Acquire) {
            return Ok(GpRunOutcome::Cancelled);
        }
        let Some(res) = res_by_key.remove(&pos) else {
            continue;
        };
        let checked = finalists
            .checked
            .remove(&pos)
            .ok_or_else(|| invalid("missing checked GP candidate"))?;
        let mut eval_res = match res.evaluation {
            Ok(Some(eval)) => eval,
            Ok(None) => {
                store.write_tx(|tx| {
                    FactorService::record_gp_elite_in(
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
                            diagnostic_json: &finalists.diagnostic(pos, serde_json::json!({})),
                            elapsed_ms: 0,
                        },
                    )
                })?;
                continue;
            }
            Err(e) => {
                let diag = finalists.diagnostic(pos, serde_json::json!({ "error": e.message }));
                store.write_tx(|tx| {
                    FactorService::record_gp_elite_in(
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

        let style = GpStyleCheck::apply(&mut eval_res, &config, &range);
        if !eval_res.verdict.passed || eval_res.fingerprint.is_none() {
            let diag = finalists.diagnostic(pos, style.detail(&eval_res));
            let orig_ic = res.raw_rank_ic_mean.or(eval_res.report.rank_ic.mean);
            let has_blocking = eval_res.verdict.failures.iter().any(|f| {
                matches!(
                    f,
                    qsuite_worker_proto::QualityFailure::LowCoverage
                        | qsuite_worker_proto::QualityFailure::InsufficientPeriods
                        | qsuite_worker_proto::QualityFailure::HighExecutionFriction
                )
            }) || (!config.quality_gate.auto_flip_sign
                && eval_res
                    .report
                    .rank_ic
                    .annualized_ir
                    .is_some_and(|ir| !ir.is_finite() || ir <= 0.0));
            if should_trigger_gp_window_probe(
                eval_res.verdict.passed,
                has_blocking,
                orig_ic,
                &config.quality_gate,
                &config.window_probe,
            ) && let Some(orig_w) = find_single_window_in_expr(&entry.individual.expr)
            {
                let mut cand_windows: Vec<i64> = config
                    .window_probe
                    .grid
                    .iter()
                    .copied()
                    .filter(|&w| w > 0 && w != orig_w)
                    .collect();
                cand_windows.sort_unstable();
                cand_windows.dedup();
                if !cand_windows.is_empty() {
                    let mut valid_windows = Vec::with_capacity(cand_windows.len());
                    let mut variants = Vec::with_capacity(cand_windows.len());
                    for &w in &cand_windows {
                        let rewritten = rewrite_window_in_expr(&entry.individual.expr, w);
                        let toml_str = rewritten.to_expr_toml();
                        let rewritten_checked = match FactorSpec::parse_toml(&toml_str)
                            .and_then(|s| check_factor_for_market(&s, MarketDomain::CnA))
                        {
                            Ok(checked) => checked,
                            Err(err) => {
                                tracing::debug!(
                                    elite_index,
                                    window = w,
                                    error = %err,
                                    "skipping invalid GP window_probe variant"
                                );
                                continue;
                            }
                        };
                        let key_id = probe_items.len();
                        probe_warmup = probe_warmup.max(rewritten_checked.warmup_days);
                        probe_items.push(EvalCandidateItem {
                            key_id,
                            candidate_index: key_id,
                            expr_toml: toml_str.clone(),
                            unflipped_toml: None,
                        });
                        valid_windows.push(w);
                        variants.push((w, toml_str, key_id));
                    }
                    if !variants.is_empty() {
                        probe_candidates.push(ProbeCandidate {
                            pos,
                            elite_index,
                            entry,
                            val_icir,
                            original_window: orig_w,
                            original_ic: orig_ic.unwrap_or(0.0),
                            original_expr_hash: checked.expr_hash.clone(),
                            original_expr_toml: res.expr_toml.clone(),
                            original_diag: diag,
                            original_report: Box::new(eval_res.report),
                            task_only: style.task_only,
                            candidate_windows: valid_windows,
                            variants,
                        });
                        continue;
                    }
                }
            }
            store.write_tx(|tx| {
                if let Some(cmd) =
                    gp_gate1_rejection(range.id, run_id, &checked, &diag, style.task_only)
                {
                    FactorService::save_rejected_candidate_in(tx, cmd)?;
                }
                FactorService::record_gp_elite_in(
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

        let existing_factor_id: Option<i64> = store
            .check_expr_presence(checked.market, &checked)
            .map(|o| o.map(|m| m.factor_id))?;
        if let Some(fid) = existing_factor_id
            && existing_in_arena.contains(&fid)
        {
            store.write_tx(|tx| {
                FactorService::record_gp_elite_in(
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
                        diagnostic_json: &finalists.diagnostic(pos, serde_json::json!({})),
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
            blob_source: SurvivorBlobs::Main,
        });
    }

    // Step 9: Optional batched window_probe for single-window elites near Gate 1 threshold.
    let mut probe_blobs: Vec<u8> = Vec::new();
    let mut probe_stored_blobs: Vec<u8> = Vec::new();
    if !probe_candidates.is_empty() && !probe_items.is_empty() {
        let probe_req = EvalCandidatesBatch {
            eval: full_eval.clone(),
            fp: fp_cfg.clone(),
            quality_gate: config.quality_gate.clone(),
            warmup_days: probe_warmup,
            probe: true,
            extra_fields: Vec::new(),
            items: probe_items,
        };
        let ComputeResponse::CandidatesEvaluated(probe_out) = compute(
            backend,
            ComputeRequest::EvalCandidates(probe_req),
            Some(stop),
        )?
        else {
            return Err(invalid("expected CandidatesEvaluated for window_probe"));
        };
        probe_blobs = probe_out.blobs;
        let mut probe_by_key: BTreeMap<usize, EvalCandidateResult> = probe_out
            .items
            .into_iter()
            .map(|it| (it.key_id, it))
            .collect();
        let market = range
            .market
            .parse::<MarketDomain>()
            .map_err(|e| invalid(e.to_string()))?;
        for pc in probe_candidates {
            if stop.load(Ordering::Acquire) {
                return Ok(GpRunOutcome::Cancelled);
            }
            let mut samples = vec![GpProbeSample {
                window: pc.original_window,
                raw_rank_ic_mean: pc.original_ic,
                passed: false,
                fitness: f64::NEG_INFINITY,
                two_sided_turnover: f64::INFINITY,
            }];
            let mut tested_windows = Vec::new();
            let mut rejected_styles = BTreeMap::new();
            let mut task_only = pc.task_only;
            let mut passed_evals: BTreeMap<
                i64,
                (String, qsuite_worker_proto::CandidateEvaluation),
            > = BTreeMap::new();
            for (w, _toml, key_id) in &pc.variants {
                let Some(p_res) = probe_by_key.remove(key_id) else {
                    continue;
                };
                match p_res.evaluation {
                    Ok(None) => {
                        tested_windows.push(*w);
                        samples.push(GpProbeSample {
                            window: *w,
                            raw_rank_ic_mean: p_res.raw_rank_ic_mean.unwrap_or(0.0),
                            passed: false,
                            fitness: f64::NEG_INFINITY,
                            two_sided_turnover: f64::INFINITY,
                        });
                    }
                    Ok(Some(mut ev)) => {
                        tested_windows.push(*w);
                        let style = GpStyleCheck::apply(&mut ev, &config, &range);
                        if !style.failures.is_empty() {
                            task_only |= style.task_only;
                            rejected_styles.insert(*w, style.failures);
                        }
                        let ic = p_res
                            .raw_rank_ic_mean
                            .or(ev.report.rank_ic.mean)
                            .unwrap_or(0.0);
                        samples.push(GpProbeSample {
                            window: *w,
                            raw_rank_ic_mean: ic,
                            passed: ev.verdict.passed,
                            fitness: ev.report.portfolio.fitness.unwrap_or(f64::NEG_INFINITY),
                            two_sided_turnover: ev
                                .report
                                .portfolio
                                .two_sided_turnover
                                .unwrap_or(f64::INFINITY),
                        });
                        if ev.verdict.passed && ev.fingerprint.is_some() {
                            passed_evals.insert(*w, (p_res.expr_toml, ev));
                        }
                    }
                    Err(_) => {}
                }
            }
            let selected = select_best_gp_probe_window(
                &samples,
                pc.original_window,
                &config.quality_gate,
                &config.window_probe,
            );
            if let Some(best_w) = selected
                && let Some((win_toml, win_ev)) = passed_evals.remove(&best_w)
            {
                let spec = FactorSpec::parse_toml(&win_toml).map_err(|e| invalid(e.to_string()))?;
                let checked =
                    check_factor_for_market(&spec, market).map_err(|e| invalid(e.to_string()))?;
                let existing_fid = store
                    .check_expr_presence(market, &checked)
                    .map(|o| o.map(|m| m.factor_id))?;
                if let Some(fid) = existing_fid
                    && existing_in_arena.contains(&fid)
                {
                    store.write_tx(|tx| {
                        FactorService::record_gp_elite_in(
                            tx,
                            run_id,
                            InsertGpEliteInput {
                                elite_index: pc.elite_index,
                                generation_found: pc.entry.individual.generation_found,
                                factor_id: Some(fid),
                                expr_hash: &checked.expr_hash,
                                expr_toml: &win_toml,
                                parent_factor_ids: &pc.entry.individual.ancestors,
                                ast_nodes: pc.entry.individual.ast_nodes,
                                ast_depth: pc.entry.individual.ast_depth,
                                train_icir: pc.entry.train_icir,
                                val_icir: Some(pc.val_icir),
                                rank_autocorr_1d: pc.entry.rank_autocorr_1d,
                                max_range_corr: Some(pc.entry.max_range_corr),
                                outcome: GpEliteOutcome::HashDup,
                                diagnostic_json: "{}",
                                elapsed_ms: 0,
                            },
                        )
                    })?;
                    continue;
                }
                gate1_passed.push(Gate1Survivor {
                    pos: pc.pos,
                    elite_index: pc.elite_index,
                    entry: pc.entry,
                    val_icir: pc.val_icir,
                    checked,
                    expr_toml: win_toml,
                    eval_res: win_ev,
                    blob_source: SurvivorBlobs::Probe,
                });
            } else {
                let audit = GpWindowProbeAudit {
                    original_window: pc.original_window,
                    selected_window: None,
                    candidate_windows: pc.candidate_windows,
                    tested_windows,
                };
                let mut diag_val = serde_json::json!({
                    "window_probe": audit,
                    "gate1": serde_json::from_str::<serde_json::Value>(&pc.original_diag)
                        .unwrap_or(serde_json::Value::Null),
                });
                attach_rejection_report_metrics(&mut diag_val, &pc.original_report);
                if !rejected_styles.is_empty() {
                    diag_val["window_probe"]["style_failures"] = serde_json::json!(rejected_styles);
                }
                let diag = diag_val.to_string();
                let compiled = qsuite_factor::compile_expr(market, &pc.original_expr_toml)
                    .map_err(FactorServiceError::Factor)?;
                store.write_tx(|tx| {
                    if let Some(cmd) =
                        gp_gate1_rejection(range.id, run_id, &compiled, &diag, task_only)
                    {
                        FactorService::save_rejected_candidate_in(tx, cmd)?;
                    }
                    FactorService::record_gp_elite_in(
                        tx,
                        run_id,
                        InsertGpEliteInput {
                            elite_index: pc.elite_index,
                            generation_found: pc.entry.individual.generation_found,
                            factor_id: None,
                            expr_hash: &pc.original_expr_hash,
                            expr_toml: &pc.original_expr_toml,
                            parent_factor_ids: &pc.entry.individual.ancestors,
                            ast_nodes: pc.entry.individual.ast_nodes,
                            ast_depth: pc.entry.individual.ast_depth,
                            train_icir: pc.entry.train_icir,
                            val_icir: Some(pc.val_icir),
                            rank_autocorr_1d: pc.entry.rank_autocorr_1d,
                            max_range_corr: Some(pc.entry.max_range_corr),
                            outcome: GpEliteOutcome::WindowProbeFailed,
                            diagnostic_json: &diag,
                            elapsed_ms: 0,
                        },
                    )
                })?;
            }
        }
        // Align any window_probe winner that matches a global factor by oriented_canonical_hash
        // (not exact expr_hash) so `archive_arena_eval` satisfies `factor.expr_hash == report.expr_hash`.
        let mut rebind_indices = Vec::new();
        let mut rebind_items = Vec::new();
        let mut rebind_warmup = probe_warmup;
        for (idx, survivor) in gate1_passed.iter_mut().enumerate() {
            if survivor.blob_source == SurvivorBlobs::Probe
                && let Some(stored) = store.stored_equivalent_expr(&survivor.checked)?
            {
                finalists
                    .proposals
                    .insert(survivor.pos, survivor.expr_toml.clone());
                rebind_warmup = rebind_warmup.max(stored.warmup_days);
                rebind_items.push(EvalCandidateItem {
                    key_id: rebind_indices.len(),
                    candidate_index: survivor.pos,
                    expr_toml: stored.expr_toml.clone(),
                    unflipped_toml: None,
                });
                survivor.expr_toml.clone_from(&stored.expr_toml);
                survivor.checked = stored;
                rebind_indices.push(idx);
            }
        }
        if !rebind_items.is_empty() {
            let mut fixed_gate = config.quality_gate.clone();
            fixed_gate.auto_flip_sign = false;
            let reeval_out = eval_candidates_batch(
                backend,
                stop,
                EvalCandidatesBatch {
                    eval: full_eval.clone(),
                    fp: fp_cfg.clone(),
                    quality_gate: fixed_gate,
                    warmup_days: rebind_warmup,
                    probe: false,
                    extra_fields: Vec::new(),
                    items: rebind_items,
                },
            )?;
            probe_stored_blobs = reeval_out.blobs;
            probe_warmup = rebind_warmup;
            let mut failed_rebind: BTreeSet<usize> = BTreeSet::new();
            for res in reeval_out.items {
                let idx = rebind_indices[res.key_id];
                let survivor = &mut gate1_passed[idx];
                match res.evaluation {
                    Ok(Some(mut eval))
                        if res.expr_toml == survivor.expr_toml
                            && eval.report.expr_hash == survivor.checked.expr_hash =>
                    {
                        let style = GpStyleCheck::apply(&mut eval, &config, &range);
                        if eval.verdict.passed && eval.fingerprint.is_some() {
                            survivor.eval_res = eval;
                            survivor.blob_source = SurvivorBlobs::ProbeStored;
                        } else {
                            let diag = finalists.diagnostic(survivor.pos, style.detail(&eval));
                            store.write_tx(|tx| {
                                if let Some(cmd) = gp_gate1_rejection(
                                    range.id,
                                    run_id,
                                    &survivor.checked,
                                    &diag,
                                    style.task_only,
                                ) {
                                    FactorService::save_rejected_candidate_in(tx, cmd)?;
                                }
                                FactorService::record_gp_elite_in(
                                    tx,
                                    run_id,
                                    InsertGpEliteInput {
                                        elite_index: survivor.elite_index,
                                        generation_found: survivor
                                            .entry
                                            .individual
                                            .generation_found,
                                        factor_id: None,
                                        expr_hash: &survivor.checked.expr_hash,
                                        expr_toml: &survivor.expr_toml,
                                        parent_factor_ids: &survivor.entry.individual.ancestors,
                                        ast_nodes: survivor.entry.individual.ast_nodes,
                                        ast_depth: survivor.entry.individual.ast_depth,
                                        train_icir: survivor.entry.train_icir,
                                        val_icir: Some(survivor.val_icir),
                                        rank_autocorr_1d: survivor.entry.rank_autocorr_1d,
                                        max_range_corr: Some(survivor.entry.max_range_corr),
                                        outcome: GpEliteOutcome::Gate1Failed,
                                        diagnostic_json: &diag,
                                        elapsed_ms: 0,
                                    },
                                )
                            })?;
                            failed_rebind.insert(idx);
                        }
                    }
                    _ => {
                        return Err(invalid("GP candidate expression or report hash mismatch"));
                    }
                }
            }
            if !failed_rebind.is_empty() {
                let mut i = 0usize;
                gate1_passed.retain(|_| {
                    let keep = !failed_rebind.contains(&i);
                    i += 1;
                    keep
                });
            }
        }
    }

    // Gate 2: refresh live accepted arena snapshot before coarse screening & exact rank correlation dedup.
    let mut review = correlation::FinalReview::default();
    let mut historical_conflicts: BTreeMap<usize, Vec<(i64, f64)>> = BTreeMap::new();
    let mut intra_conflicts: BTreeMap<usize, Vec<(usize, f64)>> = BTreeMap::new();
    let mut exact_failed_candidates: BTreeMap<usize, String> = BTreeMap::new();
    let full_fp_hash = cand_out.meta.fp_config_hash.clone();
    let gate2_threshold =
        (config.dedup_gate.max_abs_rank_corr - config.dedup_gate.coarse_margin).max(0.0);
    // Snapshot of accepted arena factor IDs already verified against EVERY `gate1_passed` survivor:
    // the initial Gate-2 pool snapshot plus factors accepted by this GP batch itself (already
    // checked pairwise via Gate-2 `intra_conflicts`). External concurrent admissions discovered
    // during one survivor's commit loop are tracked per-candidate so subsequent survivors still
    // run delta recheck against them.
    let mut base_checked_accepted_ids: BTreeSet<i64> = BTreeSet::new();
    if !gate1_passed.is_empty() {
        let live_accepted_ids =
            store.accepted_factor_ids_in_arena_for_horizon(range.id, Some(range.ic_horizon))?;
        base_checked_accepted_ids.extend(live_accepted_ids.iter().copied());
        let gate2_fp_rows = if live_accepted_ids.is_empty() {
            Vec::new()
        } else {
            store.list_fingerprints(&full_fp_hash, &live_accepted_ids)?
        };

        let store_blobs_dir = store.blobs_dir();
        let mut screen_candidates = Vec::new();
        let mut cand_pos_map: Vec<usize> = Vec::new();
        for item in &gate1_passed {
            if let Some(fp) = item.eval_res.fingerprint.clone() {
                let blob_src = match item.blob_source {
                    SurvivorBlobs::Main => &cand_out.blobs,
                    SurvivorBlobs::Probe => &probe_blobs,
                    SurvivorBlobs::ProbeStored => &probe_stored_blobs,
                };
                // Negative candidate IDs index 1:1 into `cand_pos_map`.
                let neg_id = -(1 + cand_pos_map.len() as i64);
                screen_candidates.push(ScreenCandidate::new(neg_id, fp, blob_src)?);
                cand_pos_map.push(item.pos);
            }
        }

        let mut ctx = ScreenBatchCtx {
            backend,
            blobs_dir: &store_blobs_dir,
            fp_hash: &full_fp_hash,
            threshold: gate2_threshold,
            fp_cfg: &fp_cfg,
            include_intra_candidates: screen_candidates.len() > 1,
            limits: ScreenFrameLimits::default(),
            stop,
        };
        let suspects = screen_gate2_suspects_with_pool(
            &mut ctx,
            &screen_candidates,
            &cand_pos_map,
            &gate2_fp_rows,
            &live_accepted_ids,
        )?;
        review.ids.extend(live_accepted_ids);
        review.screened.extend(suspects.screened);
        review.save(store, run_id, &mut correlation)?;
        let mut suspect_hist_by_pos = suspects.hist_by_pos;
        let suspect_hist_ids = suspects.hist_ids;
        let suspect_intra_pairs = suspects.intra_pairs;
        let suspect_positions = suspects.positions;

        if !suspect_positions.is_empty() {
            let suspect_id_vec: Vec<i64> = suspect_hist_ids.into_iter().collect();
            let historical_factors = if suspect_id_vec.is_empty() {
                Vec::new()
            } else {
                store.list_accepted_expr_seeds_in_arena_for_horizon(
                    range.id,
                    Some(&suspect_id_vec),
                    Some(range.ic_horizon),
                )?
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
                let base_warmup = gate1_passed
                    .iter()
                    .map(|s| s.checked.warmup_days)
                    .fold(probe_warmup, usize::max);
                let exact_res = match run_gp_exact_dedup(
                    backend,
                    stop,
                    run_id,
                    &full_eval,
                    &fp_cfg,
                    &dedup_gate,
                    base_warmup,
                    &cand_out.meta.panel_scope,
                    candidates,
                    historical_factors,
                    suspect_intra_pairs,
                ) {
                    Ok(res) => res,
                    Err(FactorServiceError::Interrupted(_)) => return Ok(GpRunOutcome::Cancelled),
                    Err(e) => return Err(e),
                };
                review.exact.extend(exact_res.compared);
                review.save(store, run_id, &mut correlation)?;
                historical_conflicts = exact_res.historical_conflicts;
                intra_conflicts = exact_res.intra_conflicts;
                exact_failed_candidates = exact_res.failed_candidates;
            }
        }
    }

    let mut accepted_count = 0usize;
    let mut accepted_positions: BTreeSet<usize> = BTreeSet::new();
    let max_corr_limit = config.dedup_gate.max_abs_rank_corr;
    let store_blobs_dir = store.blobs_dir();
    const MAX_GP_COMMIT_RETRIES: usize = 8;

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
            blob_source,
        } = item;

        if let Some(err_msg) = exact_failed_candidates.remove(&pos) {
            let diag = finalists.diagnostic(
                pos,
                serde_json::json!({
                    "stage": "exact_dedup",
                    "error": err_msg,
                }),
            );
            store.write_tx(|tx| {
                FactorService::record_gp_elite_in(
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
                        outcome: GpEliteOutcome::EvalFailed,
                        diagnostic_json: &diag,
                        elapsed_ms: 0,
                    },
                )
            })?;
            continue;
        }

        if accepted_count >= config.evolution.max_accepted {
            store.write_tx(|tx| {
                FactorService::record_gp_elite_in(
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
                        outcome: GpEliteOutcome::QuotaExceeded,
                        diagnostic_json: &finalists
                            .diagnostic(pos, serde_json::json!({"reason":"max_accepted_reached"})),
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
            let mut diag_val = serde_json::json!({
                "historical_conflict": worst_hist.map(|(fid, c)| serde_json::json!({"factor_id": fid, "abs_corr": c})),
                "intra_conflict": worst_intra.map(|(other_pos, c)| serde_json::json!({"candidate_pos": other_pos, "abs_corr": c})),
                "threshold": max_corr_limit,
            });
            attach_rejection_report_metrics(&mut diag_val, &eval_res.report);
            let diag = finalists.diagnostic(pos, diag_val);
            store.write_tx(|tx| {
                FactorService::save_rejected_candidate_in(
                    tx,
                    qsuite_factor_service::SaveArenaRejectionCmd {
                        arena_id: range.id,
                        job_id: Some(run_id),
                        checked: &checked,
                        origin: qsuite_factor_service::ArenaRejectionOrigin::Gp,
                        source_model: Some("stgp"),
                        hypothesis: None,
                        reason: qsuite_factor_service::ArenaRejectReason::TooCorrelated,
                        summary_json: &diag,
                    },
                )?;
                FactorService::record_gp_elite_in(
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
        let blob_src = match blob_source {
            SurvivorBlobs::Main => &cand_out.blobs,
            SurvivorBlobs::Probe => &probe_blobs,
            SurvivorBlobs::ProbeStored => &probe_stored_blobs,
        };
        if let Some(fp) = eval_res.fingerprint
            && let Ok(bytes) = fp.data.bytes(blob_src)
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
        let mut max_range_corr = worst_hist
            .map(|(_, c)| c)
            .or_else(|| {
                historical_conflicts
                    .get(&pos)
                    .and_then(|v| v.iter().map(|(_, c)| c.abs()).reduce(f64::max))
            })
            .unwrap_or(entry.max_range_corr);

        enum GpCommitAttempt {
            Accepted(i64),
            HashDup,
            NeedsDeltaRecheck(Vec<i64>),
        }

        let mut candidate_checked_ids: BTreeSet<i64> = base_checked_accepted_ids.clone();
        let mut committed = false;
        for _attempt in 0..MAX_GP_COMMIT_RETRIES {
            if stop.load(Ordering::Acquire) {
                return Ok(GpRunOutcome::Cancelled);
            }
            let step = store.write_tx(|tx| {
                let live_ids = FactorService::accepted_factor_ids_in_arena_for_horizon_in(
                    tx,
                    arena_id,
                    Some(range.ic_horizon),
                )?;
                if let Some(found) =
                    FactorService::check_expr_presence_in(tx, checked.market, &checked)?
                    && live_ids.contains(&found.factor_id)
                {
                    FactorService::record_gp_elite_in(
                        tx,
                        run_id,
                        InsertGpEliteInput {
                            elite_index,
                            generation_found: entry.individual.generation_found,
                            factor_id: Some(found.factor_id),
                            expr_hash: &checked.expr_hash,
                            expr_toml: &expr_toml,
                            parent_factor_ids: &ancestors,
                            ast_nodes: entry.individual.ast_nodes,
                            ast_depth: entry.individual.ast_depth,
                            train_icir: entry.train_icir,
                            val_icir: Some(val_icir),
                            rank_autocorr_1d: entry.rank_autocorr_1d,
                            max_range_corr: Some(max_range_corr),
                            outcome: GpEliteOutcome::HashDup,
                            diagnostic_json: &finalists.diagnostic(pos, serde_json::json!({})),
                            elapsed_ms: 0,
                        },
                    )?;
                    return Ok(GpCommitAttempt::HashDup);
                }
                let delta_ids: Vec<i64> = live_ids
                    .into_iter()
                    .filter(|id| !candidate_checked_ids.contains(id))
                    .collect();
                if !delta_ids.is_empty() {
                    return Ok(GpCommitAttempt::NeedsDeltaRecheck(delta_ids));
                }

                let neutralize_s = fp_sha.as_ref().map(|(_, fp)| fp.neutralize.to_string());
                let prepared_fp = match (fp_sha.as_ref(), neutralize_s.as_deref()) {
                    (Some((sha, fp)), Some(neut)) => {
                        Some(qsuite_factor_service::PreparedRawFingerprint {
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
                let saved = FactorService::save_mined_factor_in(
                    tx,
                    qsuite_factor_service::SaveMinedFactorCmd {
                        arena_id,
                        job_id: Some(run_id),
                        factor: CreateFactorCmd {
                            market: checked.market,
                            name: None,
                            description: Some(&desc),
                            definition: FactorDefinition::Expr {
                                checked: &checked,
                                parents: &ancestors,
                            },
                            origin: FactorCreateOrigin::Mined {
                                source: MinedFactorSource::Gp,
                                source_model: Some("stgp"),
                                arena_id,
                            },
                            on_duplicate: DuplicatePolicy::ReuseOriented,
                        },
                        eval: qsuite_factor_service::EvalReportPayload::CrossSectional(&report),
                        fingerprint: prepared_fp.as_ref(),
                        status: MiningArenaFactorStatus::Accepted,
                        status_note: None,
                    },
                )?;
                let factor_id = saved.factor.id;
                FactorService::record_gp_elite_in(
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
                        diagnostic_json: &finalists.diagnostic(pos, serde_json::json!({})),
                        elapsed_ms: 0,
                    },
                )?;
                Ok(GpCommitAttempt::Accepted(factor_id))
            })?;

            match step {
                GpCommitAttempt::Accepted(factor_id) => {
                    base_checked_accepted_ids.insert(factor_id);
                    accepted_count += 1;
                    accepted_positions.insert(pos);
                    committed = true;
                    break;
                }
                GpCommitAttempt::HashDup => {
                    committed = true;
                    break;
                }
                GpCommitAttempt::NeedsDeltaRecheck(delta_ids) => {
                    let delta_fp_rows = store.list_fingerprints(&full_fp_hash, &delta_ids)?;
                    let suspect_ids: Vec<i64> = if let Some((_, fp)) = fp_sha.as_ref() {
                        let cand = ScreenCandidate::new(-1, fp.clone(), blob_src)?;
                        let mut ctx = ScreenBatchCtx {
                            backend,
                            blobs_dir: &store_blobs_dir,
                            fp_hash: &full_fp_hash,
                            threshold: gate2_threshold,
                            fp_cfg: &fp_cfg,
                            include_intra_candidates: false,
                            limits: ScreenFrameLimits::default(),
                            stop,
                        };
                        let delta_suspects = screen_gate2_suspects_with_pool(
                            &mut ctx,
                            &[cand],
                            &[pos],
                            &delta_fp_rows,
                            &delta_ids,
                        )?;
                        review.screened.extend(delta_suspects.screened);
                        delta_suspects.hist_ids.into_iter().collect()
                    } else {
                        delta_ids.clone()
                    };

                    review.ids.extend(delta_ids.iter().copied());
                    review.save(store, run_id, &mut correlation)?;
                    let mut delta_worst: Option<(i64, f64)> = None;
                    let mut delta_failed_err: Option<String> = None;
                    if !suspect_ids.is_empty() {
                        let delta_hist = store.list_accepted_expr_seeds_in_arena_for_horizon(
                            arena_id,
                            Some(&suspect_ids),
                            Some(range.ic_horizon),
                        )?;
                        let mut dedup_gate = config.dedup_gate.clone();
                        dedup_gate.allow_replace = false;
                        let exact_res = match run_gp_exact_dedup(
                            backend,
                            stop,
                            run_id,
                            &full_eval,
                            &fp_cfg,
                            &dedup_gate,
                            probe_warmup.max(checked.warmup_days),
                            &cand_out.meta.panel_scope,
                            vec![DedupCandidateSpec {
                                candidate_pos: pos,
                                expr_toml: expr_toml.clone(),
                                expr_hash: checked.expr_hash.clone(),
                                historical_suspect_ids: suspect_ids,
                            }],
                            delta_hist,
                            Vec::new(),
                        ) {
                            Ok(res) => res,
                            Err(FactorServiceError::Interrupted(_)) => {
                                return Ok(GpRunOutcome::Cancelled);
                            }
                            Err(e) => return Err(e),
                        };
                        review.exact.extend(exact_res.compared);
                        review.save(store, run_id, &mut correlation)?;
                        if let Some(err_msg) = exact_res.failed_candidates.get(&pos) {
                            delta_failed_err = Some(err_msg.clone());
                        } else if let Some(hits) = exact_res.historical_conflicts.get(&pos) {
                            for &(fid, corr) in hits {
                                let abs_c = corr.abs();
                                max_range_corr = max_range_corr.max(abs_c);
                                if abs_c >= max_corr_limit
                                    && delta_worst.is_none_or(|(_, prev)| abs_c > prev)
                                {
                                    delta_worst = Some((fid, abs_c));
                                }
                            }
                        }
                    }

                    candidate_checked_ids.extend(delta_ids);
                    if let Some(err_msg) = delta_failed_err {
                        let diag = finalists.diagnostic(
                            pos,
                            serde_json::json!({
                                "stage": "exact_dedup",
                                "error": err_msg,
                            }),
                        );
                        store.write_tx(|tx| {
                            FactorService::record_gp_elite_in(
                                tx,
                                run_id,
                                InsertGpEliteInput {
                                    elite_index,
                                    generation_found: entry.individual.generation_found,
                                    factor_id: None,
                                    expr_hash: &checked.expr_hash,
                                    expr_toml: &expr_toml,
                                    parent_factor_ids: &ancestors,
                                    ast_nodes: entry.individual.ast_nodes,
                                    ast_depth: entry.individual.ast_depth,
                                    train_icir: entry.train_icir,
                                    val_icir: Some(val_icir),
                                    rank_autocorr_1d: entry.rank_autocorr_1d,
                                    max_range_corr: Some(max_range_corr),
                                    outcome: GpEliteOutcome::EvalFailed,
                                    diagnostic_json: &diag,
                                    elapsed_ms: 0,
                                },
                            )
                        })?;
                        committed = true;
                        break;
                    }
                    if let Some((fid, abs_c)) = delta_worst {
                        let mut diag_val = serde_json::json!({
                            "historical_conflict": {"factor_id": fid, "abs_corr": abs_c},
                            "intra_conflict": serde_json::Value::Null,
                            "threshold": max_corr_limit,
                        });
                        attach_rejection_report_metrics(&mut diag_val, &report);
                        let diag = finalists.diagnostic(pos, diag_val);
                        store.write_tx(|tx| {
                            FactorService::save_rejected_candidate_in(
                                tx,
                                qsuite_factor_service::SaveArenaRejectionCmd {
                                    arena_id,
                                    job_id: Some(run_id),
                                    checked: &checked,
                                    origin: qsuite_factor_service::ArenaRejectionOrigin::Gp,
                                    source_model: Some("stgp"),
                                    hypothesis: None,
                                    reason: qsuite_factor_service::ArenaRejectReason::TooCorrelated,
                                    summary_json: &diag,
                                },
                            )?;
                            FactorService::record_gp_elite_in(
                                tx,
                                run_id,
                                InsertGpEliteInput {
                                    elite_index,
                                    generation_found: entry.individual.generation_found,
                                    factor_id: None,
                                    expr_hash: &checked.expr_hash,
                                    expr_toml: &expr_toml,
                                    parent_factor_ids: &ancestors,
                                    ast_nodes: entry.individual.ast_nodes,
                                    ast_depth: entry.individual.ast_depth,
                                    train_icir: entry.train_icir,
                                    val_icir: Some(val_icir),
                                    rank_autocorr_1d: entry.rank_autocorr_1d,
                                    max_range_corr: Some(max_range_corr.max(abs_c)),
                                    outcome: GpEliteOutcome::Gate2Dup,
                                    diagnostic_json: &diag,
                                    elapsed_ms: 0,
                                },
                            )
                        })?;
                        committed = true;
                        break;
                    }
                }
            }
        }
        if !committed {
            return Err(FactorServiceError::Conflict(
                "GP concurrent arena admission retry limit exceeded".into(),
            ));
        }
    }

    Ok(GpRunOutcome::Completed)
}

#[cfg(test)]
mod market_lock_tests;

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
