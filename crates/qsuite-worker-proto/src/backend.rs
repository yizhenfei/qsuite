use crate::*;
use qsuite_eval::FingerprintConfig;
use qsuite_factor_types::gru::{DevicePreference, GruBackendCapability};
use sha2::{Digest, Sha256};
use std::{
    ops::Range,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::watch;

/// Dual-channel cancellation source combining a lock-free atomic flag for worker
/// loops and an async `watch` notification channel for cluster/coordinator waits.
#[derive(Clone)]
pub struct CancelSource {
    flag: Arc<AtomicBool>,
    tx: watch::Sender<bool>,
}

impl Default for CancelSource {
    fn default() -> Self {
        Self::new()
    }
}

impl CancelSource {
    pub fn new() -> Self {
        let (tx, _rx) = watch::channel(false);
        Self {
            flag: Arc::new(AtomicBool::new(false)),
            tx,
        }
    }
    pub fn cancel(&self) {
        self.flag.store(true, Ordering::Release);
        self.tx.send_replace(true);
    }
    pub fn is_cancelled(&self) -> bool {
        self.flag.load(Ordering::Acquire) || *self.tx.borrow()
    }
    pub fn flag(&self) -> &AtomicBool {
        &self.flag
    }
    pub fn flag_arc(&self) -> Arc<AtomicBool> {
        self.flag.clone()
    }
    pub fn subscribe(&self) -> watch::Receiver<bool> {
        self.tx.subscribe()
    }
}

pub fn request_stream_len(req: &ComputeRequest) -> Option<usize> {
    match req {
        ComputeRequest::EvalSeeds(b) => Some(b.items.len()),
        ComputeRequest::ScreenTop5(b) => Some(b.items.len()),
        ComputeRequest::ScreenCne5(b) => Some(b.items.len()),
        ComputeRequest::CurateInspect(b) => Some(b.items.len()),
        ComputeRequest::ComputeFingerprints(b) | ComputeRequest::RefreshFingerprints(b) => {
            Some(b.items.len())
        }
        ComputeRequest::EvalCandidates(b) if !b.probe => Some(b.items.len()),
        ComputeRequest::EvalGpBatch(b) => Some(b.items.len()),
        _ => None,
    }
}
pub fn slice_request_range(req: &ComputeRequest, range: Range<usize>) -> ComputeRequest {
    use ComputeRequest::*;
    match req {
        EvalSeeds(b) => EvalSeeds(EvalSeedBatch {
            omit_series: b.omit_series,
            eval: b.eval.clone(),
            warmup_days: b.warmup_days,
            fp: b.fp.clone(),
            items: b.items[range].to_vec(),
        }),
        ScreenTop5(b) => ScreenTop5(ScreenTop5Batch {
            eval: b.eval.clone(),
            warmup_days: b.warmup_days,
            horizon: b.horizon,
            items: b.items[range].to_vec(),
        }),
        ScreenCne5(b) => ScreenCne5(ScreenCne5Batch {
            eval: b.eval.clone(),
            warmup_days: b.warmup_days,
            ret_kind: b.ret_kind,
            items: b.items[range].to_vec(),
        }),
        CurateInspect(b) => CurateInspect(CurateInspectBatch {
            eval: b.eval.clone(),
            fp: b.fp.clone(),
            warmup_days: b.warmup_days,
            items: b.items[range].to_vec(),
        }),
        ComputeFingerprints(b) => ComputeFingerprints(ComputeFingerprintsBatch {
            eval: b.eval.clone(),
            fp: b.fp.clone(),
            warmup_days: b.warmup_days,
            items: b.items[range].to_vec(),
        }),
        RefreshFingerprints(b) => RefreshFingerprints(RefreshFingerprintsBatch {
            eval: b.eval.clone(),
            fp: b.fp.clone(),
            warmup_days: b.warmup_days,
            items: b.items[range].to_vec(),
        }),
        EvalCandidates(b) => EvalCandidates(EvalCandidatesBatch {
            eval: b.eval.clone(),
            fp: b.fp.clone(),
            quality_gate: b.quality_gate.clone(),
            warmup_days: b.warmup_days,
            probe: b.probe,
            extra_fields: b.extra_fields.clone(),
            items: b.items[range].to_vec(),
        }),
        EvalGpBatch(b) => EvalGpBatch(EvalGpBatchRequest {
            eval: b.eval.clone(),
            fp: b.fp.clone(),
            warmup_days: b.warmup_days,
            extra_fields: b.extra_fields.clone(),
            subperiod_count: b.subperiod_count,
            min_coverage_ratio: b.min_coverage_ratio,
            max_tie_ratio: b.max_tie_ratio,
            min_ic_periods: b.min_ic_periods,
            min_rank_autocorr: b.min_rank_autocorr,
            style_gate: b.style_gate,
            auto_flip_sign: b.auto_flip_sign,
            items: b.items[range].to_vec(),
        }),
        other => other.clone(),
    }
}

type SliceResults = Result<Vec<(Range<usize>, ComputeResponse)>, ProtoError>;
fn exec_slice(
    backend: &mut dyn KernelBackend,
    req: &ComputeRequest,
    range: Range<usize>,
    stop: &AtomicBool,
) -> SliceResults {
    if stop.load(Ordering::Acquire) {
        return Err(ProtoError::Cancelled);
    }
    match backend.execute_request(slice_request_range(req, range.clone()), stop) {
        Err(ProtoError::TooLarge) if range.len() > 1 => {
            let mid = range.start + range.len() / 2;
            let mut left = exec_slice(backend, req, range.start..mid, stop)?;
            left.extend(exec_slice(backend, req, mid..range.end, stop)?);
            Ok(left)
        }
        result => Ok(vec![(range, result?)]),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamDecision {
    Continue,
    Stop,
}

#[derive(Clone, Debug)]
pub struct OrderedItemSpec {
    pub kind: ComputeKind,
    pub work_units: usize,
    pub max_parallelism: usize,
    pub requires_lightgbm: bool,
    pub device_preference: Option<DevicePreference>,
    pub required_gru_backend: Option<GruBackendCapability>,
    pub required_target_abi: Option<WorkerTargetAbi>,
}

pub trait OrderedRequestSource {
    fn len(&self) -> usize;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    fn kind(&self) -> ComputeKind;
    fn item_spec(&self, index: usize) -> OrderedItemSpec;
    fn model_index(&self, _index: usize) -> Option<usize> {
        None
    }
    fn build_request(&mut self, index: usize) -> Result<ComputeRequest, ProtoError>;
    fn deliver_out_of_order(&self) -> bool {
        false
    }
}

pub type OrderedProgressCallback<'a> = dyn FnMut(usize, KernelProgress) + 'a;

#[allow(clippy::large_enum_variant)]
pub enum RequestStream<'a> {
    Request {
        req: ComputeRequest,
        max_chunk_items: Option<usize>,
    },
    Ordered {
        source: &'a mut dyn OrderedRequestSource,
        on_progress: Option<&'a mut OrderedProgressCallback<'a>>,
    },
}

pub type StreamChunkCallback<'a> = dyn FnMut(
        &mut dyn KernelBackend,
        Range<usize>,
        Result<ComputeResponse, ProtoError>,
    ) -> Result<StreamDecision, ProtoError>
    + 'a;

pub type ExactFeed<'a> = dyn FnMut(
        &mut dyn KernelBackend,
        Option<ExactDedupOutput>,
    ) -> Result<Option<ExactDedupBatch>, ProtoError>
    + 'a;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogicalScreenShard {
    pub shard_id: u32,
    pub total_shards: u32,
    pub probe_base_revision: Option<u64>,
    pub target_revision: u64,
    pub representative_count: usize,
    pub estimated_bytes: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScreenShardDelta {
    pub base_revision: u64,
    pub added_ids: Vec<i64>,
    pub removed_ids: Vec<i64>,
}

#[derive(Clone, Debug, Default)]
pub struct ScreenRepChunk {
    pub reps: Vec<WireCurationRep>,
    pub blobs: Vec<u8>,
}

pub trait ScreenShardProvider: Send + Sync {
    fn delta_for(&self, shard_id: u32, base_revision: u64) -> Option<ScreenShardDelta>;
    fn full_ids(&self, shard_id: u32, range: Range<usize>) -> Result<Vec<i64>, ProtoError>;
    fn load_reps(
        &self,
        ids: &[i64],
        max_expanded_bytes: usize,
        max_blob_bytes: usize,
        stop: &AtomicBool,
    ) -> Result<(usize, ScreenRepChunk), ProtoError>;
}

#[derive(Clone, Debug)]
pub struct LogicalScreenRequest {
    pub domain: String,
    pub snapshot_ref: Option<String>,
    pub fp_config_hash: String,
    pub expected_dims: Option<(usize, usize)>,
    pub threshold: f64,
    pub fp: FingerprintConfig,
    pub include_intra_candidates: bool,
    pub signed: bool,
    pub shards: Vec<LogicalScreenShard>,
    pub candidates: Vec<WireCurationRep>,
    pub candidate_blobs: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct LogicalScreenChunk {
    pub shard_id: u32,
    pub target_revision: u64,
    pub candidate_range: Range<usize>,
    pub comparisons: u64,
    pub matches: Vec<Vec<CoarseMatchWire>>,
}

pub type ScreenChunkCallback<'a> =
    dyn FnMut(LogicalScreenChunk) -> Result<StreamDecision, ProtoError> + 'a;

pub fn screen_bucket_key(
    domain: &str,
    fp_config_hash: &str,
    shard_id: u32,
    total_shards: u32,
) -> String {
    format!("{domain}:{fp_config_hash}#shard{shard_id}of{total_shards}")
}

pub const DEFAULT_SCREEN_SHARDS: usize = 16;

pub fn screen_shard_index(id: i64, total: usize) -> usize {
    id.rem_euclid(total.max(1) as i64) as usize
}

pub fn compute_screen_shard_revision<'a>(
    fp_config_hash: &str,
    shard_idx: usize,
    total_shards: usize,
    entries: impl IntoIterator<Item = (i64, Option<&'a str>)>,
) -> u64 {
    let mut digest = Sha256::new();
    digest.update(fp_config_hash.as_bytes());
    digest.update((shard_idx as u64).to_le_bytes());
    digest.update((total_shards as u64).to_le_bytes());
    for (id, blob_sha256) in entries {
        digest.update(id.to_le_bytes());
        if let Some(sha) = blob_sha256 {
            digest.update(sha.as_bytes());
        }
    }
    u64::from_le_bytes(digest.finalize()[..8].try_into().unwrap()).max(1)
}

pub fn execute_screen_stream_via<F>(
    mut exec: F,
    req: LogicalScreenRequest,
    provider: &dyn ScreenShardProvider,
    stop: &AtomicBool,
    on_chunk: &mut ScreenChunkCallback<'_>,
) -> Result<(), ProtoError>
where
    F: FnMut(ComputeRequest, &AtomicBool) -> Result<ComputeResponse, ProtoError>,
{
    let cand_ranges =
        slice_screen_candidates(&req.candidates, &req.candidate_blobs, SCREEN_BLOB_BUDGET)?;
    for (range_idx, cand_range) in cand_ranges.iter().cloned().enumerate() {
        let cand_slice = &req.candidates[cand_range.clone()];
        let cand_bytes = cand_slice.iter().try_fold(0usize, |acc, item| {
            let len = item
                .fingerprint
                .data
                .bytes(&req.candidate_blobs)?
                .len()
                .max(item.fingerprint.expanded_len()?);
            acc.checked_add(len).ok_or(ProtoError::TooLarge)
        })?;
        let rep_budget = SCREEN_BLOB_BUDGET.saturating_sub(cand_bytes);
        if rep_budget == 0 {
            return Err(ProtoError::TooLarge);
        }
        for (shard_pos, shard) in req.shards.iter().enumerate() {
            if stop.load(Ordering::Acquire) {
                return Err(ProtoError::Cancelled);
            }
            let key = screen_bucket_key(
                &req.domain,
                &req.fp_config_hash,
                shard.shard_id,
                shard.total_shards,
            );
            let mut intra_owner = req.include_intra_candidates && shard_pos == 0;
            // Attempt warm bucket probe or single-frame delta when a credible base revision exists.
            let mut sent_bucket = false;
            if let Some(base_rev) = shard.probe_base_revision.filter(|&r| r != 0)
                && let Some(delta) = if base_rev == shard.target_revision {
                    Some(ScreenShardDelta {
                        base_revision: base_rev,
                        added_ids: Vec::new(),
                        removed_ids: Vec::new(),
                    })
                } else {
                    provider.delta_for(shard.shard_id, base_rev)
                }
            {
                let delta_ok = if delta.added_ids.is_empty() {
                    Some(ScreenRepChunk::default())
                } else {
                    match provider.load_reps(&delta.added_ids, rep_budget, rep_budget, stop) {
                        Ok((consumed, chunk)) if consumed == delta.added_ids.len() => Some(chunk),
                        Ok(_) | Err(ProtoError::TooLarge) => None,
                        Err(e) => return Err(e),
                    }
                };
                if let Some(mut chunk) = delta_ok {
                    let candidates =
                        append_candidate_slice(cand_slice, &req.candidate_blobs, &mut chunk.blobs)?;
                    let batch = CurateScreenBatch {
                        bucket_key: Some(key.clone()),
                        include_intra_candidates: intra_owner,
                        signed: req.signed,
                        scope: ScreenScope::Bucket,
                        fp_config_hash: req.fp_config_hash.clone(),
                        threshold: req.threshold,
                        fp: req.fp.clone(),
                        base_revision: base_rev,
                        new_revision: shard.target_revision,
                        representative_count: shard.representative_count,
                        added_reps: chunk.reps,
                        removed_rep_ids: delta.removed_ids,
                        candidates,
                        blobs: chunk.blobs,
                    };
                    match exec(ComputeRequest::CurateScreen(batch), stop)? {
                        ComputeResponse::CurationScreened(CurateScreenOutput::Screened {
                            comparisons,
                            matches,
                        }) => {
                            if matches.len() != cand_slice.len() {
                                return Err(ProtoError::Invalid("curation screen response"));
                            }
                            if on_chunk(LogicalScreenChunk {
                                shard_id: shard.shard_id,
                                target_revision: shard.target_revision,
                                candidate_range: cand_range.clone(),
                                comparisons,
                                matches,
                            })? == StreamDecision::Stop
                            {
                                return Ok(());
                            }
                            sent_bucket = true;
                        }
                        ComputeResponse::CurationScreened(CurateScreenOutput::NeedsFullSync) => {}
                        _ => return Err(ProtoError::Invalid("curation screen response")),
                    }
                }
            }
            if sent_bucket {
                continue;
            }
            let ids = provider.full_ids(shard.shard_id, 0..shard.representative_count)?;
            let mut offset = 0usize;
            let mut base_rev = 0u64;
            if ids.is_empty() {
                let mut blobs = Vec::new();
                let candidates =
                    append_candidate_slice(cand_slice, &req.candidate_blobs, &mut blobs)?;
                let batch = CurateScreenBatch {
                    bucket_key: Some(key),
                    include_intra_candidates: intra_owner,
                    signed: req.signed,
                    scope: ScreenScope::Frame,
                    fp_config_hash: req.fp_config_hash.clone(),
                    threshold: req.threshold,
                    fp: req.fp.clone(),
                    base_revision: 0,
                    new_revision: shard.target_revision,
                    representative_count: 0,
                    added_reps: Vec::new(),
                    removed_rep_ids: Vec::new(),
                    candidates,
                    blobs,
                };
                match exec(ComputeRequest::CurateScreen(batch), stop)? {
                    ComputeResponse::CurationScreened(CurateScreenOutput::Screened {
                        comparisons,
                        matches,
                    }) if matches.len() == cand_slice.len() => {
                        if on_chunk(LogicalScreenChunk {
                            shard_id: shard.shard_id,
                            target_revision: shard.target_revision,
                            candidate_range: cand_range.clone(),
                            comparisons,
                            matches,
                        })? == StreamDecision::Stop
                        {
                            return Ok(());
                        }
                    }
                    _ => return Err(ProtoError::Invalid("curation screen response")),
                }
                continue;
            }
            while offset < ids.len() {
                if stop.load(Ordering::Acquire) {
                    return Err(ProtoError::Cancelled);
                }
                let (consumed, mut chunk) =
                    provider.load_reps(&ids[offset..], rep_budget, rep_budget, stop)?;
                if consumed == 0 {
                    return Err(ProtoError::TooLarge);
                }
                let last = offset + consumed >= ids.len();
                let new_rev = if shard.target_revision == 0 {
                    0
                } else if last {
                    shard.target_revision
                } else {
                    partial_screen_revision(base_rev, shard.target_revision, &chunk.reps)
                };
                let candidates =
                    append_candidate_slice(cand_slice, &req.candidate_blobs, &mut chunk.blobs)?;
                let batch = CurateScreenBatch {
                    bucket_key: Some(key.clone()),
                    include_intra_candidates: intra_owner,
                    signed: req.signed,
                    scope: ScreenScope::Frame,
                    fp_config_hash: req.fp_config_hash.clone(),
                    threshold: req.threshold,
                    fp: req.fp.clone(),
                    base_revision: if shard.target_revision == 0 {
                        0
                    } else {
                        base_rev
                    },
                    new_revision: new_rev,
                    representative_count: consumed,
                    added_reps: chunk.reps,
                    removed_rep_ids: Vec::new(),
                    candidates,
                    blobs: chunk.blobs,
                };
                intra_owner = false;
                match exec(ComputeRequest::CurateScreen(batch), stop)? {
                    ComputeResponse::CurationScreened(CurateScreenOutput::Screened {
                        comparisons,
                        matches,
                    }) if matches.len() == cand_slice.len() => {
                        base_rev = new_rev;
                        offset += consumed;
                        if on_chunk(LogicalScreenChunk {
                            shard_id: shard.shard_id,
                            target_revision: shard.target_revision,
                            candidate_range: cand_range.clone(),
                            comparisons,
                            matches,
                        })? == StreamDecision::Stop
                        {
                            return Ok(());
                        }
                    }
                    _ => return Err(ProtoError::Invalid("curation screen response")),
                }
            }
        }
        if req.include_intra_candidates && range_idx > 0 {
            let prev_end = cand_range.start;
            let mut prev_offset = 0usize;
            while prev_offset < prev_end {
                if stop.load(Ordering::Acquire) {
                    return Err(ProtoError::Cancelled);
                }
                let mut used = 0usize;
                let mut chunk_end = prev_offset;
                while chunk_end < prev_end {
                    let item = &req.candidates[chunk_end];
                    let len = item
                        .fingerprint
                        .data
                        .bytes(&req.candidate_blobs)?
                        .len()
                        .max(item.fingerprint.expanded_len()?);
                    if chunk_end > prev_offset && used.saturating_add(len) > rep_budget {
                        break;
                    }
                    if len > rep_budget {
                        return Err(ProtoError::TooLarge);
                    }
                    used = used.saturating_add(len);
                    chunk_end += 1;
                }
                let mut blobs = Vec::new();
                let added_reps = append_candidate_slice(
                    &req.candidates[prev_offset..chunk_end],
                    &req.candidate_blobs,
                    &mut blobs,
                )?;
                let candidates =
                    append_candidate_slice(cand_slice, &req.candidate_blobs, &mut blobs)?;
                let rep_count = chunk_end - prev_offset;
                let batch = CurateScreenBatch {
                    bucket_key: None,
                    include_intra_candidates: false,
                    signed: req.signed,
                    scope: ScreenScope::Frame,
                    fp_config_hash: req.fp_config_hash.clone(),
                    threshold: req.threshold,
                    fp: req.fp.clone(),
                    base_revision: 0,
                    new_revision: 0,
                    representative_count: rep_count,
                    added_reps,
                    removed_rep_ids: Vec::new(),
                    candidates,
                    blobs,
                };
                match exec(ComputeRequest::CurateScreen(batch), stop)? {
                    ComputeResponse::CurationScreened(CurateScreenOutput::Screened {
                        comparisons,
                        matches,
                    }) if matches.len() == cand_slice.len() => {
                        if on_chunk(LogicalScreenChunk {
                            shard_id: 0,
                            target_revision: 0,
                            candidate_range: cand_range.clone(),
                            comparisons,
                            matches,
                        })? == StreamDecision::Stop
                        {
                            return Ok(());
                        }
                    }
                    _ => return Err(ProtoError::Invalid("curation screen response")),
                }
                prev_offset = chunk_end;
            }
        }
    }
    Ok(())
}

pub fn partial_screen_revision(base: u64, target: u64, reps: &[WireCurationRep]) -> u64 {
    let mut digest = Sha256::new();
    digest.update(b"curation-partial");
    digest.update(base.to_le_bytes());
    digest.update(target.to_le_bytes());
    for rep in reps {
        digest.update(rep.factor_id.to_le_bytes());
    }
    u64::from_le_bytes(digest.finalize()[..8].try_into().unwrap()).max(1)
}

pub fn append_candidate_slice(
    candidates: &[WireCurationRep],
    candidate_blobs: &[u8],
    dst_blobs: &mut Vec<u8>,
) -> Result<Vec<WireCurationRep>, ProtoError> {
    let mut out = Vec::with_capacity(candidates.len());
    for mut item in candidates.iter().cloned() {
        let bytes = item.fingerprint.data.bytes(candidate_blobs)?;
        let offset = u32::try_from(dst_blobs.len()).map_err(|_| ProtoError::TooLarge)?;
        if dst_blobs.len().saturating_add(bytes.len()) > u32::MAX as usize {
            return Err(ProtoError::TooLarge);
        }
        item.fingerprint.data.offset = offset;
        dst_blobs.extend_from_slice(bytes);
        out.push(item);
    }
    Ok(out)
}

pub fn slice_screen_candidates(
    candidates: &[WireCurationRep],
    candidate_blobs: &[u8],
    max_bytes: usize,
) -> Result<Vec<Range<usize>>, ProtoError> {
    if candidates.is_empty() {
        return Ok(std::iter::once(0..0).collect());
    }
    let half = (max_bytes / 2).max(1);
    let mut ranges = Vec::new();
    let mut start = 0usize;
    let mut used = 0usize;
    for (i, item) in candidates.iter().enumerate() {
        let len = item
            .fingerprint
            .data
            .bytes(candidate_blobs)?
            .len()
            .max(item.fingerprint.expanded_len()?);
        if len > max_bytes {
            return Err(ProtoError::TooLarge);
        }
        if i > start && used.saturating_add(len) > half {
            ranges.push(start..i);
            start = i;
            used = 0;
        }
        used = used.saturating_add(len);
    }
    ranges.push(start..candidates.len());
    Ok(ranges)
}

pub trait AsKernelBackend {
    fn as_kernel_backend(&mut self) -> &mut dyn KernelBackend;
}
impl<T: KernelBackend> AsKernelBackend for T {
    fn as_kernel_backend(&mut self) -> &mut dyn KernelBackend {
        self
    }
}

/// Effective idle retention ceiling (in bytes) for curation representative
/// buckets on a worker, matching `ComputeKernel::rebalance_caches`.
pub fn screen_cache_budget_bytes(
    dedup_cache_bytes: u64,
    memory_safe_limit_mb: u64,
    memory_pressure: bool,
) -> u64 {
    if memory_pressure {
        (dedup_cache_bytes / 2 / 4).min(memory_safe_limit_mb.saturating_mul(1024 * 1024) / 32)
    } else {
        dedup_cache_bytes
    }
}

pub type PrefetchCallback<'a> = dyn FnMut(&mut dyn KernelBackend, &AtomicBool) + Send + 'a;

pub trait KernelBackend: AsKernelBackend {
    /// Resolve the task's data revision before calendar-dependent planning.
    /// Local sessions already operate on a selected view.
    fn bind_market_snapshot(&mut self, _stop: &AtomicBool) -> Result<(), ProtoError> {
        Ok(())
    }

    fn observation(&self) -> crate::observe::Scope {
        Default::default()
    }
    fn set_observation(&mut self, _scope: crate::observe::Scope) {}
    fn take_backtest_winner(&mut self) -> Option<crate::observe::Winner> {
        None
    }
    /// A foreground reader can set this flag to ask a speculative cache fill
    /// to stop dispatching and finish its in-flight work. The callback's own
    /// stop flag remains available for cancellation.
    fn prefetch_stop(&self) -> Option<Arc<AtomicBool>> {
        None
    }

    /// Run the foreground exactly once. A cluster may concurrently fill an
    /// independent cache on the same snapshot. Both branches may issue the
    /// same compute kind and must account for their own outstanding supply.
    /// Returning false cancels that work. Neither callback outlives this call.
    fn with_prefetch(
        &mut self,
        _stop: &AtomicBool,
        foreground: &mut dyn FnMut(&mut dyn KernelBackend) -> bool,
        _prefetch: &mut PrefetchCallback<'_>,
    ) {
        self.observation().mark("foreground_only");
        foreground(self.as_kernel_backend());
    }

    fn execute_request_stream(
        &mut self,
        stream: RequestStream<'_>,
        stop: &AtomicBool,
        on_chunk: &mut StreamChunkCallback<'_>,
    ) -> Result<(), ProtoError> {
        if stop.load(Ordering::Acquire) {
            return Err(ProtoError::Cancelled);
        }
        match stream {
            RequestStream::Request {
                req,
                max_chunk_items,
            } => {
                let mut stride = max_chunk_items.unwrap_or(256).max(1);
                match &req {
                    ComputeRequest::ScreenTop5(b) => b.validate()?,
                    ComputeRequest::ScreenCne5(b) => {
                        b.validate()?;
                        stride = stride.min(ScreenCne5Batch::MAX_ITEMS);
                    }
                    _ => {}
                }
                let len = request_stream_len(&req);
                let Some(total @ 1..) = len else {
                    let out = self.execute_request(req, stop);
                    let _ = on_chunk(self.as_kernel_backend(), 0..len.unwrap_or(1), out)?;
                    return Ok(());
                };
                for start in (0..total).step_by(stride) {
                    let range = start..start.saturating_add(stride).min(total);
                    let results = exec_slice(self.as_kernel_backend(), &req, range, stop)?;
                    for (range, out) in results {
                        if stop.load(Ordering::Acquire) {
                            return Err(ProtoError::Cancelled);
                        }
                        if on_chunk(self.as_kernel_backend(), range, Ok(out))?
                            == StreamDecision::Stop
                        {
                            return Ok(());
                        }
                    }
                }
                Ok(())
            }
            RequestStream::Ordered {
                source,
                mut on_progress,
            } => {
                let total = source.len();
                for i in 0..total {
                    if stop.load(Ordering::Acquire) {
                        return Err(ProtoError::Cancelled);
                    }
                    let req = source.build_request(i)?;
                    let res = if let Some(cb) = on_progress.as_deref_mut() {
                        let mut forward = |p: KernelProgress| cb(i, p);
                        self.execute_request_with_progress(req, stop, Some(&mut forward))
                    } else {
                        self.execute_request(req, stop)
                    };
                    if matches!(res, Err(ProtoError::Cancelled)) {
                        return Err(ProtoError::Cancelled);
                    }
                    if stop.load(Ordering::Acquire) {
                        return Err(ProtoError::Cancelled);
                    }
                    if on_chunk(self.as_kernel_backend(), i..i + 1, res)? == StreamDecision::Stop {
                        return Ok(());
                    }
                }
                Ok(())
            }
        }
    }

    fn execute_screen_stream(
        &mut self,
        req: LogicalScreenRequest,
        provider: &dyn ScreenShardProvider,
        stop: &AtomicBool,
        on_chunk: &mut ScreenChunkCallback<'_>,
    ) -> Result<(), ProtoError> {
        execute_screen_stream_via(
            |r, s| self.execute_request(r, s),
            req,
            provider,
            stop,
            on_chunk,
        )
    }

    fn execute_exact_stream(
        &mut self,
        stop: &AtomicBool,
        feed: &mut ExactFeed<'_>,
    ) -> Result<(), ProtoError> {
        let mut completed = None;
        loop {
            if stop.load(Ordering::Acquire) {
                return Err(ProtoError::Cancelled);
            }
            let Some(batch) = feed(self.as_kernel_backend(), completed.take())? else {
                return Ok(());
            };
            completed = Some(if batch.candidates.is_empty() {
                ExactDedupOutput::default()
            } else {
                let ComputeResponse::DedupCompleted(out) =
                    self.execute_request(ComputeRequest::ExactDedup(batch), stop)?
                else {
                    return Err(ProtoError::Invalid("expected DedupCompleted"));
                };
                out
            });
        }
    }

    fn report_supply(&mut self, _kind: ComputeKind, _units: usize, _max_parallelism: usize) {}

    fn report_supply_spec(
        &mut self,
        _stage: &str,
        spec: ComputeDemandSpec,
        units: usize,
        max_parallelism: usize,
    ) {
        self.report_supply(spec.kind, units, max_parallelism);
    }

    fn execute_request_with_progress(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
        on_progress: Option<&mut dyn FnMut(KernelProgress)>,
    ) -> Result<ComputeResponse, ProtoError> {
        let _ = on_progress;
        self.execute_request(req, stop)
    }
    fn execute_request(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
    ) -> Result<ComputeResponse, ProtoError>;
}
impl KernelBackend for KernelSession<'_> {
    fn execute_request(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
    ) -> Result<ComputeResponse, ProtoError> {
        self.execute(req, stop)
    }
    fn execute_request_with_progress(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
        on_progress: Option<&mut dyn FnMut(KernelProgress)>,
    ) -> Result<ComputeResponse, ProtoError> {
        self.execute_with_progress(req, stop, on_progress)
    }
}
impl KernelBackend for ComputeKernel {
    fn execute_request(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
    ) -> Result<ComputeResponse, ProtoError> {
        self.execute(req, stop)
    }
    fn execute_request_with_progress(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
        on_progress: Option<&mut dyn FnMut(KernelProgress)>,
    ) -> Result<ComputeResponse, ProtoError> {
        self.execute_with_progress(req, stop, on_progress)
    }
}
fn append_blobs(
    meta: &ContextMeta,
    other: &ContextMeta,
    dst: &mut Vec<u8>,
    src: Vec<u8>,
) -> Result<u32, ProtoError> {
    if meta != other {
        return Err(ProtoError::Config("compute contexts differ".into()));
    }
    let offset = u32::try_from(dst.len()).map_err(|_| ProtoError::TooLarge)?;
    if dst.len().saturating_add(src.len()) > u32::MAX as usize {
        return Err(ProtoError::TooLarge);
    }
    dst.extend(src);
    Ok(offset)
}
fn chunks<T>(weights: &[usize], items: Vec<T>, same_group: impl Fn(&T, &T) -> bool) -> Vec<Vec<T>> {
    if items.is_empty() {
        return vec![items];
    }
    let mut ends = items
        .windows(2)
        .enumerate()
        .filter_map(|(i, w)| (!same_group(&w[0], &w[1])).then_some(i + 1))
        .collect::<Vec<_>>();
    ends.push(items.len());
    let count = ends.len().min(weights.len());
    let total = weights[..count].iter().map(|w| *w as u128).sum::<u128>();
    let mut items = items.into_iter();
    let (mut weight, mut group, mut prev) = (0, 0, 0);
    (0..count)
        .map(|i| {
            weight += weights[i] as u128;
            group = (((ends.len() as u128 * weight + total / 2) / total) as usize)
                .clamp(group + 1, ends.len() - (count - i - 1));
            let end = ends[group - 1];
            let chunk = items.by_ref().take(end - prev).collect();
            prev = end;
            chunk
        })
        .collect()
}

pub fn split_compute_request(req: ComputeRequest, weights: &[usize]) -> Vec<ComputeRequest> {
    use ComputeRequest::*;
    if weights.len() < 2 {
        return vec![req];
    }
    match req {
        EvalCandidates(mut r) => {
            if r.probe {
                r.items.sort_by_key(|item| item.candidate_index);
            }
            let chunks = chunks(weights, std::mem::take(&mut r.items), |a, b| {
                r.probe && a.candidate_index == b.candidate_index
            });
            chunks
                .into_iter()
                .map(|items| EvalCandidates(EvalCandidatesBatch { items, ..r.clone() }))
                .collect()
        }
        EvalGpBatch(mut r) => chunks(weights, std::mem::take(&mut r.items), |_, _| false)
            .into_iter()
            .map(|items| EvalGpBatch(EvalGpBatchRequest { items, ..r.clone() }))
            .collect(),
        ComputeFingerprints(mut r) => {
            let chunks = chunks(weights, std::mem::take(&mut r.items), |_, _| false);
            chunks
                .into_iter()
                .map(|items| ComputeFingerprints(ComputeFingerprintsBatch { items, ..r.clone() }))
                .collect()
        }
        RefreshFingerprints(mut r) => {
            let chunks = chunks(weights, std::mem::take(&mut r.items), |_, _| false);
            chunks
                .into_iter()
                .map(|items| RefreshFingerprints(RefreshFingerprintsBatch { items, ..r.clone() }))
                .collect()
        }

        CurateInspect(mut r) => chunks(weights, std::mem::take(&mut r.items), |_, _| false)
            .into_iter()
            .map(|items| CurateInspect(CurateInspectBatch { items, ..r.clone() }))
            .collect(),
        EvalSeeds(mut r) => chunks(weights, std::mem::take(&mut r.items), |_, _| false)
            .into_iter()
            .map(|items| EvalSeeds(EvalSeedBatch { items, ..r.clone() }))
            .collect(),
        ScreenTop5(mut r) => chunks(weights, std::mem::take(&mut r.items), |_, _| false)
            .into_iter()
            .map(|items| ScreenTop5(ScreenTop5Batch { items, ..r.clone() }))
            .collect(),
        ScreenCne5(mut r) => chunks(weights, std::mem::take(&mut r.items), |_, _| false)
            .into_iter()
            .map(|items| ScreenCne5(ScreenCne5Batch { items, ..r.clone() }))
            .collect(),
        other => vec![other],
    }
}
pub fn merge_compute_responses(
    responses: Vec<ComputeResponse>,
) -> Result<ComputeResponse, ProtoError> {
    use ComputeResponse::*;
    let mut responses = responses.into_iter();
    let mismatch = || ProtoError::Parse("unexpected compute shard".into());
    match responses.next().ok_or_else(mismatch)? {
        CandidatesEvaluated(mut out) => {
            for resp in responses {
                let CandidatesEvaluated(mut o) = resp else {
                    return Err(mismatch());
                };
                let offset = append_blobs(&out.meta, &o.meta, &mut out.blobs, o.blobs)?;
                for item in &mut o.items {
                    if let Ok(Some(v)) = &mut item.evaluation
                        && let Some(fp) = &mut v.fingerprint
                    {
                        fp.data.offset = fp
                            .data
                            .offset
                            .checked_add(offset)
                            .ok_or(ProtoError::TooLarge)?;
                    }
                }
                out.items.extend(o.items);
                out.perf.merge(o.perf);
                let (a, b) = (&mut out.batch, o.batch);
                a.timings.extend(b.timings);
                a.peak_reserved_bytes += b.peak_reserved_bytes;
                a.forward_shared_batches += b.forward_shared_batches;
                a.forward_prepare_ms += b.forward_prepare_ms;
                let (a, b) = (&mut a.stats, b.stats);
                a.active_workers += b.active_workers;
                a.wall_ms = a.wall_ms.max(b.wall_ms);
                a.worker_busy_sum_ms += b.worker_busy_sum_ms;
                a.queue_wait_sum_ms += b.queue_wait_sum_ms;
                a.queue_wait_max_ms = a.queue_wait_max_ms.max(b.queue_wait_max_ms);
                a.tail_idle_ms += b.tail_idle_ms;
            }
            Ok(CandidatesEvaluated(out))
        }
        GpBatchEvaluated(mut out) => {
            for resp in responses {
                let GpBatchEvaluated(mut o) = resp else {
                    return Err(mismatch());
                };
                let offset = append_blobs(&out.meta, &o.meta, &mut out.blobs, o.blobs)?;
                for item in &mut o.items {
                    if let Some(fp) = &mut item.fingerprint {
                        fp.data.offset = fp
                            .data
                            .offset
                            .checked_add(offset)
                            .ok_or(ProtoError::TooLarge)?;
                    }
                }
                out.items.extend(o.items);
                out.perf.merge(o.perf);
                let (a, b) = (&mut out.batch, o.batch);
                a.peak_reserved_bytes += b.peak_reserved_bytes;
                a.forward_shared_batches += b.forward_shared_batches;
                a.forward_prepare_ms += b.forward_prepare_ms;
                let (a, b) = (&mut a.stats, b.stats);
                a.active_workers += b.active_workers;
                a.wall_ms = a.wall_ms.max(b.wall_ms);
                a.worker_busy_sum_ms += b.worker_busy_sum_ms;
                a.queue_wait_sum_ms += b.queue_wait_sum_ms;
                a.queue_wait_max_ms = a.queue_wait_max_ms.max(b.queue_wait_max_ms);
                a.tail_idle_ms += b.tail_idle_ms;
            }
            Ok(GpBatchEvaluated(out))
        }
        FingerprintsComputed(mut out) => {
            for resp in responses {
                let FingerprintsComputed(mut o) = resp else {
                    return Err(mismatch());
                };
                let offset = append_blobs(&out.meta, &o.meta, &mut out.blobs, o.blobs)?;
                for (_, fp) in &mut o.fingerprints {
                    fp.data.offset = fp
                        .data
                        .offset
                        .checked_add(offset)
                        .ok_or(ProtoError::TooLarge)?;
                }
                out.fingerprints.extend(o.fingerprints);
                out.perf.merge(o.perf);
            }
            Ok(FingerprintsComputed(out))
        }
        FingerprintsRefreshed(mut out) => {
            for resp in responses {
                let FingerprintsRefreshed(mut o) = resp else {
                    return Err(mismatch());
                };
                let offset = append_blobs(&out.meta, &o.meta, &mut out.blobs, o.blobs)?;
                for (_, fp) in &mut o.fingerprints {
                    fp.data.offset = fp
                        .data
                        .offset
                        .checked_add(offset)
                        .ok_or(ProtoError::TooLarge)?;
                }
                out.fingerprints.extend(o.fingerprints);
                out.perf.merge(o.perf);
            }
            Ok(FingerprintsRefreshed(out))
        }

        CurationInspected(mut out) => {
            for resp in responses {
                let CurationInspected(mut o) = resp else {
                    return Err(mismatch());
                };
                let offset = append_blobs(&out.meta, &o.meta, &mut out.blobs, o.blobs)?;
                for fp in o.items.iter_mut().filter_map(|i| i.fingerprint.as_mut()) {
                    fp.data.offset = fp
                        .data
                        .offset
                        .checked_add(offset)
                        .ok_or(ProtoError::TooLarge)?;
                }
                out.items.extend(o.items);
            }
            Ok(CurationInspected(out))
        }
        Top5Screened(mut out) => {
            for resp in responses {
                let Top5Screened(o) = resp else {
                    return Err(mismatch());
                };
                if out.eval_config_hash != o.eval_config_hash || out.horizon != o.horizon {
                    return Err(mismatch());
                }
                out.items.extend(o.items);
            }
            let mut ids = std::collections::HashSet::with_capacity(out.items.len());
            if out.items.iter().any(|item| !ids.insert(item.factor_id)) {
                return Err(mismatch());
            }
            Ok(Top5Screened(out))
        }
        Cne5Screened(mut out) => {
            for resp in responses {
                let Cne5Screened(o) = resp else {
                    return Err(mismatch());
                };
                if out.eval_config_hash != o.eval_config_hash
                    || out.ret_kind != o.ret_kind
                    || out.cne5_spec_hash != o.cne5_spec_hash
                {
                    return Err(mismatch());
                }
                out.items.extend(o.items);
            }
            let mut ids = std::collections::HashSet::with_capacity(out.items.len());
            if out.items.iter().any(|(id, _, _)| !ids.insert(*id)) {
                return Err(mismatch());
            }
            out.validate_metrics()?;
            Ok(Cne5Screened(out))
        }
        SeedsEvaluated(mut out) => {
            for resp in responses {
                let SeedsEvaluated(mut o) = resp else {
                    return Err(mismatch());
                };
                if out.panel_scope != o.panel_scope {
                    return Err(mismatch());
                }
                let offset = append_blobs(&out.meta, &o.meta, &mut out.blobs, o.blobs)?;
                for fp in o.items.iter_mut().filter_map(|i| i.fingerprint.as_mut()) {
                    fp.data.offset = fp
                        .data
                        .offset
                        .checked_add(offset)
                        .ok_or(ProtoError::TooLarge)?;
                }
                out.items.extend(o.items);
            }
            Ok(SeedsEvaluated(out))
        }
        other if responses.len() == 0 => Ok(other),
        _ => Err(mismatch()),
    }
}

#[test]
fn top5_protocol_preserves_ranges_and_rejects_mixed_shards() {
    let mut batch = ScreenTop5Batch {
        eval: qsuite_eval::EvalConfig::new("2024-01-05".parse().unwrap()),
        warmup_days: 8,
        horizon: 1,
        items: (1..=4)
            .map(|id| (id, "[steps]\noutput='close'".into()))
            .collect(),
    };
    for horizon in [1, 5, 10, 20, 0, 3, 21] {
        batch.horizon = horizon;
        assert_eq!(batch.validate().is_ok(), matches!(horizon, 1 | 5 | 10 | 20));
    }
    batch.horizon = 10;
    let req = ComputeRequest::ScreenTop5(batch.clone());
    assert_eq!(req.kind(), ComputeKind::ScreenTop5);
    assert_eq!(request_stream_len(&req), Some(4));
    assert_eq!(req.estimated_units(), 4);
    assert!(WorkerCapabilities::new(false).supports(&req));
    let parts = split_compute_request(req, &[1, 3]);
    assert_eq!(parts.len(), 2);
    for (part, range) in parts.into_iter().zip([0..1, 1..4]) {
        let encoded = MasterToWorker::Request {
            req_id: 8,
            manifest_id: None,
            estimated_core_secs: None,
            payload: part,
        }
        .encode()
        .unwrap();
        let MasterToWorker::Request {
            payload: ComputeRequest::ScreenTop5(decoded),
            ..
        } = MasterToWorker::decode(&encoded).unwrap()
        else {
            panic!()
        };
        assert_eq!(decoded.items, batch.items[range]);
        assert_eq!(decoded.horizon, batch.horizon);
        assert_eq!(decoded.warmup_days, batch.warmup_days);
        assert_eq!(decoded.eval.start, batch.eval.start);
    }
    let first = ScreenTop5Output {
        eval_config_hash: "a".repeat(64),
        horizon: 10,
        items: vec![qsuite_factor_types::eval::Top5Screen {
            factor_id: 1,
            expr_hash: "b".repeat(64),
            ann_excess: Some(0.1),
            ir: None,
            one_sided_turnover: Some(0.75),
        }],
    };
    let response = ComputeResponse::Top5Screened(first.clone());
    let wire = WorkerToMaster::Response {
        req_id: 8,
        result: Ok(response.clone()),
        telemetry: Default::default(),
        stats: Default::default(),
    }
    .encode()
    .unwrap();
    let WorkerToMaster::Response {
        result: Ok(ComputeResponse::Top5Screened(decoded)),
        ..
    } = WorkerToMaster::decode(&wire).unwrap()
    else {
        panic!()
    };
    assert_eq!(decoded.items, first.items);
    let mut invalid = decoded;
    invalid.items[0].ir = Some(f64::INFINITY);
    assert!(invalid.validate_metrics().is_err());
    for other in [
        response.clone(),
        ComputeResponse::RoundFinalized,
        ComputeResponse::Top5Screened(ScreenTop5Output {
            horizon: 5,
            ..first.clone()
        }),
        ComputeResponse::Top5Screened(ScreenTop5Output {
            eval_config_hash: "c".repeat(64),
            ..first
        }),
    ] {
        assert!(merge_compute_responses(vec![response.clone(), other]).is_err());
    }
}
