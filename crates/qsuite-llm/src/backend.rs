use crate::LlmError;
use qsuite_worker_proto::*;
use std::sync::atomic::AtomicBool;

macro_rules! operation {
    ($method:ident,$request:ident,$batch:ty,$response:ident,$output:ty) => {
        fn $method(&mut self, req: $batch, stop: &AtomicBool) -> Result<$output, LlmError> {
            match self.execute(ComputeRequest::$request(req), stop)? {
                ComputeResponse::$response(o) => Ok(o),
                _ => Err(LlmError::Parse("unexpected compute response".into())),
            }
        }
    };
}
pub trait ComputeBackend {
    fn execute(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
    ) -> Result<ComputeResponse, LlmError>;
    fn max_sub_batches(&self, _scope_hint: &str) -> Vec<usize> {
        vec![1]
    }
    fn telemetry(&self) -> WorkerTelemetry {
        WorkerTelemetry::default()
    }
    operation!(
        eval_candidates,
        EvalCandidates,
        EvalCandidatesBatch,
        CandidatesEvaluated,
        EvalCandidatesOutput
    );
    operation!(
        compute_fingerprints,
        ComputeFingerprints,
        ComputeFingerprintsBatch,
        FingerprintsComputed,
        ComputeFingerprintsOutput
    );
    operation!(
        refresh_fingerprints,
        RefreshFingerprints,
        RefreshFingerprintsBatch,
        FingerprintsRefreshed,
        RefreshFingerprintsOutput
    );
    operation!(
        exact_dedup,
        ExactDedup,
        ExactDedupBatch,
        DedupCompleted,
        ExactDedupOutput
    );
    fn finalize_round(
        &mut self,
        req: FinalizeRoundBatch,
        stop: &AtomicBool,
    ) -> Result<(), LlmError> {
        match self.execute(ComputeRequest::FinalizeRound(req), stop)? {
            ComputeResponse::RoundFinalized => Ok(()),
            _ => Err(LlmError::Parse("expected RoundFinalized".into())),
        }
    }
}
pub struct LocalComputeBackend {
    pub kernel: ComputeKernel,
}
impl LocalComputeBackend {
    pub fn new(kernel: ComputeKernel) -> Self {
        Self { kernel }
    }
}
impl ComputeBackend for LocalComputeBackend {
    fn execute(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
    ) -> Result<ComputeResponse, LlmError> {
        Ok(self.kernel.execute(req, stop)?)
    }
    fn telemetry(&self) -> WorkerTelemetry {
        self.kernel.telemetry()
    }
}
impl ComputeBackend for KernelSession<'_> {
    fn execute(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
    ) -> Result<ComputeResponse, LlmError> {
        let release = matches!(req, ComputeRequest::FinalizeRound(_));
        let result = KernelSession::execute(self, req, stop)?;
        if release && let Some(memory) = self.memory {
            self.data.release_idle_data(memory.snapshot().pressure > 0);
        }
        Ok(result)
    }
    fn telemetry(&self) -> WorkerTelemetry {
        telemetry(self.data, self.panel_cache)
    }
}
pub struct ShardedComputeBackend {
    workers: Vec<(usize, ComputeKernel)>,
}
impl ShardedComputeBackend {
    pub fn new(workers: Vec<(usize, ComputeKernel)>) -> Self {
        assert!(!workers.is_empty() && workers.iter().all(|(weight, _)| *weight > 0));
        Self { workers }
    }
    fn dispatch(
        &mut self,
        requests: Vec<ComputeRequest>,
        stop: &AtomicBool,
    ) -> Result<Vec<ComputeResponse>, LlmError> {
        std::thread::scope(|scope| {
            let handles = self
                .workers
                .iter_mut()
                .zip(requests)
                .map(|((_, kernel), req)| scope.spawn(move || kernel.execute(req, stop)))
                .collect::<Vec<_>>();
            handles
                .into_iter()
                .map(|h| {
                    Ok(h.join()
                        .map_err(|_| LlmError::Parse("compute worker panicked".into()))??)
                })
                .collect()
        })
    }
}
fn append_blobs(
    meta: &ContextMeta,
    other: &ContextMeta,
    dst: &mut Vec<u8>,
    src: Vec<u8>,
) -> Result<u32, LlmError> {
    if meta != other {
        return Err(LlmError::Config("compute contexts differ".into()));
    }
    let offset = u32::try_from(dst.len()).map_err(|_| ProtoError::TooLarge)?;
    if dst.len().saturating_add(src.len()) > u32::MAX as usize {
        return Err(ProtoError::TooLarge.into());
    }
    dst.extend(src);
    Ok(offset)
}
impl ComputeBackend for ShardedComputeBackend {
    fn max_sub_batches(&self, _: &str) -> Vec<usize> {
        self.workers.iter().map(|w| w.0).collect()
    }
    fn telemetry(&self) -> WorkerTelemetry {
        self.workers[0].1.telemetry()
    }
    fn execute(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
    ) -> Result<ComputeResponse, LlmError> {
        use ComputeRequest::*;
        match req {
            EvalCandidates(_) | ComputeFingerprints(_) => {
                let requests = split_compute_request(req, &self.max_sub_batches(""));
                merge_compute_responses(self.dispatch(requests, stop)?)
            }
            FinalizeRound(mut r) => {
                let result = self.workers[0].1.execute(FinalizeRound(r.clone()), stop)?;
                r.accepted_promotions.clear();
                for (_, worker) in &mut self.workers[1..] {
                    worker.execute(FinalizeRound(r.clone()), stop)?;
                }
                Ok(result)
            }
            other => Ok(self.workers[0].1.execute(other, stop)?),
        }
    }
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
        ComputeFingerprints(mut r) => {
            let chunks = chunks(weights, std::mem::take(&mut r.items), |_, _| false);
            chunks
                .into_iter()
                .map(|items| ComputeFingerprints(ComputeFingerprintsBatch { items, ..r.clone() }))
                .collect()
        }

        other => vec![other],
    }
}
pub fn merge_compute_responses(
    responses: Vec<ComputeResponse>,
) -> Result<ComputeResponse, LlmError> {
    use ComputeResponse::*;
    let mut responses = responses.into_iter();
    let mismatch = || LlmError::Parse("unexpected compute shard".into());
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

        other if responses.len() == 0 => Ok(other),
        _ => Err(mismatch()),
    }
}
