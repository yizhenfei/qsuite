use crate::*;
use std::sync::atomic::AtomicBool;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ScreenShardNode {
    pub worker_id: u64,
    pub memory_limit_mb: u64,
}

pub trait KernelBackend {
    fn parallel_threads(&self) -> usize {
        1
    }

    fn report_supply(&mut self, _kind: ComputeKind, _units: usize, _max_parallelism: usize) {}

    fn fork(&self) -> Option<Box<dyn KernelBackend + Send>> {
        None
    }

    fn screen_nodes(&mut self, _stop: &AtomicBool) -> Result<Vec<ScreenShardNode>, ProtoError> {
        Ok(vec![ScreenShardNode {
            worker_id: 0,
            memory_limit_mb: u64::MAX,
        }])
    }

    fn execute_on_worker(
        &mut self,
        _worker_id: u64,
        req: ComputeRequest,
        stop: &AtomicBool,
    ) -> Result<ComputeResponse, ProtoError> {
        self.execute_request(req, stop)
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
    fn parallel_threads(&self) -> usize {
        self.pool.num_threads().max(1)
    }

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
    fn parallel_threads(&self) -> usize {
        self.num_threads().max(1)
    }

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
        ComputeFingerprints(mut r) => {
            let chunks = chunks(weights, std::mem::take(&mut r.items), |_, _| false);
            chunks
                .into_iter()
                .map(|items| ComputeFingerprints(ComputeFingerprintsBatch { items, ..r.clone() }))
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
