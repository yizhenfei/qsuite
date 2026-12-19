use crate::LlmError;
use qsuite_worker_proto::*;
pub use qsuite_worker_proto::{merge_compute_responses, split_compute_request};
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
pub fn stream_kernel_fingerprints(
    backend: &mut dyn KernelBackend,
    req: ComputeFingerprintsBatch,
    stop: &AtomicBool,
    on_chunk: &mut dyn FnMut(ComputeFingerprintsOutput) -> Result<(), LlmError>,
) -> Result<(), LlmError> {
    let mut error = None;
    let result = backend.execute_request_stream(
        ComputeRequest::ComputeFingerprints(req),
        None,
        stop,
        &mut |_, _, resp| {
            let ComputeResponse::FingerprintsComputed(out) = resp else {
                return Err(ProtoError::Parse("unexpected compute response".into()));
            };
            on_chunk(out).map_err(|e| {
                error = Some(e);
                ProtoError::Cancelled
            })
        },
    );
    if let Some(e) = error {
        return Err(e);
    }
    Ok(result?)
}
macro_rules! kernel_stream {
    () => {
        fn compute_fingerprints_stream(
            &mut self,
            req: ComputeFingerprintsBatch,
            stop: &AtomicBool,
            on_chunk: &mut dyn FnMut(ComputeFingerprintsOutput) -> Result<(), LlmError>,
        ) -> Result<(), LlmError> {
            stream_kernel_fingerprints(self, req, stop, on_chunk)
        }
    };
}
pub trait ComputeBackend {
    fn compute_fingerprints_stream(
        &mut self,
        req: ComputeFingerprintsBatch,
        stop: &AtomicBool,
        on_chunk: &mut dyn FnMut(ComputeFingerprintsOutput) -> Result<(), LlmError>,
    ) -> Result<(), LlmError> {
        on_chunk(self.compute_fingerprints(req, stop)?)
    }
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
    fn report_supply(&mut self, _kind: ComputeKind, _units: usize, _parallelism: usize) {}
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
impl KernelBackend for LocalComputeBackend {
    fn execute_request(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
    ) -> Result<ComputeResponse, ProtoError> {
        self.kernel.execute_request(req, stop)
    }
}
impl ComputeBackend for LocalComputeBackend {
    kernel_stream!();
    fn execute(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
    ) -> Result<ComputeResponse, LlmError> {
        Ok(self.execute_request(req, stop)?)
    }
    fn telemetry(&self) -> WorkerTelemetry {
        self.kernel.telemetry()
    }
}
impl ComputeBackend for KernelSession<'_> {
    kernel_stream!();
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
    ) -> Result<Vec<ComputeResponse>, ProtoError> {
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
                    h.join()
                        .map_err(|_| ProtoError::Parse("compute worker panicked".into()))?
                })
                .collect()
        })
    }
}
impl ComputeBackend for ShardedComputeBackend {
    kernel_stream!();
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
        Ok(self.execute_request(req, stop)?)
    }
}
impl KernelBackend for ShardedComputeBackend {
    fn execute_request(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
    ) -> Result<ComputeResponse, ProtoError> {
        use ComputeRequest::*;
        match req {
            EvalCandidates(_) | ComputeFingerprints(_) | CurateInspect(_) | EvalSeeds(_) => {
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
            other => self.workers[0].1.execute(other, stop),
        }
    }
}
