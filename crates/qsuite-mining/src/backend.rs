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
        RequestStream::Request {
            req: ComputeRequest::ComputeFingerprints(req),
            max_chunk_items: None,
        },
        stop,
        &mut |_, _, resp| {
            let ComputeResponse::FingerprintsComputed(out) = resp? else {
                return Err(ProtoError::Parse("unexpected compute response".into()));
            };
            on_chunk(out).map_err(|e| {
                error = Some(e);
                ProtoError::Cancelled
            })?;
            Ok(StreamDecision::Continue)
        },
    );
    if let Some(e) = error {
        return Err(e);
    }
    Ok(result?)
}
pub fn stream_kernel_refresh_fingerprints(
    backend: &mut dyn KernelBackend,
    req: RefreshFingerprintsBatch,
    stop: &AtomicBool,
    on_chunk: &mut dyn FnMut(RefreshFingerprintsOutput) -> Result<(), LlmError>,
) -> Result<(), LlmError> {
    let mut error = None;
    let result = backend.execute_request_stream(
        RequestStream::Request {
            req: ComputeRequest::RefreshFingerprints(req),
            max_chunk_items: None,
        },
        stop,
        &mut |_, _, resp| {
            let ComputeResponse::FingerprintsRefreshed(out) = resp? else {
                return Err(ProtoError::Parse("unexpected compute response".into()));
            };
            on_chunk(out).map_err(|e| {
                error = Some(e);
                ProtoError::Cancelled
            })?;
            Ok(StreamDecision::Continue)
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
        fn refresh_fingerprints_stream(
            &mut self,
            req: RefreshFingerprintsBatch,
            stop: &AtomicBool,
            on_chunk: &mut dyn FnMut(RefreshFingerprintsOutput) -> Result<(), LlmError>,
        ) -> Result<(), LlmError> {
            stream_kernel_refresh_fingerprints(self, req, stop, on_chunk)
        }
        fn execute_screen_stream(
            &mut self,
            req: LogicalScreenRequest,
            provider: &dyn ScreenShardProvider,
            stop: &AtomicBool,
            on_chunk: &mut ScreenChunkCallback<'_>,
        ) -> Result<(), LlmError> {
            Ok(<Self as KernelBackend>::execute_screen_stream(
                self, req, provider, stop, on_chunk,
            )?)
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
    fn refresh_fingerprints_stream(
        &mut self,
        req: RefreshFingerprintsBatch,
        stop: &AtomicBool,
        on_chunk: &mut dyn FnMut(RefreshFingerprintsOutput) -> Result<(), LlmError>,
    ) -> Result<(), LlmError> {
        on_chunk(self.refresh_fingerprints(req, stop)?)
    }
    fn execute_screen_stream(
        &mut self,
        req: LogicalScreenRequest,
        provider: &dyn ScreenShardProvider,
        stop: &AtomicBool,
        on_chunk: &mut ScreenChunkCallback<'_>,
    ) -> Result<(), LlmError> {
        Ok(execute_screen_stream_via(
            |r, s| {
                self.execute(r, s).map_err(|e| match e {
                    LlmError::Io(e) => ProtoError::Io(e),
                    LlmError::Config(msg) => ProtoError::Config(msg),
                    other => ProtoError::Storage(other.to_string()),
                })
            },
            req,
            provider,
            stop,
            on_chunk,
        )?)
    }
    fn execute(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
    ) -> Result<ComputeResponse, LlmError>;
    /// Trusted market `manifest_id` bound to this backend for cross-sectional
    /// evaluation contract verification.
    fn manifest_id(&self) -> Option<String>;
    fn telemetry(&self) -> WorkerTelemetry {
        WorkerTelemetry::default()
    }
    fn report_supply(&mut self, _kind: ComputeKind, _units: usize, _parallelism: usize) {}
    fn report_supply_spec(
        &mut self,
        _stage: &str,
        spec: qsuite_worker_proto::ComputeDemandSpec,
        units: usize,
        parallelism: usize,
    ) {
        self.report_supply(spec.kind, units, parallelism);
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
    fn manifest_id(&self) -> Option<String> {
        self.kernel.manifest_id()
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
        Ok(KernelSession::execute(self, req, stop)?)
    }
    fn manifest_id(&self) -> Option<String> {
        self.data
            .manifest_id()
            .map(|id| id.as_str().to_owned())
            .or_else(|| {
                self.data
                    .verify_pinned_manifest()
                    .ok()
                    .map(|id| id.as_str().to_owned())
            })
    }
    fn telemetry(&self) -> WorkerTelemetry {
        telemetry(self.data, self.panel_cache)
    }
}
#[cfg(any(test, feature = "test-support"))]
pub struct ShardedComputeBackend {
    workers: Vec<(usize, ComputeKernel)>,
}
#[cfg(any(test, feature = "test-support"))]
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
#[cfg(any(test, feature = "test-support"))]
impl ComputeBackend for ShardedComputeBackend {
    kernel_stream!();
    fn manifest_id(&self) -> Option<String> {
        self.workers[0].1.manifest_id()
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
#[cfg(any(test, feature = "test-support"))]
impl KernelBackend for ShardedComputeBackend {
    fn execute_request(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
    ) -> Result<ComputeResponse, ProtoError> {
        use ComputeRequest::*;
        match req {
            EvalCandidates(_)
            | ComputeFingerprints(_)
            | RefreshFingerprints(_)
            | CurateInspect(_)
            | ScreenTop5(_)
            | ScreenCne5(_)
            | EvalSeeds(_) => {
                let weights: Vec<usize> = self.workers.iter().map(|w| w.0).collect();
                let requests = split_compute_request(req, &weights);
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
