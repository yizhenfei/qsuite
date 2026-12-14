use crate::{ProtoError, WireFingerprint, decode_frame, encode_frame};
pub use crate::{gate::*, memory::*, perf::*};
use qsuite_eval::{
    BatchPoolStats, EvalConfig, FactorEvalReport, FingerprintConfig, SignalHealthSummary,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum WorkerKind {
    Local,
    Remote,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerHello {
    pub name: String,
    pub kind: WorkerKind,
    pub build_id: String,
    pub protocol_version: u32,
    pub pid: u32,
    pub cpu_cores: usize,
    pub compute_threads: usize,
    pub total_memory_mb: u64,
    pub field_cache_limit_mb: u64,
    pub dedup_cache_limit_mb: u64,
    pub cas_disk_limit_mb: u64,
}
#[derive(Default, Debug, Clone, Serialize, Deserialize)]
pub struct WorkerTelemetry {
    pub field_cache_used_mb: u64,
    pub field_cache_blocks: usize,
    pub dedup_cache_used_mb: u64,
    pub dedup_cache_entries: usize,
    pub cas_disk_used_mb: u64,
    pub warm_scopes: Vec<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ComputeErrorWire {
    pub message: String,
    pub cancelled: bool,
}
impl From<ProtoError> for ComputeErrorWire {
    fn from(e: ProtoError) -> Self {
        Self {
            message: e.to_string(),
            cancelled: matches!(e, ProtoError::Cancelled),
        }
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[expect(clippy::large_enum_variant)]
pub enum MasterToWorker {
    Request {
        req_id: u64,
        manifest_id: Option<String>,
        payload: ComputeRequest,
    },
    Cancel {
        req_id: u64,
    },
    InvalidateFactors {
        factor_ids: Vec<i64>,
    },
    Drain {
        grace_secs: u64,
    },
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[expect(clippy::large_enum_variant)]
pub enum WorkerToMaster {
    Hello(WorkerHello),
    Telemetry(WorkerTelemetry),
    Log {
        req_id: u64,
        line: String,
    },
    Response {
        req_id: u64,
        result: Result<ComputeResponse, ComputeErrorWire>,
        telemetry: WorkerTelemetry,
    },
    Draining,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ComputeRequest {
    ComputeFingerprints(ComputeFingerprintsBatch),
    EvalCandidates(EvalCandidatesBatch),
    RefreshFingerprints(RefreshFingerprintsBatch),
    ExactDedup(ExactDedupBatch),
    FinalizeRound(FinalizeRoundBatch),
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ComputeResponse {
    FingerprintsComputed(ComputeFingerprintsOutput),
    CandidatesEvaluated(EvalCandidatesOutput),
    FingerprintsRefreshed(RefreshFingerprintsOutput),
    DedupCompleted(ExactDedupOutput),
    RoundFinalized,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub struct ContextMeta {
    pub warmup_days: usize,
    pub fp_config_hash: String,
    pub panel_scope: String,
    pub expected_dims: (usize, usize),
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ComputeFingerprintsBatch {
    pub eval: EvalConfig,
    pub fp: FingerprintConfig,
    pub warmup_days: usize,
    pub items: Vec<(i64, String)>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ComputeFingerprintsOutput {
    pub meta: ContextMeta,
    pub fingerprints: Vec<(i64, WireFingerprint)>,
    pub perf: DataEnginePerf,
    #[serde(skip)]
    pub blobs: Vec<u8>,
}
pub type RefreshFingerprintsBatch = ComputeFingerprintsBatch;
pub type RefreshFingerprintsOutput = ComputeFingerprintsOutput;
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvalCandidatesBatch {
    pub eval: EvalConfig,
    pub fp: FingerprintConfig,
    pub quality_gate: QualityGateConfig,
    pub warmup_days: usize,
    pub probe: bool,
    pub extra_fields: Vec<String>,
    pub items: Vec<EvalCandidateItem>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvalCandidateItem {
    pub key_id: usize,
    pub candidate_index: usize,
    pub expr_toml: String,
    pub unflipped_toml: Option<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvalCandidateResult {
    pub key_id: usize,
    pub expr_toml: String,
    pub unflipped_toml: Option<String>,
    pub raw_rank_ic_mean: Option<f64>,
    pub evaluation: Result<Option<CandidateEvaluation>, ComputeErrorWire>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CandidateEvaluation {
    pub report: FactorEvalReport,
    pub verdict: QualityVerdict,
    pub health: SignalHealthSummary,
    pub universe_avg: f64,
    pub fingerprint: Option<WireFingerprint>,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct EvalBatchPerf {
    pub timings: Vec<CandidateTiming>,
    pub stats: BatchPoolStats,
    pub forward_shared_batches: usize,
    pub forward_prepare_ms: u64,
    pub peak_reserved_bytes: usize,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvalCandidatesOutput {
    pub meta: ContextMeta,
    pub items: Vec<EvalCandidateResult>,
    pub perf: DataEnginePerf,
    pub batch: EvalBatchPerf,
    pub memory: Option<MiningMemoryStats>,
    #[serde(skip)]
    pub blobs: Vec<u8>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DedupCandidateSpec {
    pub candidate_pos: usize,
    pub expr_toml: String,
    pub expr_hash: String,
    pub historical_suspect_ids: Vec<i64>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExactDedupBatch {
    pub eval: EvalConfig,
    pub fp: FingerprintConfig,
    pub dedup_gate: DedupGateConfig,
    pub warmup_days: usize,
    pub panel_scope: String,
    pub candidates: Vec<DedupCandidateSpec>,
    pub historical_factors: Vec<(i64, String)>,
    pub intra_round_pairs: Vec<(usize, usize)>,
}
pub type DedupWorkerPerf = DedupBreakdownPerf;
pub type PortfolioPair = (Option<f64>, Option<f64>);
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct ExactDedupOutput {
    pub historical_conflicts_by_pos: BTreeMap<usize, Vec<(i64, f64)>>,
    pub intra_round_corrs: Vec<(usize, usize, f64)>,
    pub replacement_portfolios: BTreeMap<i64, PortfolioPair>,
    pub perf: DataEnginePerf,
    pub dedup: DedupWorkerPerf,
}
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct FinalizeRoundBatch {
    pub panel_scope: String,
    pub warmup_days: usize,
    pub accepted_promotions: Vec<(String, i64)>,
    pub invalidated_factor_ids: Vec<i64>,
    pub clear_stash_hashes: Vec<String>,
}
impl WorkerToMaster {
    fn attachments(&mut self) -> Option<&mut Vec<u8>> {
        if let Self::Response {
            result: Ok(response),
            ..
        } = self
        {
            match response {
                ComputeResponse::FingerprintsComputed(o)
                | ComputeResponse::FingerprintsRefreshed(o) => Some(&mut o.blobs),
                ComputeResponse::CandidatesEvaluated(o) => Some(&mut o.blobs),
                _ => None,
            }
        } else {
            None
        }
    }
    pub fn encode(mut self) -> Result<Vec<u8>, ProtoError> {
        let blobs = self.attachments().map(std::mem::take).unwrap_or_default();
        encode_frame(&self, &[&blobs])
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, ProtoError> {
        let (mut msg, blobs) = decode_frame::<Self>(bytes)?;
        if let Some(dst) = msg.attachments() {
            *dst = blobs
        } else if !blobs.is_empty() {
            return Err(ProtoError::Invalid("unexpected attachments"));
        }
        Ok(msg)
    }
}
