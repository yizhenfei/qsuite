use crate::{ProtoError, WireFingerprint, decode_frame, encode_frame};
pub use crate::{gate::*, memory::*, perf::*};
use qsuite_core::{SecurityId, TradeDate};
use qsuite_eval::{
    BatchPoolStats, EvalConfig, ExecPriceMode, FactorEvalReport, FingerprintConfig, NeutralizeMode,
    SignalHealthSummary, UniverseSpec,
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
    #[serde(default)]
    pub retryable: bool,
}
impl From<ProtoError> for ComputeErrorWire {
    fn from(e: ProtoError) -> Self {
        Self {
            message: match &e {
                ProtoError::Config(message) | ProtoError::Parse(message) => message.clone(),
                _ => e.to_string(),
            },
            retryable: matches!(
                &e,
                ProtoError::Storage(_)
                    | ProtoError::Io(_)
                    | ProtoError::Eval(qsuite_eval::EvalError::DataError(_))
            ),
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
    Progress {
        req_id: u64,
        done: usize,
        total: usize,
        line: String,
    },
    Draining,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KernelProgress {
    pub done: usize,
    pub total: usize,
    pub line: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireCombineInputFactor {
    pub id: Option<i64>,
    pub name: String,
    pub expr_toml: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunCombineRequest {
    #[serde(with = "qsuite_eval::display_serde")]
    pub segment_start: TradeDate,
    #[serde(default, with = "qsuite_eval::optional_display")]
    pub segment_end: Option<TradeDate>,
    pub eval_template: EvalConfig,
    pub combine_config: qsuite_combine::CombineConfig,
    pub inputs: Vec<WireCombineInputFactor>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunCombineOutput {
    pub panel_scope: String,
    pub report: qsuite_combine::CombineReport,
    pub fold_models: Vec<qsuite_combine::FoldModelSnapshot>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvalLgbmRequest {
    #[serde(with = "qsuite_eval::display_serde")]
    pub segment_start: TradeDate,
    #[serde(default, with = "qsuite_eval::optional_display")]
    pub segment_end: Option<TradeDate>,
    pub eval_template: EvalConfig,
    pub factor_expr_hash: String,
    pub preprocess: qsuite_combine::FeaturePreprocess,
    pub inputs: Vec<WireCombineInputFactor>,
    pub fold_models: Vec<qsuite_combine::FoldModelSnapshot>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvalLgbmOutput {
    pub panel_scope: String,
    pub report: FactorEvalReport,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ComputeRequest {
    RunCombine(RunCombineRequest),
    EvalLgbm(EvalLgbmRequest),
    PrepareCuration(PrepareCurationRequest),
    CurateInspect(CurateInspectBatch),
    CurateScreen(CurateScreenBatch),
    PrepareSeedEval(PrepareSeedEvalRequest),
    EvalSeeds(EvalSeedBatch),
    ComputeFingerprints(ComputeFingerprintsBatch),
    EvalCandidates(EvalCandidatesBatch),
    RefreshFingerprints(RefreshFingerprintsBatch),
    ExactDedup(ExactDedupBatch),
    FinalizeRound(FinalizeRoundBatch),
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ComputeResponse {
    CombineCompleted(Box<RunCombineOutput>),
    LgbmEvaluated(Box<EvalLgbmOutput>),
    CurationPrepared(PrepareCurationOutput),
    CurationInspected(CurateInspectOutput),
    CurationScreened(CurateScreenOutput),
    SeedEvalPrepared(PrepareSeedEvalOutput),
    SeedsEvaluated(EvalSeedOutput),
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
impl MasterToWorker {
    fn attachments(&mut self) -> Option<&mut Vec<u8>> {
        match self {
            Self::Request {
                payload: ComputeRequest::CurateScreen(batch),
                ..
            } => Some(&mut batch.blobs),
            _ => None,
        }
    }
    pub fn encode(mut self) -> Result<Vec<u8>, ProtoError> {
        let blobs = self.attachments().map(std::mem::take).unwrap_or_default();
        encode_frame(&self, &[&blobs])
    }
    pub fn decode(bytes: &[u8]) -> Result<Self, ProtoError> {
        let (mut msg, blobs) = decode_frame::<Self>(bytes)?;
        if !blobs.is_empty() {
            *msg.attachments()
                .ok_or(ProtoError::Invalid("unexpected attachments"))? = blobs;
        }
        Ok(msg)
    }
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
                ComputeResponse::CurationInspected(o) => Some(&mut o.blobs),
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

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PrepareCurationRequest {
    #[serde(default, with = "qsuite_eval::optional_display")]
    pub stock_anchor_start: Option<TradeDate>,
    #[serde(default, with = "qsuite_eval::optional_display")]
    pub stock_anchor_end: Option<TradeDate>,
    #[serde(default, with = "qsuite_eval::optional_display")]
    pub etf_anchor_start: Option<TradeDate>,
    #[serde(default, with = "qsuite_eval::optional_display")]
    pub etf_anchor_end: Option<TradeDate>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrepareCurationOutput {
    pub stock_cfg: EvalConfig,
    #[serde(with = "qsuite_eval::display_serde")]
    pub stock_start: TradeDate,
    #[serde(with = "qsuite_eval::display_serde")]
    pub stock_end: TradeDate,
    pub stock_fp_hash: String,
    pub stock_panel_scope: String,
    pub etf_cfg: EvalConfig,
    #[serde(with = "qsuite_eval::display_serde")]
    pub etf_start: TradeDate,
    #[serde(with = "qsuite_eval::display_serde")]
    pub etf_end: TradeDate,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CurateScreenBatch {
    pub fp_config_hash: String,
    pub threshold: f64,
    pub fp: FingerprintConfig,
    pub base_revision: u64,
    pub new_revision: u64,
    pub added_reps: Vec<WireCurationRep>,
    pub removed_rep_ids: Vec<i64>,
    pub candidates: Vec<WireCurationRep>,
    pub blobs: Vec<u8>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireCurationRep {
    pub factor_id: i64,
    pub fingerprint: WireFingerprint,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum CurateScreenOutput {
    NeedsFullSync,
    Screened { matches: Vec<Vec<CoarseMatchWire>> },
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CoarseMatchWire {
    pub id: i64,
    pub approx_abs_corr: f64,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CurateInspectBatch {
    pub eval: EvalConfig,
    pub fp: FingerprintConfig,
    pub warmup_days: usize,
    pub items: Vec<CurateInspectItem>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CurateInspectItem {
    pub factor_id: i64,
    pub expr_toml: String,
    pub forced: bool,
    pub shortcut: bool,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CurateInspectOutput {
    pub meta: ContextMeta,
    pub resolved_eval: EvalConfig,
    pub items: Vec<CurateInspectResult>,
    #[serde(skip)]
    pub blobs: Vec<u8>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CurateHealthVerdict {
    Keep,
    LowCoverage,
    DegenerateTies,
    UntradableFlicker,
    EmpiricalDeadwood,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CurateInspectResult {
    pub factor_id: i64,
    pub verdict: CurateHealthVerdict,
    pub coverage_ratio: f64,
    pub max_tie_ratio: f64,
    pub rank_autocorr_1d: Option<f64>,
    pub anchor_max_abs_ic: f64,
    pub fingerprint: Option<WireFingerprint>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrepareSeedEvalRequest {
    #[serde(with = "qsuite_eval::display_serde")]
    pub segment_start: TradeDate,
    #[serde(default, with = "qsuite_eval::optional_display")]
    pub segment_end: Option<TradeDate>,
    pub universe: UniverseSpec,
    #[serde(with = "qsuite_eval::display_serde")]
    pub benchmark: SecurityId,
    pub min_list_days: usize,
    pub neutralize: NeutralizeMode,
    pub exec_price: ExecPriceMode,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrepareSeedEvalOutput {
    pub eval: EvalConfig,
    #[serde(with = "qsuite_eval::display_serde")]
    pub resolved_end: TradeDate,
    pub eval_config_hash: String,
    pub fp_config_hash: String,
    pub panel_scope: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvalSeedBatch {
    pub eval: EvalConfig,
    pub warmup_days: usize,
    #[serde(default)]
    pub shared_exprs: Vec<String>,
    pub min_rank_ic_mean: f64,
    pub min_fitness: f64,
    #[serde(default)]
    pub min_ir: Option<f64>,
    #[serde(default)]
    pub max_two_sided_turnover: Option<f64>,
    #[serde(default)]
    pub min_positive_year_ratio: Option<f64>,
    pub auto_flip_sign: bool,
    pub items: Vec<EvalSeedItem>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvalSeedItem {
    pub factor_id: i64,
    pub expr_toml: String,
    pub flip_only: bool,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvalSeedOutput {
    pub panel_scope: String,
    pub items: Vec<EvalSeedResult>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvalSeedResult {
    pub factor_id: i64,
    pub signal_passed: bool,
    pub winner: Option<EvalSeedWinner>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvalSeedWinner {
    pub flipped: bool,
    pub expr_toml: String,
    pub fitness: f64,
    pub ir: f64,
    pub report: FactorEvalReport,
}
