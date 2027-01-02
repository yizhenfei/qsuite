use crate::{BlobRef, ProtoError, WireFingerprint, decode_frame, encode_frame};
pub use crate::{gate::*, memory::*, perf::*};
use qsuite_core::{SecurityId, TradeDate};
use qsuite_eval::{
    BatchPoolStats, EvalConfig, ExecPriceMode, FactorEvalReport, FingerprintConfig, NeutralizeMode,
    SignalHealthSummary, UniverseSpec,
};
pub use qsuite_factor_types::gru::GruBackendCapability;
use qsuite_factor_types::gru::{DevicePreference, GruFoldSummary, GruTrainConfig};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum WorkerKind {
    Local,
    Remote,
}
fn default_combine_slots() -> usize {
    1
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerHello {
    pub worker_id: String,
    pub session_id: String,
    pub memory_limit_mb: u64,
    pub capabilities: WorkerCapabilities,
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
    #[serde(default = "default_combine_slots")]
    pub combine_slots: usize,
    #[serde(default)]
    pub scratch_volume_id: Option<String>,
    #[serde(default)]
    pub scratch_total_bytes: u64,
    #[serde(default)]
    pub scratch_reserve_bytes: u64,
}
#[derive(Default, Debug, Clone, Serialize, Deserialize)]
pub struct WorkerTelemetry {
    pub session_id: String,
    pub report_seq: u64,
    #[serde(default)]
    pub request_running_ms: BTreeMap<u64, u64>,
    #[serde(default)]
    pub memory_waiters: Vec<u64>,
    pub effective_threads: usize,
    pub busy_threads: usize,
    pub inflight_chunks: usize,
    pub remaining_core_secs: f64,
    pub wait_reason: Option<String>,
    pub memory_used_mb: u64,
    pub memory_reserved_mb: u64,
    pub memory_safe_limit_mb: u64,
    pub memory_pressure: bool,
    pub cache_hits: u64,
    pub cache_requests: u64,
    pub field_cache_used_mb: u64,
    pub field_cache_blocks: usize,
    pub dedup_cache_used_mb: u64,
    pub dedup_cache_entries: usize,
    pub cas_disk_used_mb: u64,
    pub warm_scopes: Vec<String>,
    #[serde(default)]
    pub request_progress: BTreeMap<u64, f64>,
    #[serde(default)]
    pub cached_plugins: Vec<String>,
    #[serde(default)]
    pub plugin_cache_hits: u64,
    #[serde(default)]
    pub plugin_cache_loads: u64,
    #[serde(default)]
    pub plugin_cache_evictions: u64,
    #[serde(default)]
    pub plugin_cache_failures: u64,
    #[serde(default)]
    pub plugin_cache_handles: usize,
    #[serde(default)]
    pub plugin_cache_mapped_libraries: usize,
    #[serde(default)]
    pub reclaimable_cache_mb: u64,
    #[serde(default)]
    pub non_reclaimable_baseline_mb: u64,
    #[serde(default)]
    pub combine_slots_total: usize,
    #[serde(default)]
    pub combine_slots_used: usize,
    #[serde(default)]
    pub scratch_volume_id: Option<String>,
    #[serde(default)]
    pub scratch_total_bytes: u64,
    #[serde(default)]
    pub scratch_available_bytes: u64,
    #[serde(default)]
    pub scratch_reserved_bytes: u64,
    #[serde(default)]
    pub scratch_written_bytes: u64,
    #[serde(default)]
    pub scratch_reserve_bytes: u64,
    #[serde(default)]
    pub scratch_probe_ok: bool,
    #[serde(default)]
    pub cache_telemetry_v2: bool,
    #[serde(default)]
    pub field_cache_bytes: u64,
    #[serde(default)]
    pub dedup_cache_bytes: u64,
    #[serde(default)]
    pub curation_cache_bytes: u64,
    #[serde(default)]
    pub curation_cache_entries: usize,
    #[serde(default)]
    pub ephemeral_stash_bytes: u64,
    #[serde(default)]
    pub ephemeral_stash_entries: usize,
    #[serde(default)]
    pub market_cache_bytes: u64,
    #[serde(default)]
    pub market_cache_entries: usize,
    #[serde(default)]
    pub signal_cache_bytes: u64,
    #[serde(default)]
    pub signal_cache_entries: usize,
    #[serde(default)]
    pub total_cache_bytes: u64,
    #[serde(default)]
    pub reclaimable_cache_bytes: u64,
}
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ComputeDemandSpec {
    pub kind: ComputeKind,
    #[serde(default)]
    pub requires_lightgbm: bool,
    #[serde(default)]
    pub required_gru_backend: Option<GruBackendCapability>,
    #[serde(default)]
    pub required_target_abi: Option<WorkerTargetAbi>,
    #[serde(default)]
    pub min_memory_mb: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub feature_millis_per_unit: Option<u64>,
}

pub type ComputeDemandSpecKey = (
    ComputeKind,
    bool,
    Option<GruBackendCapability>,
    Option<WorkerTargetAbi>,
);

impl ComputeDemandSpec {
    pub fn for_kind(kind: ComputeKind) -> Self {
        Self {
            kind,
            requires_lightgbm: matches!(
                kind,
                ComputeKind::PrepareCombine
                    | ComputeKind::RunCombine
                    | ComputeKind::FinalizeCombine
                    | ComputeKind::EvalCombine
            ),
            required_gru_backend: None,
            required_target_abi: None,
            min_memory_mb: 0,
            feature_millis_per_unit: None,
        }
    }

    pub fn from_request(req: &ComputeRequest, min_memory_mb: u64) -> Self {
        use qsuite_factor_types::gru::DevicePreference;
        let required_gru_backend = match req {
            ComputeRequest::RunGruTrain(r) => match r.device_preference {
                DevicePreference::Cuda => Some(GruBackendCapability::Cuda),
                DevicePreference::Metal => Some(GruBackendCapability::Metal),
                DevicePreference::Cpu | DevicePreference::Auto => None,
            },
            ComputeRequest::RunGruShard(r) => match r.device_preference {
                DevicePreference::Cuda => Some(GruBackendCapability::Cuda),
                DevicePreference::Metal => Some(GruBackendCapability::Metal),
                DevicePreference::Cpu | DevicePreference::Auto => None,
            },
            _ => None,
        };
        let required_target_abi = match req {
            ComputeRequest::RunBacktest(r) => Some(r.plugin_target_abi.clone()),
            ComputeRequest::CompileStrategy(r) => Some(r.target_abi.clone()),
            _ => None,
        };
        let mut spec = Self {
            feature_millis_per_unit: None,
            kind: req.kind(),
            requires_lightgbm: req.requires_lightgbm(),
            required_gru_backend,
            required_target_abi,
            min_memory_mb,
        };
        let days = |start, end| crate::estimate_trading_days(start, end, None);
        let demand = match req {
            ComputeRequest::RunCombine(r) => {
                r.feature_demand(days(r.segment_start, r.segment_end), 5000)
            }
            ComputeRequest::RunGruTrain(r) => crate::FeatureDemand::gru(
                &r.gru_config,
                r.extra_factors.len(),
                &r.factor_set_slices,
                days(r.eval.start, r.eval.end),
                5000,
            ),
            ComputeRequest::EvalGru(r) => {
                crate::FeatureDemand::eval_gru(&r.task, days(r.eval.start, r.eval.end), 5000)
            }
            ComputeRequest::EvalCombine(r) => {
                r.feature_demand(days(r.segment_start, r.segment_end), 5000)
            }
            ComputeRequest::ExportFactorScores(r) => crate::FeatureDemand::source(
                &r.source,
                days(r.window_start, Some(r.window_end)),
                5000,
            ),
            ComputeRequest::EvalFactorCne5(r) => {
                crate::FeatureDemand::source(&r.source, days(r.eval.start, r.eval.end), 5000)
            }
            ComputeRequest::RunBacktest(r) => {
                r.mounted_factors
                    .iter()
                    .fold(crate::FeatureDemand::default(), |sum, f| {
                        sum.merge(crate::FeatureDemand::source(
                            &f.source,
                            days(r.start_date, r.end_date),
                            5000,
                        ))
                    })
            }
            _ => crate::FeatureDemand::default(),
        };
        if demand.core_millis > 0 {
            demand.apply(&mut spec, req.estimated_units());
        }
        spec
    }

    pub fn key(&self) -> ComputeDemandSpecKey {
        (
            self.kind,
            self.requires_lightgbm,
            self.required_gru_backend,
            self.required_target_abi.clone(),
        )
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ComputeErrorWire {
    pub kind: ErrorKind,
    pub message: String,
    pub cancelled: bool,
    #[serde(default)]
    pub retryable: bool,
}
impl From<ProtoError> for ComputeErrorWire {
    fn from(e: ProtoError) -> Self {
        let kind = match &e {
            ProtoError::Cancelled => ErrorKind::Cancelled,
            ProtoError::DrainingRejected => ErrorKind::DrainingRejected,
            ProtoError::CapabilityUnavailable(_) => ErrorKind::CapabilityUnavailable,
            ProtoError::AbiMismatch(_) => ErrorKind::AbiMismatch,
            ProtoError::PluginCacheMiss(_) => ErrorKind::PluginCacheMiss,
            ProtoError::InsufficientMemory(_) => ErrorKind::InsufficientMemory,
            ProtoError::ResourceBusy(_) => ErrorKind::ResourceBusy,
            ProtoError::ResourceLimitExceeded(_) => ErrorKind::ResourceLimitExceeded,
            ProtoError::InsufficientTemporaryDisk(_) => ErrorKind::InsufficientTemporaryDisk,
            ProtoError::ManifestMismatch(_) => ErrorKind::ManifestMismatch,
            ProtoError::UnreadableFingerprint(id) => ErrorKind::UnreadableFingerprint(*id),
            ProtoError::Storage(_)
            | ProtoError::Io(_)
            | ProtoError::Eval(qsuite_eval::EvalError::DataError(_)) => ErrorKind::Transient,
            _ => ErrorKind::DeterministicInput,
        };
        Self {
            kind,
            message: match e {
                ProtoError::Config(message)
                | ProtoError::Parse(message)
                | ProtoError::InsufficientMemory(message)
                | ProtoError::ResourceBusy(message)
                | ProtoError::ResourceLimitExceeded(message)
                | ProtoError::InsufficientTemporaryDisk(message)
                | ProtoError::CapabilityUnavailable(message)
                | ProtoError::AbiMismatch(message)
                | ProtoError::PluginCacheMiss(message)
                | ProtoError::ManifestMismatch(message) => message,
                _ => e.to_string(),
            },
            retryable: matches!(
                kind,
                ErrorKind::Transient
                    | ErrorKind::DrainingRejected
                    | ErrorKind::PluginCacheMiss
                    | ErrorKind::ResourceBusy
            ),
            cancelled: kind == ErrorKind::Cancelled,
        }
    }
}
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum ErrorKind {
    InsufficientMemory,
    ResourceBusy,
    ResourceLimitExceeded,
    InsufficientTemporaryDisk,
    ManifestMismatch,
    UnreadableFingerprint(i64),
    CapabilityUnavailable,
    AbiMismatch,
    PluginCacheMiss,
    DeterministicInput,
    DrainingRejected,
    Cancelled,
    Transient,
}
#[derive(Default, Debug, Clone, Copy, Serialize, Deserialize)]
pub struct ChunkExecStats {
    pub compute_core_secs: f64,
    pub is_cpu_time_exact: bool,
    pub completed_units: u64,
    pub data_fetch_ms: u64,
    pub memory_wait_ms: u64,
    pub queue_wait_ms: u64,
    /// Wall time from worker dequeue through execution, including fetch and admission waits.
    #[serde(default)]
    pub worker_elapsed_ms: u64,
    /// Maximum bytes concurrently reserved by this request's memory admission.
    #[serde(default)]
    pub peak_reserved_bytes: u64,
}
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
pub enum ComputeKind {
    PrepareGru,
    RunGruTrain,
    FinalizeGru,
    EvalGru,
    RankCorrelation,
    PrepareCombine,
    RunCombine,
    FinalizeCombine,
    EvalCombine,
    RunBacktest,
    ExportFactorScores,
    MarketStats,
    PortfolioCne5,
    PrepareCuration,
    CurateInspect,
    CurateScreen,
    PrepareSeedEval,
    EvalSeeds,
    ScreenTop5,
    ComputeFingerprints,
    EvalCandidates,
    EvalGpBatch,
    RefreshFingerprints,
    ExactDedup,
    FinalizeRound,
    EvalFactorCne5,
    EvalSingleFactor,
    CompileStrategy,
    EvalCryptoFactor,
    RunCryptoCombine,
    RunCryptoGru,
    RunCryptoBacktest,
    ScreenCne5,
}

pub use qsuite_backtest_types::{CompilerDiagnostic, WorkerTargetAbi, strategy_sdk_fingerprint};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerCapabilities {
    pub compute_kinds: Vec<ComputeKind>,
    #[serde(default)]
    pub gru_backend: GruBackendCapability,
    pub lightgbm_available: bool,
    #[serde(default)]
    pub target_abi: WorkerTargetAbi,
    #[serde(default)]
    pub supports_strategy_compile: bool,
    #[serde(default)]
    pub strategy_sdk_fingerprint: Option<String>,
}
impl WorkerCapabilities {
    pub fn probe(path: Option<&std::path::Path>) -> Self {
        Self {
            gru_backend: qsuite_gru::probe_gru_backend(),
            ..Self::new(qsuite_lgbm::LgbmLibrary::load(path).is_ok())
        }
    }
    pub fn new(lightgbm_available: bool) -> Self {
        use ComputeKind::*;
        let mut compute_kinds = vec![
            PrepareGru,
            RunGruTrain,
            FinalizeGru,
            EvalGru,
            RankCorrelation,
            PrepareCuration,
            CurateInspect,
            CurateScreen,
            PrepareSeedEval,
            EvalSeeds,
            ScreenTop5,
            ScreenCne5,
            ComputeFingerprints,
            EvalCandidates,
            EvalGpBatch,
            RefreshFingerprints,
            ExactDedup,
            FinalizeRound,
            EvalFactorCne5,
            EvalSingleFactor,
            EvalCryptoFactor,
            RunCryptoGru,
        ];
        if cfg!(feature = "backtest") {
            compute_kinds.push(RunBacktest);
            compute_kinds.push(ExportFactorScores);
            compute_kinds.push(MarketStats);
            compute_kinds.push(PortfolioCne5);
            compute_kinds.push(RunCryptoBacktest);
        }
        compute_kinds.extend([
            PrepareCombine,
            RunCombine,
            FinalizeCombine,
            EvalCombine,
            RunCryptoCombine,
        ]);
        Self {
            gru_backend: GruBackendCapability::Cpu,
            compute_kinds,
            lightgbm_available,
            target_abi: WorkerTargetAbi::current(),
            supports_strategy_compile: false,
            strategy_sdk_fingerprint: None,
        }
    }
    pub fn with_strategy_compile(mut self, enabled: bool) -> Self {
        self.supports_strategy_compile = enabled;
        self.compute_kinds
            .retain(|k| *k != ComputeKind::CompileStrategy);
        if enabled {
            self.compute_kinds.push(ComputeKind::CompileStrategy);
            self.strategy_sdk_fingerprint = Some(strategy_sdk_fingerprint());
        } else {
            self.strategy_sdk_fingerprint = None;
        }
        self
    }
    pub fn supports_ordered_item(&self, item: &crate::OrderedItemSpec) -> bool {
        self.compute_kinds.contains(&item.kind)
            && match item.required_gru_backend {
                Some(req_gpu) => self.gru_backend == req_gpu,
                None => true,
            }
            && match &item.required_target_abi {
                Some(abi) => self.target_abi == *abi,
                None => true,
            }
            && (!item.requires_lightgbm || self.lightgbm_available)
    }
    pub fn supports(&self, req: &ComputeRequest) -> bool {
        self.compute_kinds.contains(&req.kind())
            && match req {
                ComputeRequest::RunGruTrain(r) => match r.device_preference {
                    DevicePreference::Metal => self.gru_backend == GruBackendCapability::Metal,
                    DevicePreference::Cuda => self.gru_backend == GruBackendCapability::Cuda,
                    _ => true,
                },
                ComputeRequest::RunGruShard(r) => match r.device_preference {
                    DevicePreference::Metal => self.gru_backend == GruBackendCapability::Metal,
                    DevicePreference::Cuda => self.gru_backend == GruBackendCapability::Cuda,
                    _ => true,
                },
                ComputeRequest::RunCryptoGru(r) => match r.device_preference {
                    DevicePreference::Metal => self.gru_backend == GruBackendCapability::Metal,
                    DevicePreference::Cuda => self.gru_backend == GruBackendCapability::Cuda,
                    _ => true,
                },
                ComputeRequest::RunBacktest(r) => self.target_abi == r.plugin_target_abi,
                ComputeRequest::CompileStrategy(r) => {
                    self.supports_strategy_compile
                        && self.target_abi == r.target_abi
                        && self.strategy_sdk_fingerprint.as_deref()
                            == Some(r.sdk_fingerprint.as_str())
                }
                ComputeRequest::RunCryptoBacktest(r) => self.target_abi == r.plugin_target_abi,
                _ => true,
            }
            && (!req.requires_lightgbm() || self.lightgbm_available)
    }
}
impl ComputeRequest {
    pub fn is_crypto(&self) -> bool {
        matches!(
            self,
            Self::EvalCryptoFactor(_)
                | Self::RunCryptoCombine(_)
                | Self::RunCryptoGru(_)
                | Self::RunCryptoBacktest(_)
        )
    }
    pub fn kind(&self) -> ComputeKind {
        match self {
            Self::PrepareGru(_) => ComputeKind::PrepareGru,
            Self::RunGruTrain(_) | Self::RunGruShard(_) => ComputeKind::RunGruTrain,
            Self::FinalizeGru(_) => ComputeKind::FinalizeGru,
            Self::EvalGru(r)
                if matches!(
                    r.task,
                    GruEvalTask::CorrMatrix { .. } | GruEvalTask::CorrPairSpill { .. }
                ) =>
            {
                ComputeKind::RankCorrelation
            }
            Self::EvalFactorCne5(_) => ComputeKind::EvalFactorCne5,
            Self::EvalGru(_) => ComputeKind::EvalGru,
            Self::PrepareCombine(_) => ComputeKind::PrepareCombine,
            Self::RunCombine(_) | Self::RunCombineShard(_) => ComputeKind::RunCombine,
            Self::FinalizeCombine(_) => ComputeKind::FinalizeCombine,
            Self::EvalCombine(_) => ComputeKind::EvalCombine,
            Self::EvalSingleFactor(_) => ComputeKind::EvalSingleFactor,
            Self::RunBacktest(_) => ComputeKind::RunBacktest,
            Self::ExportFactorScores(_) => ComputeKind::ExportFactorScores,
            Self::ComputeMarketStats(_) => ComputeKind::MarketStats,
            Self::PortfolioCne5(_) => ComputeKind::PortfolioCne5,
            Self::PrepareCuration(_) => ComputeKind::PrepareCuration,
            Self::CurateInspect(_) => ComputeKind::CurateInspect,
            Self::CurateScreen(_) => ComputeKind::CurateScreen,
            Self::PrepareSeedEval(_) => ComputeKind::PrepareSeedEval,
            Self::EvalSeeds(_) => ComputeKind::EvalSeeds,
            Self::ScreenTop5(_) => ComputeKind::ScreenTop5,
            Self::ScreenCne5(_) => ComputeKind::ScreenCne5,
            Self::ComputeFingerprints(_) => ComputeKind::ComputeFingerprints,
            Self::EvalCandidates(_) => ComputeKind::EvalCandidates,
            Self::EvalGpBatch(_) => ComputeKind::EvalGpBatch,
            Self::RefreshFingerprints(_) => ComputeKind::RefreshFingerprints,
            Self::ExactDedup(_) => ComputeKind::ExactDedup,
            Self::FinalizeRound(_) => ComputeKind::FinalizeRound,
            Self::CompileStrategy(_) => ComputeKind::CompileStrategy,
            Self::EvalCryptoFactor(_) => ComputeKind::EvalCryptoFactor,
            Self::RunCryptoCombine(_) => ComputeKind::RunCryptoCombine,
            Self::RunCryptoGru(_) => ComputeKind::RunCryptoGru,
            Self::RunCryptoBacktest(_) => ComputeKind::RunCryptoBacktest,
        }
    }
    pub fn requires_lightgbm(&self) -> bool {
        use qsuite_factor_types::combine::CombineModelKind;
        match self {
            Self::PrepareCombine(r) | Self::RunCombine(r) => {
                !r.combine_config.is_linear()
                    || r.leg_sources
                        .iter()
                        .any(|leg| leg.source.requires_lightgbm())
            }
            Self::RunCombineShard(r) => !r.combine_config.is_linear(),
            Self::FinalizeCombine(r) => !r.combine_config.is_linear(),
            Self::RunCryptoCombine(r) => !r.combine_config.is_linear(),
            Self::EvalCombine(r) => {
                r.model_kind == CombineModelKind::Lgbm
                    || r.leg_sources
                        .iter()
                        .any(WireFactorSource::requires_lightgbm)
            }
            Self::EvalGru(r) => match &r.task {
                GruEvalTask::Screen { history, .. } => history.iter().any(
                    |(_, item)| matches!(item, GruReference::Source(s) if s.requires_lightgbm()),
                ),
                GruEvalTask::Fingerprints { sources: history }
                | GruEvalTask::Exact { history, .. } => {
                    history.iter().any(|(_, s)| s.requires_lightgbm())
                }
                GruEvalTask::CorrMatrix { queries, targets } => queries
                    .iter()
                    .chain(targets.iter())
                    .any(|(_, s)| s.requires_lightgbm()),
                _ => false,
            },
            Self::RunBacktest(b) => b
                .mounted_factors
                .iter()
                .any(|f| f.source.requires_lightgbm()),
            Self::EvalFactorCne5(r) => r.source.requires_lightgbm(),
            Self::ExportFactorScores(r) => r.source.requires_lightgbm(),
            _ => false,
        }
    }
    pub fn estimated_units(&self) -> usize {
        match self {
            Self::PortfolioCne5(b) => b.chunks.len().max(1),
            Self::CurateInspect(b) => b.items.len(),
            Self::EvalSeeds(b) => b.items.len(),
            Self::ScreenTop5(b) => b.items.len(),
            Self::ScreenCne5(b) => b.items.len(),
            Self::EvalCandidates(b) => b.items.len(),
            Self::EvalGpBatch(b) => b.items.len(),
            Self::ComputeFingerprints(b) | Self::RefreshFingerprints(b) => b.items.len(),
            Self::ExactDedup(b) => {
                b.intra_round_pairs.len()
                    + b.candidates
                        .iter()
                        .map(|c| c.historical_suspect_ids.len())
                        .sum::<usize>()
            }
            Self::CurateScreen(b) => {
                let n = b.candidates.len();
                let intra_pairs = if b.include_intra_candidates {
                    n.saturating_mul(n.saturating_sub(1)) / 2
                } else {
                    0
                };
                n.saturating_mul(b.representative_count.max(b.added_reps.len()))
                    .saturating_add(intra_pairs)
            }
            Self::PrepareCombine(_) | Self::FinalizeCombine(_) => 1,
            Self::RunCombineShard(b) => {
                let seeds = b
                    .combine_config
                    .ensemble_seeds
                    .as_ref()
                    .map_or(1, |s| s.len().max(1));
                b.fold_end
                    .saturating_sub(b.fold_start)
                    .max(1)
                    .saturating_mul(seeds)
            }
            Self::RunCombine(b) => {
                if b.combine_config.is_zero_param_linear() {
                    return 1;
                }
                let step = b.combine_config.retrain_every.max(1);
                let seeds = b
                    .combine_config
                    .ensemble_seeds
                    .as_ref()
                    .map_or(1, |s| s.len().max(1));
                b.segment_end
                    .map(|end| {
                        let days = ((end.as_naive_date() - b.segment_start.as_naive_date())
                            .num_days()
                            .max(0)
                            * 5
                            / 7) as usize;
                        days.div_ceil(step).max(1)
                    })
                    .unwrap_or(1)
                    .saturating_mul(seeds)
            }
            Self::PrepareGru(_) | Self::FinalizeGru(_) => 1,
            Self::RunGruShard(b) => b
                .fold_end
                .saturating_sub(b.fold_start)
                .max(1)
                .saturating_mul(b.gru_config.gru.seeds.len().max(1)),
            Self::RunGruTrain(b) => gru_training_units(&b.eval, &b.gru_config),
            Self::EvalCombine(b) => b.fold_count.unwrap_or(1).max(1),
            Self::EvalGru(b) => match &b.task {
                GruEvalTask::Prepare | GruEvalTask::CorrPairSpill { .. } => 1,
                GruEvalTask::Evaluate(_) => 1,
                GruEvalTask::Screen { history, .. } => history.len().max(1),
                GruEvalTask::Fingerprints { sources } => sources.len().max(1),
                GruEvalTask::Exact { history, .. } => history.len().max(1),
                GruEvalTask::CorrMatrix { queries, targets } => {
                    if targets.is_empty() {
                        let n = queries.len();
                        (n.saturating_mul(n.saturating_add(1)) / 2).max(1)
                    } else {
                        queries
                            .iter()
                            .flat_map(|(q_id, _)| {
                                targets.iter().filter(move |(t_id, _)| q_id != t_id)
                            })
                            .count()
                            .max(1)
                    }
                }
            },
            _ => 1,
        }
    }
}
pub fn gru_training_units(eval: &EvalConfig, config: &GruTrainConfig) -> usize {
    gru_training_units_with_latest(eval, config, None)
}

pub fn gru_training_units_with_latest(
    eval: &EvalConfig,
    config: &GruTrainConfig,
    latest: Option<TradeDate>,
) -> usize {
    let days = eval.end.or(latest).map_or(0, |end| {
        ((end.as_naive_date() - eval.start.as_naive_date())
            .num_days()
            .max(0)
            * 5
            / 7) as usize
    });
    days.div_ceil(config.retrain_every.max(1))
        .max(1)
        .saturating_mul(config.gru.seeds.len().max(1))
}

pub fn gru_train_cpu_threads(
    eval: &EvalConfig,
    config: &GruTrainConfig,
    pool_threads: usize,
) -> usize {
    let threads = pool_threads.max(1);
    if eval.end.is_some() {
        threads.min(gru_training_units(eval, config)).max(1)
    } else {
        threads
    }
}

pub fn gru_shard_cpu_threads(
    fold_start: usize,
    fold_end: usize,
    config: &GruTrainConfig,
    pool_threads: usize,
) -> usize {
    let max_useful = fold_end
        .saturating_sub(fold_start)
        .max(1)
        .saturating_mul(config.gru.seeds.len().max(1))
        .max(1);
    pool_threads.max(1).min(max_useful).max(1)
}

impl ComputeResponse {
    pub fn completed_units(&self, input_units: usize) -> u64 {
        match self {
            // Successful indivisible evaluations process all inputs. The report
            // omits the folds and Screened only returns matching history IDs.
            Self::CombineEvaluated(_) | Self::EvalGru(_) => input_units as u64,
            Self::RunGruTrain(b) => b
                .folds
                .iter()
                .map(|f| f.seeds.len().max(1))
                .sum::<usize>()
                .max(1) as u64,
            Self::GruShardCompleted(b) => b
                .folds
                .iter()
                .map(|f| f.seeds.len().max(1))
                .sum::<usize>()
                .max(1) as u64,
            Self::CombineCompleted(b) => b
                .report
                .folds
                .iter()
                .map(|f| f.member_best_iterations.len().max(1))
                .sum::<usize>()
                .max(1) as u64,
            Self::CombineShardCompleted(b) => b
                .folds
                .iter()
                .map(|f| f.member_best_iterations.len().max(1))
                .sum::<usize>()
                .max(1) as u64,
            Self::CryptoCombineCompleted(b) => b.folds.len().max(1) as u64,
            Self::CryptoGruCompleted(b) => b.folds.len().max(1) as u64,
            Self::BacktestCompleted(b) => b.run.equity_curve.len() as u64,
            Self::CurationInspected(b) => b.items.len() as u64,
            Self::SeedsEvaluated(b) => b.items.len() as u64,
            Self::Top5Screened(b) => b.items.len() as u64,
            Self::Cne5Screened(b) => b.items.len() as u64,
            Self::CandidatesEvaluated(b) => b.items.len() as u64,
            Self::GpBatchEvaluated(b) => b.items.len() as u64,
            Self::FingerprintsComputed(b) | Self::FingerprintsRefreshed(b) => {
                b.fingerprints.len() as u64
            }
            Self::DedupCompleted(b) => (b.dedup.history_pairs + b.intra_round_corrs.len()) as u64,
            Self::CurationScreened(CurateScreenOutput::Screened { comparisons, .. }) => {
                *comparisons
            }
            Self::CurationScreened(CurateScreenOutput::NeedsFullSync) => 0,
            _ => 1,
        }
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[expect(clippy::large_enum_variant)]
pub enum MasterToWorker {
    Request {
        req_id: u64,
        manifest_id: Option<String>,
        #[serde(default)]
        estimated_core_secs: Option<f64>,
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
    Response {
        req_id: u64,
        result: Result<ComputeResponse, ComputeErrorWire>,
        telemetry: WorkerTelemetry,
        stats: ChunkExecStats,
    },
    Progress {
        req_id: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        stage: Option<String>,
        done: usize,
        total: usize,
        line: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        fraction: Option<f64>,
    },
    Draining,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct KernelProgress {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stage: Option<String>,
    pub done: usize,
    pub total: usize,
    pub line: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fraction: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireCombineInputFactor {
    pub id: Option<i64>,
    pub name: String,
    pub expr_toml: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireFactorSetSlice {
    pub slice_seq: usize,
    pub effective_date: TradeDate,
    pub factor_ids: Vec<i64>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireCombineLeg {
    pub factor_id: i64,
    pub name: String,
    pub expr_hash: String,
    pub warmup_days: usize,
    pub source: WireFactorSource,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunCombineRequest {
    pub segment_start: TradeDate,
    #[serde(default)]
    pub segment_end: Option<TradeDate>,
    pub eval_template: EvalConfig,
    pub combine_config: qsuite_combine::CombineConfig,
    pub inputs: Vec<WireCombineInputFactor>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_inputs: Vec<WireCombineInputFactor>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub factor_set_slices: Vec<WireFactorSetSlice>,
    #[serde(default)]
    pub fold_index_offset: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub leg_sources: Vec<WireCombineLeg>,
    #[serde(skip)]
    pub blobs: Vec<u8>,
}
pub type PrepareCombineRequest = RunCombineRequest;
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrepareCombineOutput {
    pub panel_scope: String,
    pub resolved_start: TradeDate,
    pub resolved_end: TradeDate,
    pub obs_days: usize,
    pub total_folds: usize,
    pub securities_count: usize,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunCombineShardRequest {
    pub segment_start: TradeDate,
    #[serde(default)]
    pub segment_end: Option<TradeDate>,
    pub eval_template: EvalConfig,
    pub combine_config: qsuite_combine::CombineConfig,
    pub inputs: Vec<WireCombineInputFactor>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_inputs: Vec<WireCombineInputFactor>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub factor_set_slices: Vec<WireFactorSetSlice>,
    #[serde(default)]
    pub fold_index_offset: usize,
    pub fold_start: usize,
    pub fold_end: usize,
    pub total_folds: usize,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunCombineShardOutput {
    pub panel_scope: String,
    pub fold_start: usize,
    pub fold_end: usize,
    pub oos_row_start: usize,
    pub oos_row_end: usize,
    pub securities_count: usize,
    pub factors: Vec<qsuite_factor_types::combine::CombineFactorMeta>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_factors: Vec<qsuite_factor_types::combine::CombineFactorMeta>,
    pub folds: Vec<qsuite_factor_types::combine::FoldSummary>,
    pub fold_summaries: Vec<qsuite_factor_types::combine::LgbmFoldMeta>,
    pub per_fold_gain: Vec<Vec<f64>>,
    pub per_fold_split: Vec<Vec<f64>>,
    pub model_sha256: String,
    pub model_blob: BlobRef,
    pub signal_sha256: String,
    pub signal_blob: BlobRef,
    #[serde(skip)]
    pub blobs: Vec<u8>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireCombineShardPart {
    pub fold_start: usize,
    pub fold_end: usize,
    pub oos_row_start: usize,
    pub oos_row_end: usize,
    pub securities_count: usize,
    pub folds: Vec<qsuite_factor_types::combine::FoldSummary>,
    pub fold_summaries: Vec<qsuite_factor_types::combine::LgbmFoldMeta>,
    pub per_fold_gain: Vec<Vec<f64>>,
    pub per_fold_split: Vec<Vec<f64>>,
    pub model_sha256: String,
    pub model_blob: BlobRef,
    pub signal_sha256: String,
    pub signal_blob: BlobRef,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FinalizeCombineRequest {
    pub segment_start: TradeDate,
    #[serde(default)]
    pub segment_end: Option<TradeDate>,
    pub eval_template: EvalConfig,
    pub combine_config: qsuite_combine::CombineConfig,
    pub inputs: Vec<WireCombineInputFactor>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_inputs: Vec<WireCombineInputFactor>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub factor_set_slices: Vec<WireFactorSetSlice>,
    pub factors: Vec<qsuite_factor_types::combine::CombineFactorMeta>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_factors: Vec<qsuite_factor_types::combine::CombineFactorMeta>,
    pub shards: Vec<WireCombineShardPart>,
    #[serde(skip)]
    pub blobs: Vec<u8>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunCombineOutput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cne5: Option<Box<Cne5Attachment>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cne5_warning: Option<String>,
    pub panel_scope: String,
    pub report: qsuite_combine::CombineReport,
    pub fold_summaries: Vec<qsuite_factor_types::combine::LgbmFoldMeta>,
    pub model_sha256: String,
    pub model_blob: BlobRef,
    #[serde(skip)]
    pub blobs: Vec<u8>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvalCombineRequest {
    #[serde(default)]
    pub diagnose_cne5: bool,
    /// Scoped models are projected on their original all-stock grid before
    /// aligning to the host study's evaluation grid.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope_parent: Option<(SecurityId, i32)>,
    pub segment_start: TradeDate,
    #[serde(default)]
    pub segment_end: Option<TradeDate>,
    pub eval_template: EvalConfig,
    pub factor_expr_hash: String,
    #[serde(default)]
    pub model_kind: qsuite_factor_types::combine::CombineModelKind,
    pub preprocess: qsuite_combine::FeaturePreprocess,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sampling: Option<qsuite_combine::Sampling>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signal_ema_halflife: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub post_neutralize: Option<qsuite_factor_types::combine::PostNeutralizeConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub feature_neutralize: Option<qsuite_factor_types::combine::FeatureNeutralizeConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub winsor_clip_sigma: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ts_norm_window: Option<usize>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ts_zscore_col_indices: Vec<usize>,
    pub inputs: Vec<WireCombineInputFactor>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_inputs: Vec<WireCombineInputFactor>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub leg_sources: Vec<WireFactorSource>,
    pub fold_count: Option<usize>,
    pub model_sha256: String,
    pub model_blob: BlobRef,
    #[serde(skip)]
    pub blobs: Vec<u8>,
}
impl EvalCombineRequest {
    pub fn validate_projection(&self) -> Result<(), ProtoError> {
        if self
            .sampling
            .as_ref()
            .and_then(|s| s.scope_universe.as_ref())
            .is_some()
            != self.scope_parent.is_some()
            || self.scope_parent.is_some() && !self.leg_sources.is_empty()
            || self.preprocess == qsuite_combine::FeaturePreprocess::TsZscore
            || [self.signal_ema_halflife, self.winsor_clip_sigma]
                .into_iter()
                .any(|v| v.is_some_and(|x| !x.is_finite() || x <= 0.0))
            || invalid_feature(
                self.feature_neutralize.as_ref(),
                &self.eval_template.universe,
            )
            || self.post_neutralize.as_ref().is_some_and(|p| {
                p.validate_for_universe(&self.eval_template.universe)
                    .is_err()
            })
        {
            return Err(ProtoError::Invalid("invalid combine projection"));
        }
        for leg in &self.leg_sources {
            if leg.max_combine_depth().saturating_add(1)
                > qsuite_factor_types::combine::MAX_COMBINE_DEPTH
            {
                return Err(ProtoError::Invalid(
                    "meta-combine nesting depth exceeds MAX_COMBINE_DEPTH",
                ));
            }
            leg.validate_combine_projection()?;
        }
        Ok(())
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvalCombineOutput {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cne5: Option<Box<Cne5Attachment>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cne5_warning: Option<String>,
    #[serde(skip)]
    pub blobs: Vec<u8>,
    pub panel_scope: String,
    pub report: FactorEvalReport,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvalFactorCne5Request {
    pub source: WireFactorSource,
    pub eval: EvalConfig,
    pub market_manifest: String,
    pub ret_kind: qsuite_core::cne5::Cne5ReturnKind,
    pub unlocked_end: TradeDate,
    #[serde(skip)]
    pub blobs: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Cne5Output {
    pub start_date: TradeDate,
    pub end_date: TradeDate,
    pub summary: qsuite_factor_types::cne5::Cne5SignalSummary,
    pub eval_config_hash: String,
    pub cne5_spec_hash: String,
    #[serde(skip)]
    pub blobs: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Cne5Attachment {
    pub curve: BlobRef,
    pub sha256: String,
    pub output: Cne5Output,
}

impl Cne5Attachment {
    pub fn unpack(&self, blobs: &[u8]) -> Result<Cne5Output, ProtoError> {
        let bytes = self.curve.bytes(blobs)?;
        crate::verify_blob_sha256(bytes, &self.sha256)?;
        let days = qsuite_risk_cne5::codec::decode_daily(
            bytes,
            self.output.start_date,
            self.output.end_date,
        )
        .map_err(ProtoError::Parse)?;
        if days.len() != self.output.summary.valid_days {
            return Err(ProtoError::Invalid("CNE5 daily length mismatch"));
        }
        Ok(Cne5Output {
            blobs: bytes.to_vec(),
            ..self.output.clone()
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvalSingleFactorRequest {
    pub spec_toml: String,
    #[serde(default)]
    pub params: BTreeMap<String, String>,
    pub eval_config: EvalConfig,
    pub include_series: bool,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvalSingleFactorOutput {
    pub report: FactorEvalReport,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunGruTrainRequest {
    #[serde(default)]
    pub diagnose_cne5: bool,
    pub eval: EvalConfig,
    pub gru_config: GruTrainConfig,
    pub extra_factors: Vec<WireCombineInputFactor>,
    pub device_preference: DevicePreference,
    pub fingerprint: Option<FingerprintConfig>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub factor_set_slices: Vec<WireFactorSetSlice>,
    #[serde(default)]
    pub fold_index_offset: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunGruTrainResponse {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cne5: Option<Box<Cne5Attachment>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cne5_warning: Option<String>,
    pub report: FactorEvalReport,
    pub folds: Vec<GruFoldSummary>,
    pub oos_predicted_cells: usize,
    pub model_sha256: String,
    pub model_blob: BlobRef,
    pub fingerprint: Option<WireFingerprint>,
    #[serde(skip)]
    pub blobs: Vec<u8>,
}

pub type PrepareGruRequest = RunGruTrainRequest;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrepareGruOutput {
    pub total_folds: usize,
    pub obs_days: usize,
    pub securities_count: usize,
    pub feature_count: usize,
    pub spec_hash: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunGruShardRequest {
    pub eval: EvalConfig,
    pub gru_config: GruTrainConfig,
    pub extra_factors: Vec<WireCombineInputFactor>,
    pub device_preference: DevicePreference,
    pub fold_start: usize,
    pub fold_end: usize,
    pub total_folds: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub factor_set_slices: Vec<WireFactorSetSlice>,
    #[serde(default)]
    pub fold_index_offset: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunGruShardOutput {
    pub fold_start: usize,
    pub fold_end: usize,
    pub oos_row_start: usize,
    pub oos_row_end: usize,
    pub securities_count: usize,
    pub oos_predicted_cells: usize,
    pub spec_hash: String,
    pub folds: Vec<GruFoldSummary>,
    pub model_sha256: String,
    pub model_blob: BlobRef,
    pub signal_sha256: String,
    pub signal_blob: BlobRef,
    #[serde(skip)]
    pub blobs: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireGruShardPart {
    pub fold_start: usize,
    pub fold_end: usize,
    pub oos_row_start: usize,
    pub oos_row_end: usize,
    pub securities_count: usize,
    pub oos_predicted_cells: usize,
    pub folds: Vec<GruFoldSummary>,
    pub model_sha256: String,
    pub model_blob: BlobRef,
    pub signal_sha256: String,
    pub signal_blob: BlobRef,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FinalizeGruRequest {
    #[serde(default)]
    pub diagnose_cne5: bool,
    pub eval: EvalConfig,
    pub gru_config: GruTrainConfig,
    pub extra_factors: Vec<WireCombineInputFactor>,
    pub device_preference: DevicePreference,
    pub fingerprint: Option<FingerprintConfig>,
    pub shards: Vec<WireGruShardPart>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub factor_set_slices: Vec<WireFactorSetSlice>,
    #[serde(default)]
    pub fold_index_offset: usize,
    #[serde(skip)]
    pub blobs: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum GruReference {
    Cached(WireFingerprint),
    Source(Box<WireFactorSource>),
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SignedCorrPair {
    pub left_id: i64,
    pub right_id: i64,
    pub mean_rank_corr: Option<f64>,
    pub overlap_days: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum GruEvalTask {
    Prepare,
    Evaluate(Box<WireFactorSource>),
    /// Project archived sources on the requested evaluation grid in input order.
    Fingerprints {
        sources: Vec<(i64, WireFactorSource)>,
    },
    Screen {
        candidate: WireFingerprint,
        threshold: f64,
        history: Vec<(i64, GruReference)>,
    },
    Exact {
        candidate: Box<WireFactorSource>,
        history: Vec<(i64, WireFactorSource)>,
    },
    CorrPairSpill {
        left: (i64, String),
        right: (i64, String),
    },
    CorrMatrix {
        queries: Vec<(i64, WireFactorSource)>,
        targets: Vec<(i64, WireFactorSource)>,
    },
}

impl GruEvalTask {
    /// The GRU phase leases one core and completes before any pooled projections start.
    pub fn parallelism_limit(&self) -> Option<usize> {
        match self {
            Self::Prepare | Self::Evaluate(_) => Some(1),
            Self::Fingerprints { sources } => Some(
                sources
                    .iter()
                    .filter(|(_, source)| !source.has_gru())
                    .count()
                    .max(1),
            ),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvalGruRequest {
    pub eval: EvalConfig,
    pub fp: FingerprintConfig,
    pub task: GruEvalTask,
    #[serde(skip)]
    pub blobs: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum EvalGruResponse {
    Prepared {
        meta: ContextMeta,
        universe_avg: f64,
        resolved_end: TradeDate,
        data_latest_date: TradeDate,
        manifest_id: String,
    },
    Evaluated(Box<FactorEvalReport>),
    Fingerprints(ComputeFingerprintsOutput),
    Screened(Vec<i64>),
    Exact(Vec<(i64, f64)>),
    CorrPairs(Vec<SignedCorrPair>),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ComputeRequest {
    PrepareGru(PrepareGruRequest),
    RunGruTrain(RunGruTrainRequest),
    RunGruShard(RunGruShardRequest),
    FinalizeGru(FinalizeGruRequest),
    EvalGru(EvalGruRequest),
    PrepareCombine(PrepareCombineRequest),
    RunCombine(RunCombineRequest),
    RunCombineShard(RunCombineShardRequest),
    FinalizeCombine(FinalizeCombineRequest),
    EvalCombine(EvalCombineRequest),
    RunBacktest(Box<RunBacktestRequest>),
    ExportFactorScores(Box<ExportFactorScoresRequest>),
    ComputeMarketStats(Box<ComputeMarketStatsRequest>),
    PortfolioCne5(Box<PortfolioCne5Request>),
    PrepareCuration(PrepareCurationRequest),
    CurateInspect(CurateInspectBatch),
    CurateScreen(CurateScreenBatch),
    PrepareSeedEval(PrepareSeedEvalRequest),
    EvalSeeds(EvalSeedBatch),
    ScreenTop5(ScreenTop5Batch),
    ScreenCne5(ScreenCne5Batch),
    ComputeFingerprints(ComputeFingerprintsBatch),
    EvalCandidates(EvalCandidatesBatch),
    EvalGpBatch(EvalGpBatchRequest),
    RefreshFingerprints(RefreshFingerprintsBatch),
    ExactDedup(ExactDedupBatch),
    FinalizeRound(FinalizeRoundBatch),
    EvalFactorCne5(Box<EvalFactorCne5Request>),
    EvalSingleFactor(Box<EvalSingleFactorRequest>),
    CompileStrategy(Box<CompileStrategyRequest>),
    EvalCryptoFactor(Box<EvalCryptoFactorRequest>),
    RunCryptoCombine(Box<RunCryptoCombineRequest>),
    RunCryptoGru(Box<RunCryptoGruRequest>),
    RunCryptoBacktest(Box<RunCryptoBacktestRequest>),
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ComputeResponse {
    GruPrepared(PrepareGruOutput),
    RunGruTrain(Box<RunGruTrainResponse>),
    GruShardCompleted(Box<RunGruShardOutput>),
    EvalGru(Box<EvalGruResponse>),
    CombinePrepared(PrepareCombineOutput),
    CombineShardCompleted(Box<RunCombineShardOutput>),
    CombineCompleted(Box<RunCombineOutput>),
    CombineEvaluated(Box<EvalCombineOutput>),
    BacktestCompleted(Box<RunBacktestOutput>),
    FactorScoresExported(Box<ExportFactorScoresOutput>),
    MarketStatsComputed(Box<ComputeMarketStatsOutput>),
    PortfolioAttributed(Box<PortfolioCne5Output>),
    CurationPrepared(PrepareCurationOutput),
    CurationInspected(CurateInspectOutput),
    CurationScreened(CurateScreenOutput),
    SeedEvalPrepared(PrepareSeedEvalOutput),
    SeedsEvaluated(EvalSeedOutput),
    Top5Screened(ScreenTop5Output),
    Cne5Screened(ScreenCne5Output),
    FingerprintsComputed(ComputeFingerprintsOutput),
    CandidatesEvaluated(EvalCandidatesOutput),
    GpBatchEvaluated(EvalGpBatchOutput),
    FingerprintsRefreshed(RefreshFingerprintsOutput),
    DedupCompleted(ExactDedupOutput),
    RoundFinalized,
    FactorCne5(Box<Cne5Output>),
    SingleFactorEvaluated(Box<EvalSingleFactorOutput>),
    StrategyCompiled(Box<CompileStrategyOutput>),
    CryptoFactorEvaluated(Box<qsuite_factor_types::eval::TimeSeriesEvalReport>),
    CryptoCombineCompleted(Box<qsuite_factor_types::combine::TsCombineReport>),
    CryptoGruCompleted(Box<RunCryptoGruOutput>),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompileStrategyRequest {
    pub request_id: String,
    pub target_abi: WorkerTargetAbi,
    pub sdk_fingerprint: String,
    pub source_sha256: String,
    pub source_code: String,
    pub timeout_secs: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum CompileStrategyOutcome {
    Succeeded {
        plugin_sha256: String,
        plugin_blob: BlobRef,
        abi_version: u32,
        layout_hash: u64,
        meta_name: String,
        meta_version: String,
        meta_description: String,
        #[serde(default)]
        param_specs: Vec<qsuite_backtest_types::StrategyParamSpec>,
        diagnostics: Vec<CompilerDiagnostic>,
        compiler_output: String,
        duration_ms: u64,
    },
    Failed {
        diagnostics: Vec<CompilerDiagnostic>,
        compiler_output: String,
        duration_ms: u64,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompileStrategyOutput {
    pub request_id: String,
    pub target_abi: WorkerTargetAbi,
    pub sdk_fingerprint: String,
    pub source_sha256: String,
    pub outcome: CompileStrategyOutcome,
    #[serde(skip)]
    pub blobs: Vec<u8>,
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
pub struct EvalGpBatchRequest {
    pub eval: EvalConfig,
    pub fp: Option<FingerprintConfig>,
    pub warmup_days: usize,
    pub extra_fields: Vec<String>,
    pub subperiod_count: usize,
    pub min_coverage_ratio: f64,
    pub max_tie_ratio: f64,
    pub min_ic_periods: usize,
    pub min_rank_autocorr: f64,
    #[serde(default, skip_serializing_if = "StyleGateConfig::is_empty")]
    pub style_gate: StyleGateConfig,
    pub auto_flip_sign: bool,
    pub items: Vec<EvalGpBatchItem>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvalGpBatchItem {
    pub key_id: usize,
    pub expr_toml: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvalGpBatchItemResult {
    pub key_id: usize,
    pub metrics: Result<qsuite_factor_types::gp::GpFastMetrics, ComputeErrorWire>,
    pub fingerprint: Option<WireFingerprint>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvalGpBatchOutput {
    pub meta: ContextMeta,
    pub items: Vec<EvalGpBatchItemResult>,
    pub perf: DataEnginePerf,
    pub batch: EvalBatchPerf,
    #[serde(skip)]
    pub blobs: Vec<u8>,
}
impl EvalGpBatchOutput {
    /// Rejects non-finite floats before `serde_json` turns them into JSON `null`.
    pub fn validate_metrics(&self) -> Result<(), ProtoError> {
        for item in &self.items {
            if let Ok(m) = &item.metrics
                && ([m.coverage_ratio, m.max_tie_ratio, m.pos_subperiod_ratio]
                    .into_iter()
                    .any(|v| !v.is_finite())
                    || [
                        m.rank_ic_mean,
                        m.rank_ic_std,
                        m.rank_ic_ann_ir,
                        m.rank_autocorr_1d,
                    ]
                    .into_iter()
                    .flatten()
                    .any(|v| !v.is_finite()))
            {
                return Err(ProtoError::Invalid("non-finite GP fast metric"));
            }
        }
        Ok(())
    }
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
                payload: ComputeRequest::EvalFactorCne5(req),
                ..
            } => Some(&mut req.blobs),
            Self::Request {
                payload: ComputeRequest::EvalGru(req),
                ..
            } => Some(&mut req.blobs),
            Self::Request {
                payload: ComputeRequest::PortfolioCne5(req),
                ..
            } => Some(&mut req.blobs),
            Self::Request {
                payload: ComputeRequest::RunBacktest(req),
                ..
            } => Some(&mut req.blobs),
            Self::Request {
                payload: ComputeRequest::ExportFactorScores(req),
                ..
            } => Some(&mut req.blobs),
            Self::Request {
                payload: ComputeRequest::RunCryptoBacktest(req),
                ..
            } => Some(&mut req.blobs),
            Self::Request {
                payload: ComputeRequest::CurateScreen(batch),
                ..
            } => Some(&mut batch.blobs),
            Self::Request {
                payload: ComputeRequest::RunCombine(req),
                ..
            } => Some(&mut req.blobs),
            Self::Request {
                payload: ComputeRequest::EvalCombine(req),
                ..
            } => Some(&mut req.blobs),
            Self::Request {
                payload: ComputeRequest::FinalizeCombine(req),
                ..
            } => Some(&mut req.blobs),
            Self::Request {
                payload: ComputeRequest::FinalizeGru(req),
                ..
            } => Some(&mut req.blobs),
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
                ComputeResponse::FactorCne5(o) => Some(&mut o.blobs),
                ComputeResponse::CombineEvaluated(o) => Some(&mut o.blobs),
                ComputeResponse::RunGruTrain(o) => Some(&mut o.blobs),
                ComputeResponse::GruShardCompleted(o) => Some(&mut o.blobs),
                ComputeResponse::CombineShardCompleted(o) => Some(&mut o.blobs),
                ComputeResponse::CombineCompleted(o) => Some(&mut o.blobs),
                ComputeResponse::BacktestCompleted(out) => Some(&mut out.archive),
                ComputeResponse::FactorScoresExported(out) => Some(&mut out.payload),
                ComputeResponse::MarketStatsComputed(out) => Some(&mut out.payload),
                ComputeResponse::PortfolioAttributed(out) => Some(&mut out.pending),
                ComputeResponse::FingerprintsComputed(o)
                | ComputeResponse::FingerprintsRefreshed(o) => Some(&mut o.blobs),
                ComputeResponse::EvalGru(o) => match o.as_mut() {
                    EvalGruResponse::Fingerprints(out) => Some(&mut out.blobs),
                    _ => None,
                },
                ComputeResponse::SeedsEvaluated(o) => Some(&mut o.blobs),
                ComputeResponse::CurationInspected(o) => Some(&mut o.blobs),
                ComputeResponse::CandidatesEvaluated(o) => Some(&mut o.blobs),
                ComputeResponse::GpBatchEvaluated(o) => Some(&mut o.blobs),
                ComputeResponse::StrategyCompiled(o) => Some(&mut o.blobs),
                ComputeResponse::CryptoGruCompleted(o) => Some(&mut o.blobs),
                _ => None,
            }
        } else {
            None
        }
    }
    /// Replaces non-finite telemetry/progress floats so `serde_json` never emits `null` for plain `f64` fields.
    pub fn sanitize_non_finite_telemetry(&mut self) {
        let fix_telemetry = |t: &mut WorkerTelemetry| {
            if !t.remaining_core_secs.is_finite() || t.remaining_core_secs < 0.0 {
                t.remaining_core_secs = 0.0;
            }
            t.request_progress.retain(|_, v| v.is_finite());
        };
        match self {
            Self::Telemetry(t) => fix_telemetry(t),
            Self::Response {
                telemetry, stats, ..
            } => {
                fix_telemetry(telemetry);
                if !stats.compute_core_secs.is_finite() || stats.compute_core_secs < 0.0 {
                    stats.compute_core_secs = 0.0;
                }
            }
            Self::Progress { fraction, .. } => {
                *fraction = fraction.filter(|v| v.is_finite());
            }
            Self::Hello(_) | Self::Draining => {}
        }
    }
    pub fn encode(mut self) -> Result<Vec<u8>, ProtoError> {
        self.sanitize_non_finite_telemetry();
        if let Self::Response {
            result: Ok(response),
            ..
        } = &self
        {
            match response {
                ComputeResponse::GpBatchEvaluated(out) => out.validate_metrics()?,
                ComputeResponse::Top5Screened(out) => out.validate_metrics()?,
                ComputeResponse::Cne5Screened(out) => out.validate_metrics()?,
                _ => {}
            }
        }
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

/// Best-effort extraction of `req_id` from a `WorkerToMaster::Response` frame that failed full decode.
pub fn peek_worker_response_req_id(bytes: &[u8]) -> Option<u64> {
    #[derive(Deserialize)]
    struct Envelope {
        #[serde(rename = "Response")]
        response: Option<RespHeader>,
    }
    #[derive(Deserialize)]
    struct RespHeader {
        req_id: u64,
    }
    decode_frame::<Envelope>(bytes)
        .ok()
        .and_then(|(env, _)| env.response.map(|r| r.req_id))
}

fn default_cn_a_market() -> qsuite_core::MarketDomain {
    qsuite_core::MarketDomain::CnA
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrepareCurationRequest {
    #[serde(default = "default_cn_a_market")]
    pub market: qsuite_core::MarketDomain,
    #[serde(default)]
    pub anchor_config: qsuite_factor_types::CurationAnchorConfig,
}
impl Default for PrepareCurationRequest {
    fn default() -> Self {
        Self {
            market: qsuite_core::MarketDomain::CnA,
            anchor_config: qsuite_factor_types::CurationAnchorConfig::default(),
        }
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PreparedCurationAxis {
    pub cfg: EvalConfig,
    pub start: TradeDate,
    pub end: TradeDate,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fp_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub panel_scope: Option<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrepareCurationOutput {
    #[serde(default = "default_cn_a_market")]
    pub market: qsuite_core::MarketDomain,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stock: Option<PreparedCurationAxis>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub etf: Option<PreparedCurationAxis>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub crypto_window: Option<qsuite_factor_types::CurationAnchorWindow>,
}
fn default_true() -> bool {
    true
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ScreenScope {
    Bucket,
    Frame,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CurateScreenBatch {
    #[serde(default)]
    pub bucket_key: Option<String>,
    #[serde(default = "default_true")]
    pub include_intra_candidates: bool,
    #[serde(default)]
    pub signed: bool,
    pub scope: ScreenScope,
    pub fp_config_hash: String,
    pub threshold: f64,
    pub fp: FingerprintConfig,
    pub base_revision: u64,
    pub new_revision: u64,
    pub representative_count: usize,
    pub added_reps: Vec<WireCurationRep>,
    pub removed_rep_ids: Vec<i64>,
    pub candidates: Vec<WireCurationRep>,
    #[serde(skip)]
    pub blobs: Vec<u8>,
}
impl CurateScreenBatch {
    /// Compressed attachments coexist with the decoded fingerprints and their
    /// comparison workspace. Use the same admission charge on both peers.
    pub fn private_memory_bytes(&self) -> Result<u64, ProtoError> {
        Ok(self
            .blobs
            .len()
            .max(self.expanded_bytes()?)
            .saturating_mul(2) as u64)
    }

    pub fn expanded_bytes(&self) -> Result<usize, ProtoError> {
        self.added_reps
            .iter()
            .chain(&self.candidates)
            .try_fold(0usize, |total, rep| {
                total
                    .checked_add(rep.fingerprint.expanded_len()?)
                    .filter(|&bytes| bytes <= crate::MAX_MESSAGE_BYTES)
                    .ok_or(ProtoError::TooLarge)
            })
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireCurationRep {
    pub factor_id: i64,
    pub fingerprint: WireFingerprint,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum CurateScreenOutput {
    NeedsFullSync,
    Screened {
        comparisons: u64,
        matches: Vec<Vec<CoarseMatchWire>>,
    },
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CoarseMatchWire {
    pub id: i64,
    pub approx_abs_corr: f64,
    #[serde(default)]
    pub approx_corr: f64,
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
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CurateInspectResult {
    pub factor_id: i64,
    pub verdict: CurateHealthVerdict,
    #[serde(default)]
    pub sparse_input_exempt: bool,
    pub coverage_ratio: f64,
    pub max_tie_ratio: f64,
    pub rank_autocorr_1d: Option<f64>,
    pub fingerprint: Option<WireFingerprint>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrepareSeedEvalRequest {
    pub segment_start: TradeDate,
    #[serde(default)]
    pub segment_end: Option<TradeDate>,
    pub universe: UniverseSpec,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope_universe: Option<SecurityId>,
    pub benchmark: SecurityId,
    pub min_list_days: usize,
    pub neutralize: NeutralizeMode,
    pub exec_price: ExecPriceMode,
    #[serde(default)]
    pub fee_bps: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub custom_head: Option<qsuite_factor_types::eval::HeadEvalSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub periods_per_year: Option<f64>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrepareSeedEvalOutput {
    pub eval: EvalConfig,
    pub resolved_end: TradeDate,
    pub eval_config_hash: String,
    pub fp_config_hash: String,
    pub panel_scope: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub calendar_dates: Vec<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvalSeedBatch {
    pub fp: FingerprintConfig,
    pub eval: EvalConfig,
    pub warmup_days: usize,
    /// Release daily and IC series after computing the full report.
    pub omit_series: bool,
    pub items: Vec<EvalSeedItem>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvalSeedItem {
    pub factor_id: i64,
    pub expr_toml: String,
    pub need_eval: bool,
    pub need_fingerprint: bool,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvalSeedOutput {
    pub panel_scope: String,
    pub items: Vec<EvalSeedResult>,
    pub meta: ContextMeta,
    #[serde(skip)]
    pub blobs: Vec<u8>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvalSeedResult {
    pub factor_id: i64,
    pub report: Option<FactorEvalReport>,
    pub fingerprint: Option<WireFingerprint>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScreenTop5Batch {
    pub eval: EvalConfig,
    pub warmup_days: usize,
    pub horizon: usize,
    pub items: Vec<(i64, String)>,
}
impl ScreenTop5Batch {
    pub fn validate(&self) -> Result<(), ProtoError> {
        if !matches!(self.horizon, 1 | 5 | 10 | 20) {
            return Err(ProtoError::Invalid("invalid Top 5% horizon"));
        }
        if !valid_screen_inputs(&self.items) {
            return Err(ProtoError::Invalid("invalid or duplicate Top 5% input"));
        }
        Ok(())
    }
}

fn valid_screen_inputs(items: &[(i64, String)]) -> bool {
    let mut ids = std::collections::HashSet::with_capacity(items.len());
    !items.is_empty()
        && items
            .iter()
            .all(|(id, expr)| *id > 0 && !expr.trim().is_empty() && ids.insert(*id))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScreenCne5Batch {
    pub eval: EvalConfig,
    pub warmup_days: usize,
    pub ret_kind: qsuite_core::cne5::Cne5ReturnKind,
    pub items: Vec<(i64, String)>,
}
impl ScreenCne5Batch {
    /// Bound the number of materialized signal matrices per worker.
    pub const MAX_ITEMS: usize = 16;

    pub fn private_memory_bytes(
        &self,
        days: u64,
        securities: u64,
        exposure_bytes: u64,
        items: usize,
    ) -> u64 {
        // Signal matrices, workspace for the expression being evaluated,
        // then a single annual exposure partition and its decoder.
        let matrices = items.min(Self::MAX_ITEMS) as u64 + 4;
        days.saturating_add(self.warmup_days as u64)
            .saturating_add(1)
            .saturating_mul(securities)
            .saturating_mul(8 * matrices)
            .saturating_add(exposure_bytes.max(264 << 20))
    }

    /// Return the bounded window end used for the diagnostic snapshot.
    pub fn validate(&self) -> Result<TradeDate, ProtoError> {
        let end = self
            .eval
            .end
            .ok_or(ProtoError::Invalid("missing CNE5 screen end date"))?;
        if end < self.eval.start
            || self.eval.universe == UniverseSpec::AllEtf
            || !self.eval.param_overrides.is_empty()
            || !valid_screen_inputs(&self.items)
        {
            return Err(ProtoError::Invalid("invalid CNE5 screen window or inputs"));
        }
        Ok(end)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScreenCne5Output {
    pub eval_config_hash: String,
    pub ret_kind: qsuite_core::cne5::Cne5ReturnKind,
    pub cne5_spec_hash: String,
    pub items: Vec<(i64, String, qsuite_factor_types::cne5::Cne5Metrics)>,
}
impl ScreenCne5Output {
    pub fn validate_metrics(&self) -> Result<(), ProtoError> {
        if self.items.iter().any(|(_, _, m)| {
            [
                m.r2_total_mean,
                m.r2_style_mean,
                m.pure_rank_ic_ann_ir_5d,
                m.ic_retention_5d,
            ]
            .into_iter()
            .flatten()
            .any(|v| !v.is_finite())
        }) {
            return Err(ProtoError::Invalid("non-finite CNE5 metric"));
        }
        Ok(())
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScreenTop5Output {
    pub eval_config_hash: String,
    pub horizon: usize,
    pub items: Vec<qsuite_factor_types::eval::Top5Screen>,
}
impl ScreenTop5Output {
    // Reject non-finite values before JSON turns them into missing observations.
    pub fn validate_metrics(&self) -> Result<(), ProtoError> {
        if self.items.iter().any(|item| {
            [item.ann_excess, item.ir, item.one_sided_turnover]
                .into_iter()
                .flatten()
                .any(|v| !v.is_finite())
        }) {
            return Err(ProtoError::Invalid("non-finite Top 5% metric"));
        }
        Ok(())
    }
}

use qsuite_factor_types::combine::FeaturePreprocess;
use rust_decimal::Decimal;
#[derive(Debug, Clone, Serialize, Deserialize)]
#[allow(clippy::large_enum_variant)]
pub enum WireFactorSource {
    Expr {
        expr_toml: String,
    },
    Gru {
        spec_hash: String,
        train_universe: UniverseSpec,
        train_benchmark: SecurityId,
        train_min_list_days: i32,
        gru_config: GruTrainConfig,
        extra_factors: Vec<WireCombineInputFactor>,
        model_sha256: String,
        model_blob: BlobRef,
    },
    Combine {
        #[serde(default)]
        model_kind: qsuite_factor_types::combine::CombineModelKind,
        preprocess: FeaturePreprocess,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        sampling: Option<qsuite_combine::Sampling>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        signal_ema_halflife: Option<f64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        post_neutralize: Option<qsuite_factor_types::combine::PostNeutralizeConfig>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        feature_neutralize: Option<qsuite_factor_types::combine::FeatureNeutralizeConfig>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        winsor_clip_sigma: Option<f64>,
        train_universe: UniverseSpec,
        train_benchmark: SecurityId,
        train_min_list_days: i32,
        input_exprs: Vec<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        extra_exprs: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ts_norm_window: Option<usize>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        ts_zscore_col_indices: Vec<usize>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        leg_sources: Vec<WireFactorSource>,
        model_sha256: String,
        model_blob: BlobRef,
    },
}
pub(crate) fn invalid_feature(
    config: Option<&qsuite_factor_types::combine::FeatureNeutralizeConfig>,
    universe: &UniverseSpec,
) -> bool {
    config.is_some_and(|c| c.validate_universe(&universe.to_string()).is_err())
}

pub(crate) fn feed_feature_identity(
    h: &mut sha2::Sha256,
    config: Option<&qsuite_factor_types::combine::FeatureNeutralizeConfig>,
) {
    use sha2::Digest;
    if let Some(c) = config {
        let extension =
            serde_json::to_vec(&(qsuite_factor_types::combine::FEATURE_NEUTRALIZE_VERSION, c))
                .expect("feature_neutralize config");
        h.update((extension.len() as u64).to_le_bytes());
        h.update(extension);
    }
}

fn check_archived_scope(scope: &str, train: &UniverseSpec) -> Result<(), ProtoError> {
    if matches!(train, UniverseSpec::Index(id) if id.to_string() == scope) {
        Ok(())
    } else {
        Err(ProtoError::Invalid(
            "inconsistent scope_universe and train_universe",
        ))
    }
}

impl WireFactorSource {
    pub fn max_combine_depth(&self) -> usize {
        match self {
            Self::Expr { .. } | Self::Gru { .. } => 0,
            Self::Combine { leg_sources, .. } => {
                if leg_sources.is_empty() {
                    0
                } else {
                    1 + leg_sources
                        .iter()
                        .map(Self::max_combine_depth)
                        .max()
                        .unwrap_or(0)
                }
            }
        }
    }

    pub fn requires_lightgbm(&self) -> bool {
        match self {
            Self::Expr { .. } | Self::Gru { .. } => false,
            Self::Combine {
                model_kind,
                leg_sources,
                ..
            } => {
                *model_kind == qsuite_factor_types::combine::CombineModelKind::Lgbm
                    || leg_sources.iter().any(Self::requires_lightgbm)
            }
        }
    }

    pub fn has_gru(&self) -> bool {
        match self {
            Self::Gru { .. } => true,
            Self::Expr { .. } => false,
            Self::Combine { leg_sources, .. } => leg_sources.iter().any(Self::has_gru),
        }
    }

    pub fn collect_model_blobs(&self, out: &mut impl FnMut(&str, BlobRef)) {
        match self {
            Self::Expr { .. } => {}
            Self::Gru {
                model_sha256,
                model_blob,
                ..
            } => out(model_sha256, *model_blob),
            Self::Combine {
                leg_sources,
                model_sha256,
                model_blob,
                ..
            } => {
                out(model_sha256, *model_blob);
                for leg in leg_sources {
                    leg.collect_model_blobs(out);
                }
            }
        }
    }

    pub fn rebase_blobs(
        &self,
        src_blobs: &[u8],
        dst_blobs: &mut Vec<u8>,
        dst_index: &mut std::collections::HashMap<String, BlobRef>,
    ) -> Result<Self, ProtoError> {
        match self {
            Self::Expr { expr_toml } => Ok(Self::Expr {
                expr_toml: expr_toml.clone(),
            }),
            Self::Gru {
                spec_hash,
                train_universe,
                train_benchmark,
                train_min_list_days,
                gru_config,
                extra_factors,
                model_sha256,
                model_blob,
            } => {
                let bytes = model_blob.bytes(src_blobs)?;
                let new_ref = crate::attach_dedup_blob(dst_blobs, dst_index, model_sha256, bytes)?;
                Ok(Self::Gru {
                    spec_hash: spec_hash.clone(),
                    train_universe: train_universe.clone(),
                    train_benchmark: *train_benchmark,
                    train_min_list_days: *train_min_list_days,
                    gru_config: gru_config.clone(),
                    extra_factors: extra_factors.clone(),
                    model_sha256: model_sha256.clone(),
                    model_blob: new_ref,
                })
            }
            Self::Combine {
                model_kind,
                preprocess,
                sampling,
                signal_ema_halflife,
                post_neutralize,
                feature_neutralize,
                winsor_clip_sigma,
                train_universe,
                train_benchmark,
                train_min_list_days,
                input_exprs,
                extra_exprs,
                ts_norm_window,
                ts_zscore_col_indices,
                leg_sources,
                model_sha256,
                model_blob,
            } => {
                let rebased_legs = leg_sources
                    .iter()
                    .map(|leg| leg.rebase_blobs(src_blobs, dst_blobs, dst_index))
                    .collect::<Result<Vec<_>, _>>()?;
                let bytes = model_blob.bytes(src_blobs)?;
                let new_ref = crate::attach_dedup_blob(dst_blobs, dst_index, model_sha256, bytes)?;
                Ok(Self::Combine {
                    model_kind: *model_kind,
                    preprocess: *preprocess,
                    sampling: sampling.clone(),
                    signal_ema_halflife: *signal_ema_halflife,
                    post_neutralize: post_neutralize.clone(),
                    feature_neutralize: feature_neutralize.clone(),
                    winsor_clip_sigma: *winsor_clip_sigma,
                    train_universe: train_universe.clone(),
                    train_benchmark: *train_benchmark,
                    train_min_list_days: *train_min_list_days,
                    input_exprs: input_exprs.clone(),
                    extra_exprs: extra_exprs.clone(),
                    ts_norm_window: *ts_norm_window,
                    ts_zscore_col_indices: ts_zscore_col_indices.clone(),
                    leg_sources: rebased_legs,
                    model_sha256: model_sha256.clone(),
                    model_blob: new_ref,
                })
            }
        }
    }

    pub fn verify_attachments(&self, blobs: &[u8]) -> Result<(), ProtoError> {
        self.verify_attachments_depth(blobs, 0)
    }

    fn verify_attachments_depth(&self, blobs: &[u8], depth: usize) -> Result<(), ProtoError> {
        if depth > qsuite_factor_types::combine::MAX_COMBINE_DEPTH {
            return Err(ProtoError::Invalid(
                "meta-combine nesting depth exceeds MAX_COMBINE_DEPTH",
            ));
        }
        match self {
            Self::Expr { .. } => Ok(()),
            Self::Gru {
                model_sha256,
                model_blob,
                ..
            } => {
                let bytes = model_blob.bytes(blobs)?;
                crate::verify_blob_sha256(bytes, model_sha256)
            }
            Self::Combine {
                leg_sources,
                model_sha256,
                model_blob,
                ..
            } => {
                let bytes = model_blob.bytes(blobs)?;
                crate::verify_blob_sha256(bytes, model_sha256)?;
                for leg in leg_sources {
                    leg.verify_attachments_depth(blobs, depth + 1)?;
                }
                Ok(())
            }
        }
    }

    pub fn validate_combine_projection(&self) -> Result<(), ProtoError> {
        if self.max_combine_depth() > qsuite_factor_types::combine::MAX_COMBINE_DEPTH {
            return Err(ProtoError::Invalid(
                "meta-combine nesting depth exceeds MAX_COMBINE_DEPTH",
            ));
        }
        match self {
            Self::Combine {
                sampling,
                train_universe,
                ..
            } => {
                if let Some(scope) = sampling.as_ref().and_then(|s| s.scope_universe.as_deref()) {
                    check_archived_scope(scope, train_universe)?;
                }
            }
            Self::Gru {
                gru_config,
                train_universe,
                ..
            } => {
                if invalid_feature(gru_config.feature_neutralize.as_ref(), train_universe) {
                    return Err(ProtoError::Invalid("invalid GRU feature_neutralize"));
                }
                if let Some(scope) = gru_config.scope_universe.as_deref() {
                    check_archived_scope(scope, train_universe)?;
                }
            }
            Self::Expr { .. } => {}
        }
        if let Self::Combine {
            preprocess,
            signal_ema_halflife,
            post_neutralize,
            feature_neutralize,
            winsor_clip_sigma,
            train_universe,
            leg_sources,
            ..
        } = self
        {
            if *preprocess == FeaturePreprocess::TsZscore
                || [signal_ema_halflife, winsor_clip_sigma]
                    .into_iter()
                    .any(|v| v.is_some_and(|x| !x.is_finite() || x <= 0.0))
                || invalid_feature(feature_neutralize.as_ref(), train_universe)
                || post_neutralize
                    .as_ref()
                    .is_some_and(|p| p.validate_for_universe(train_universe).is_err())
            {
                return Err(ProtoError::Invalid("invalid combine projection"));
            }
            for leg in leg_sources {
                leg.validate_combine_projection()?;
            }
        }
        Ok(())
    }

    pub fn feed_identity(
        &self,
        h: &mut sha2::Sha256,
        study_universe: &UniverseSpec,
        study_benchmark: Option<SecurityId>,
        study_min_list_days: i32,
    ) {
        use sha2::Digest;
        let feed = |h: &mut sha2::Sha256, bytes: &[u8]| {
            h.update((bytes.len() as u64).to_le_bytes());
            h.update(bytes);
        };
        match self {
            Self::Expr { expr_toml } => {
                feed(h, b"expr");
                feed(h, expr_toml.as_bytes());
                feed(
                    h,
                    serde_json::to_string(study_universe)
                        .unwrap_or_default()
                        .as_bytes(),
                );
                feed(
                    h,
                    study_benchmark
                        .map(|b| b.to_string())
                        .unwrap_or_default()
                        .as_bytes(),
                );
                feed(h, &study_min_list_days.to_le_bytes());
            }
            Self::Combine {
                model_kind,
                preprocess,
                sampling,
                signal_ema_halflife,
                post_neutralize,
                feature_neutralize,
                winsor_clip_sigma,
                train_universe,
                train_benchmark,
                train_min_list_days,
                input_exprs,
                extra_exprs,
                ts_norm_window,
                ts_zscore_col_indices,
                leg_sources,
                model_sha256,
                ..
            } => {
                feed(h, b"combine");
                feed(h, model_kind.to_string().as_bytes());
                feed(
                    h,
                    serde_json::to_string(preprocess)
                        .unwrap_or_default()
                        .as_bytes(),
                );
                feed(
                    h,
                    serde_json::to_string(sampling)
                        .unwrap_or_default()
                        .as_bytes(),
                );
                feed(
                    h,
                    &signal_ema_halflife
                        .map(f64::to_bits)
                        .unwrap_or(u64::MAX)
                        .to_le_bytes(),
                );
                feed(
                    h,
                    &winsor_clip_sigma
                        .map(f64::to_bits)
                        .unwrap_or(u64::MAX)
                        .to_le_bytes(),
                );
                feed_feature_identity(h, feature_neutralize.as_ref());
                if let Some(pn) = post_neutralize {
                    feed(h, b"post_neutralize");
                    feed(h, pn.style.to_string().as_bytes());
                    feed(h, &(pn.lookback_days as u64).to_le_bytes());
                    feed(h, &pn.strength.to_bits().to_le_bytes());
                    feed(h, pn.controls.to_string().as_bytes());
                }
                feed(
                    h,
                    serde_json::to_string(train_universe)
                        .unwrap_or_default()
                        .as_bytes(),
                );
                feed(h, train_benchmark.to_string().as_bytes());
                feed(h, &train_min_list_days.to_le_bytes());
                for e in input_exprs {
                    feed(h, e.as_bytes());
                }
                if !extra_exprs.is_empty() {
                    feed(h, b"extra");
                    h.update((extra_exprs.len() as u64).to_le_bytes());
                    for e in extra_exprs {
                        feed(h, e.as_bytes());
                    }
                }
                if !ts_zscore_col_indices.is_empty() {
                    feed(h, b"ts_zscore");
                    h.update((ts_norm_window.unwrap_or(0) as u64).to_le_bytes());
                    h.update((ts_zscore_col_indices.len() as u64).to_le_bytes());
                    for &idx in ts_zscore_col_indices {
                        h.update((idx as u64).to_le_bytes());
                    }
                }
                if !leg_sources.is_empty() {
                    feed(h, b"leg_sources");
                    h.update((leg_sources.len() as u64).to_le_bytes());
                    for leg in leg_sources {
                        leg.feed_identity(
                            h,
                            train_universe,
                            Some(*train_benchmark),
                            *train_min_list_days,
                        );
                    }
                }
                feed(h, model_sha256.to_ascii_lowercase().as_bytes());
            }
            Self::Gru {
                spec_hash,
                train_universe,
                train_benchmark,
                train_min_list_days,
                gru_config,
                extra_factors,
                model_sha256,
                ..
            } => {
                feed(h, b"gru");
                feed_feature_identity(h, gru_config.feature_neutralize.as_ref());
                feed(h, spec_hash.as_bytes());
                feed(
                    h,
                    serde_json::to_string(train_universe)
                        .unwrap_or_default()
                        .as_bytes(),
                );
                feed(h, train_benchmark.to_string().as_bytes());
                feed(h, &train_min_list_days.to_le_bytes());
                feed(
                    h,
                    serde_json::to_string(gru_config)
                        .unwrap_or_default()
                        .as_bytes(),
                );
                for f in extra_factors {
                    feed(h, &f.id.unwrap_or(-1).to_le_bytes());
                    feed(h, f.expr_toml.as_bytes());
                }
                feed(h, model_sha256.to_ascii_lowercase().as_bytes());
            }
        }
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireBacktestFactor {
    pub slots: Vec<String>,
    pub source: WireFactorSource,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunBacktestRequest {
    pub plugin_sha256: String,
    #[serde(default)]
    pub plugin_target_abi: WorkerTargetAbi,
    #[serde(default)]
    pub plugin_blob: Option<BlobRef>,
    #[serde(skip)]
    pub blobs: Vec<u8>,
    pub start_date: TradeDate,
    pub end_date: Option<TradeDate>,
    pub lookback_days: usize,
    pub study_universe: UniverseSpec,
    pub study_benchmark: Option<SecurityId>,
    pub study_min_list_days: i32,
    pub benchmark: Option<SecurityId>,
    pub stamp_duty: String,
    pub dividend_tax: String,
    pub initial_cash: Decimal,
    #[serde(default)]
    pub subportfolios: Vec<qsuite_backtest_types::SubPortfolioConfig>,
    #[serde(default = "default_future_margin_rate")]
    pub future_margin_rate: Decimal,
    #[serde(default = "default_future_maintenance_margin_rate")]
    pub future_maintenance_margin_rate: Decimal,
    #[serde(default = "default_future_open_commission_rate")]
    pub future_open_commission_rate: Decimal,
    #[serde(default = "default_future_close_yesterday_commission_rate")]
    pub future_close_yesterday_commission_rate: Decimal,
    #[serde(default = "default_future_close_today_commission_rate")]
    pub future_close_today_commission_rate: Decimal,
    #[serde(default = "default_future_slippage_ticks")]
    pub future_slippage_ticks: u32,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub future_product_overrides:
        BTreeMap<qsuite_core::FutureProduct, qsuite_backtest_types::FutureProductRuleOverride>,
    pub commission_rate: Decimal,
    pub min_commission: Decimal,
    pub etf_min_commission: Decimal,
    pub transfer_fee_rate: Decimal,
    pub slippage_bps: Decimal,
    pub slippage_ticks: u32,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "qsuite_backtest_types::optional_decimal"
    )]
    pub etf_slippage_bps: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub etf_slippage_ticks: Option<u32>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "qsuite_backtest_types::optional_decimal"
    )]
    pub money_market_etf_slippage_bps: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub money_market_etf_slippage_ticks: Option<u32>,
    pub risk_free_rate: Decimal,
    pub max_volume_ratio: Decimal,
    pub holdings_attribution: bool,
    pub market_manifest: Option<String>,
    pub mounted_factors: Vec<WireBacktestFactor>,
    pub params: BTreeMap<String, String>,
}
pub const BACKTEST_CHUNK_SIZE: usize = 256 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PortfolioCne5Request {
    pub market_manifest: String,
    pub run_id: i64,
    pub unlocked_end: TradeDate,
    pub benchmark: Option<SecurityId>,
    #[serde(with = "rust_decimal::serde::str")]
    pub initial_cash: rust_decimal::Decimal,
    pub curve: Vec<qsuite_backtest_types::DailyEquityRow>,
    pub first_part: usize,
    pub last_batch: bool,
    pub next_row: usize,
    pub columns: usize,
    /// Compressed unfinished day followed by unmodified gzip CAS objects.
    pub prefix_size: usize,
    pub chunks: Vec<(String, BlobRef)>,
    #[serde(skip)]
    pub blobs: Vec<u8>,
}

impl PortfolioCne5Request {
    pub fn memory_bytes(&self) -> u64 {
        // One exposure year, daily bars, index weights, lookup tables and codec buffers.
        (1024_u64 << 20).saturating_add(self.blobs.len() as u64)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PortfolioCne5Output {
    pub run_id: i64,
    pub next_row: usize,
    pub columns: usize,
    pub days: Vec<(TradeDate, qsuite_risk_cne5::portfolio::Attribution)>,
    #[serde(skip)]
    pub pending: Vec<u8>,
}

impl PortfolioCne5Output {
    pub fn matches_request(&self, req: &PortfolioCne5Request) -> bool {
        let start = if req.first_part == 0 {
            0
        } else {
            req.next_row.saturating_add(1).min(req.curve.len())
        };
        let end = self.next_row.saturating_add(1).min(req.curve.len());
        self.run_id == req.run_id
            && matches!(self.columns, 8 | 10)
            && (req.columns == 0 || req.columns == self.columns)
            && self.next_row >= req.next_row
            && self.next_row <= req.curve.len()
            && (!req.last_batch || (self.next_row == req.curve.len() && self.pending.is_empty()))
            && req.curve.get(start..end).is_some_and(|rows| {
                rows.len() == self.days.len()
                    && rows.iter().zip(&self.days).all(|(row, (date, day))| {
                        row.trade_date == *date
                            && *date <= req.unlocked_end
                            && day.validate().is_ok()
                    })
            })
    }
}
/// Default intra-node CPU parallelism budget for a backtest mounting model
/// factors (`Combine` or `Gru`). Matches the ~12–17 cores sustained by mounted
/// factor generation on multi-core workers so 4C workers reserve the whole node
/// while 64C workers pack 4 concurrent backtests across the 10s refill window.
pub const MOUNTED_BACKTEST_MODEL_PARALLELISM: usize = 16;

fn default_future_margin_rate() -> Decimal {
    Decimal::new(12, 2)
}
fn default_future_maintenance_margin_rate() -> Decimal {
    Decimal::new(8, 2)
}
fn default_future_open_commission_rate() -> Decimal {
    Decimal::new(23, 6)
}
fn default_future_close_yesterday_commission_rate() -> Decimal {
    Decimal::new(23, 6)
}
fn default_future_close_today_commission_rate() -> Decimal {
    Decimal::new(23, 5)
}
const fn default_future_slippage_ticks() -> u32 {
    1
}
pub const EXPORT_CHUNK_SIZE: usize = 2 * 1024 * 1024;
pub const MAX_SCORE_EXPORT_BYTES: u64 = 96 * 1024 * 1024;
pub const MAX_SCORE_EXPORT_CELLS: u64 = 1_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExportScoreFormat {
    Parquet,
    Csv,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExportFactorScoresRequest {
    #[serde(skip)]
    pub blobs: Vec<u8>,
    pub market_manifest: String,
    pub window_start: TradeDate,
    pub window_end: TradeDate,
    pub export_start: TradeDate,
    pub export_end: TradeDate,
    pub study_universe: UniverseSpec,
    #[serde(default)]
    pub study_benchmark: Option<SecurityId>,
    pub study_min_list_days: i32,
    pub source: WireFactorSource,
    pub top_k: u32,
    pub bottom_k: u32,
    pub format: ExportScoreFormat,
}

impl ExportFactorScoresRequest {
    pub fn affinity_scope(&self) -> String {
        signal_affinity_scope(
            self.window_start,
            Some(self.window_end),
            &self.study_universe,
            self.study_benchmark,
            self.study_min_list_days,
            &self.source,
        )
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExportFactorScoresOutput {
    pub panel_scope: String,
    pub format: ExportScoreFormat,
    pub row_count: u64,
    pub day_count: u32,
    pub total_bytes: u64,
    pub file_sha256: String,
    pub chunk_sizes: Vec<u32>,
    #[serde(skip)]
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ComputeMarketStatsRequest {
    pub market_manifest: String,
    pub start_date: TradeDate,
    pub end_date: TradeDate,
    pub format: ExportScoreFormat,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ComputeMarketStatsOutput {
    pub format: ExportScoreFormat,
    pub row_count: u64,
    pub day_count: u32,
    pub total_bytes: u64,
    pub file_sha256: String,
    pub chunk_sizes: Vec<u32>,
    #[serde(skip)]
    pub payload: Vec<u8>,
}

fn signal_affinity_scope(
    start_date: TradeDate,
    end_date: Option<TradeDate>,
    study_universe: &UniverseSpec,
    study_benchmark: Option<SecurityId>,
    study_min_list_days: i32,
    source: &WireFactorSource,
) -> String {
    let end = end_date.map_or_else(|| "latest".to_owned(), |d| d.to_string());
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    let feed = |h: &mut Sha256, bytes: &[u8]| {
        h.update((bytes.len() as u64).to_le_bytes());
        h.update(bytes);
    };
    match source {
        WireFactorSource::Expr { expr_toml } => {
            feed(&mut h, b"expr");
            feed(&mut h, expr_toml.as_bytes());
            feed(
                &mut h,
                serde_json::to_string(study_universe)
                    .unwrap_or_default()
                    .as_bytes(),
            );
            feed(
                &mut h,
                study_benchmark
                    .map(|b| b.to_string())
                    .unwrap_or_default()
                    .as_bytes(),
            );
            feed(&mut h, &study_min_list_days.to_le_bytes());
        }
        WireFactorSource::Combine {
            model_kind,
            preprocess,
            sampling,
            signal_ema_halflife,
            post_neutralize,
            feature_neutralize,
            winsor_clip_sigma,
            train_universe,
            train_benchmark,
            train_min_list_days,
            input_exprs,
            extra_exprs,
            ts_norm_window,
            ts_zscore_col_indices,
            leg_sources,
            model_sha256,
            ..
        } => {
            feed(&mut h, b"combine");
            feed(&mut h, model_kind.to_string().as_bytes());
            feed(
                &mut h,
                serde_json::to_string(preprocess)
                    .unwrap_or_default()
                    .as_bytes(),
            );
            feed(
                &mut h,
                serde_json::to_string(sampling)
                    .unwrap_or_default()
                    .as_bytes(),
            );
            feed(
                &mut h,
                &signal_ema_halflife
                    .map(f64::to_bits)
                    .unwrap_or(u64::MAX)
                    .to_le_bytes(),
            );
            feed(
                &mut h,
                &winsor_clip_sigma
                    .map(f64::to_bits)
                    .unwrap_or(u64::MAX)
                    .to_le_bytes(),
            );
            feed_feature_identity(&mut h, feature_neutralize.as_ref());
            if let Some(pn) = post_neutralize {
                feed(&mut h, b"post_neutralize");
                feed(&mut h, pn.style.to_string().as_bytes());
                feed(&mut h, &(pn.lookback_days as u64).to_le_bytes());
                feed(&mut h, &pn.strength.to_bits().to_le_bytes());
                feed(&mut h, pn.controls.to_string().as_bytes());
            }
            feed(
                &mut h,
                serde_json::to_string(train_universe)
                    .unwrap_or_default()
                    .as_bytes(),
            );
            feed(&mut h, train_benchmark.to_string().as_bytes());
            feed(&mut h, &train_min_list_days.to_le_bytes());
            for e in input_exprs {
                feed(&mut h, e.as_bytes());
            }
            if !extra_exprs.is_empty() {
                feed(&mut h, b"extra");
                h.update((extra_exprs.len() as u64).to_le_bytes());
                for e in extra_exprs {
                    feed(&mut h, e.as_bytes());
                }
            }
            if !ts_zscore_col_indices.is_empty() {
                feed(&mut h, b"ts_zscore");
                h.update((ts_norm_window.unwrap_or(0) as u64).to_le_bytes());
                h.update((ts_zscore_col_indices.len() as u64).to_le_bytes());
                for &idx in ts_zscore_col_indices {
                    h.update((idx as u64).to_le_bytes());
                }
            }
            if !leg_sources.is_empty() {
                feed(&mut h, b"leg_sources");
                h.update((leg_sources.len() as u64).to_le_bytes());
                for leg in leg_sources {
                    leg.feed_identity(
                        &mut h,
                        train_universe,
                        Some(*train_benchmark),
                        *train_min_list_days,
                    );
                }
            }
            feed(&mut h, model_sha256.as_bytes());
        }
        WireFactorSource::Gru {
            spec_hash,
            train_universe,
            train_benchmark,
            train_min_list_days,
            gru_config,
            extra_factors,
            model_sha256,
            ..
        } => {
            feed(&mut h, b"gru");
            feed_feature_identity(&mut h, gru_config.feature_neutralize.as_ref());
            feed(&mut h, spec_hash.as_bytes());
            feed(
                &mut h,
                serde_json::to_string(train_universe)
                    .unwrap_or_default()
                    .as_bytes(),
            );
            feed(&mut h, train_benchmark.to_string().as_bytes());
            feed(&mut h, &train_min_list_days.to_le_bytes());
            feed(
                &mut h,
                serde_json::to_string(gru_config)
                    .unwrap_or_default()
                    .as_bytes(),
            );
            for f in extra_factors {
                feed(&mut h, &f.id.unwrap_or(-1).to_le_bytes());
                feed(&mut h, f.expr_toml.as_bytes());
            }
            feed(&mut h, model_sha256.as_bytes());
        }
    }
    let hex: String = h
        .finalize()
        .iter()
        .take(8)
        .map(|b| format!("{b:02x}"))
        .collect();
    format!("bt:{start_date}:{end}:{hex}")
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunBacktestOutput {
    pub panel_scope: String,
    pub run: qsuite_backtest_types::BacktestRunInput,
    pub position_chunks: Vec<u32>,
    pub log_chunks: Vec<u32>,
    #[serde(skip)]
    pub archive: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvalCryptoFactorRequest {
    pub spec_toml: String,
    #[serde(default)]
    pub params: BTreeMap<String, String>,
    pub instruments: Vec<String>,
    pub eval_config: qsuite_factor_types::eval::TimeSeriesEvalConfig,
    #[serde(default)]
    pub include_series: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunCryptoCombineRequest {
    pub instruments: Vec<String>,
    pub inputs: Vec<WireCombineInputFactor>,
    pub combine_config: qsuite_combine::CombineConfig,
    pub eval_config: qsuite_factor_types::eval::TimeSeriesEvalConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunCryptoGruRequest {
    pub instruments: Vec<String>,
    pub gru_config: GruTrainConfig,
    pub extra_factors: Vec<WireCombineInputFactor>,
    pub eval_config: qsuite_factor_types::eval::TimeSeriesEvalConfig,
    #[serde(default)]
    pub device_preference: DevicePreference,
    #[serde(default)]
    pub build_fingerprint: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireTsGruModelEntry {
    pub fold_index: usize,
    pub seed: u64,
    pub pred_start_ms: i64,
    pub pred_end_ms: i64,
    pub best_epoch: usize,
    pub safetensors_blob: BlobRef,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunCryptoGruOutput {
    pub eval: qsuite_factor_types::eval::TimeSeriesEvalReport,
    pub folds: Vec<qsuite_factor_types::gru::TsGruFoldSummary>,
    pub fold_models: Vec<WireTsGruModelEntry>,
    pub oos_predicted_cells: usize,
    pub spec_hash: String,
    #[serde(skip)]
    pub blobs: Vec<u8>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WireCryptoBacktestFactor {
    pub slots: Vec<String>,
    pub expr_toml: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunCryptoBacktestRequest {
    pub plugin_sha256: String,
    #[serde(default)]
    pub plugin_target_abi: WorkerTargetAbi,
    pub plugin_blob: BlobRef,
    #[serde(skip)]
    pub blobs: Vec<u8>,
    pub interval: String,
    pub start_time_ms: i64,
    pub end_time_ms: i64,
    pub lookback_bars: usize,
    pub benchmark: Option<String>,
    pub initial_cash: Decimal,
    pub spot_maker_fee_rate: Decimal,
    pub spot_taker_fee_rate: Decimal,
    pub perp_maker_fee_rate: Decimal,
    pub perp_taker_fee_rate: Decimal,
    pub slippage_bps: Decimal,
    pub max_leverage: u32,
    pub maintenance_margin_rate: Decimal,
    pub liquidation_fee_rate: Decimal,
    #[serde(default)]
    pub intrabar_1m: bool,
    #[serde(default)]
    pub mounted_factors: Vec<WireCryptoBacktestFactor>,
    #[serde(default)]
    pub params: BTreeMap<String, String>,
}

impl RunBacktestRequest {
    pub fn has_mounted_model_factors(&self) -> bool {
        self.mounted_factors.iter().any(|f| {
            matches!(
                f.source,
                WireFactorSource::Combine { .. } | WireFactorSource::Gru { .. }
            )
        })
    }

    pub fn estimated_parallelism(&self) -> usize {
        if self.has_mounted_model_factors() {
            return MOUNTED_BACKTEST_MODEL_PARALLELISM;
        }
        let exprs = self
            .mounted_factors
            .iter()
            .filter(|f| matches!(f.source, WireFactorSource::Expr { .. }))
            .count();
        exprs.clamp(1, MOUNTED_BACKTEST_MODEL_PARALLELISM)
    }

    pub fn affinity_scope(&self) -> String {
        self.affinity_scope_for_manifest(self.market_manifest.as_deref())
    }

    /// Use the dispatch pin even when the backtest has no explicit phase manifest.
    pub fn affinity_scope_for_manifest(&self, pinned: Option<&str>) -> String {
        let end = self
            .end_date
            .map_or_else(|| "latest".to_owned(), |d| d.to_string());
        let primary = self
            .mounted_factors
            .iter()
            .find(|f| {
                matches!(
                    f.source,
                    WireFactorSource::Combine { .. } | WireFactorSource::Gru { .. }
                )
            })
            .or_else(|| self.mounted_factors.first());
        let Some(factor) = primary else {
            return format!("bt:{}:{end}:{}:none", self.start_date, self.lookback_days);
        };
        use sha2::{Digest, Sha256};
        let mut h = Sha256::new();
        let feed = |h: &mut Sha256, bytes: &[u8]| {
            h.update((bytes.len() as u64).to_le_bytes());
            h.update(bytes);
        };
        match &factor.source {
            WireFactorSource::Expr { expr_toml } => {
                feed(&mut h, b"expr");
                feed(&mut h, expr_toml.as_bytes());
                feed(
                    &mut h,
                    serde_json::to_string(&self.study_universe)
                        .unwrap_or_default()
                        .as_bytes(),
                );
                feed(
                    &mut h,
                    self.study_benchmark
                        .map_or_else(String::new, |b| b.to_string())
                        .as_bytes(),
                );
                h.update(self.study_min_list_days.to_le_bytes());
            }
            WireFactorSource::Combine {
                model_kind,
                preprocess,
                sampling,
                signal_ema_halflife,
                post_neutralize,
                feature_neutralize,
                winsor_clip_sigma,
                train_universe,
                train_benchmark,
                train_min_list_days,
                input_exprs,
                extra_exprs,
                ts_norm_window,
                ts_zscore_col_indices,
                leg_sources,
                model_sha256,
                model_blob: _,
            } => {
                feed(&mut h, b"combine");
                feed(&mut h, model_kind.to_string().as_bytes());
                if let Some(s) = sampling {
                    feed(
                        &mut h,
                        serde_json::to_string(s).expect("sampling").as_bytes(),
                    );
                }
                for value in [signal_ema_halflife, winsor_clip_sigma] {
                    h.update([u8::from(value.is_some())]);
                    if let Some(v) = value {
                        h.update(v.to_bits().to_le_bytes());
                    }
                }
                h.update([u8::from(post_neutralize.is_some())]);
                feed_feature_identity(&mut h, feature_neutralize.as_ref());
                if let Some(pn) = post_neutralize {
                    feed(&mut h, pn.style.to_string().as_bytes());
                    h.update((pn.lookback_days as u64).to_le_bytes());
                    h.update(pn.strength.to_bits().to_le_bytes());
                    feed(&mut h, pn.controls.to_string().as_bytes());
                }
                feed(
                    &mut h,
                    serde_json::to_string(preprocess)
                        .unwrap_or_default()
                        .as_bytes(),
                );
                feed(
                    &mut h,
                    serde_json::to_string(train_universe)
                        .unwrap_or_default()
                        .as_bytes(),
                );
                feed(&mut h, train_benchmark.to_string().as_bytes());
                h.update(train_min_list_days.to_le_bytes());
                h.update((input_exprs.len() as u64).to_le_bytes());
                for expr in input_exprs {
                    feed(&mut h, expr.as_bytes());
                }
                if !extra_exprs.is_empty() {
                    feed(&mut h, b"extra");
                    h.update((extra_exprs.len() as u64).to_le_bytes());
                    for expr in extra_exprs {
                        feed(&mut h, expr.as_bytes());
                    }
                }
                feed(&mut h, &serde_json::to_vec(ts_norm_window).expect("window"));
                h.update((ts_zscore_col_indices.len() as u64).to_le_bytes());
                for &idx in ts_zscore_col_indices {
                    h.update((idx as u64).to_le_bytes());
                }
                if !leg_sources.is_empty() {
                    feed(&mut h, b"leg_sources");
                    h.update((leg_sources.len() as u64).to_le_bytes());
                    for leg in leg_sources {
                        leg.feed_identity(
                            &mut h,
                            train_universe,
                            Some(*train_benchmark),
                            *train_min_list_days,
                        );
                    }
                }
                feed(&mut h, model_sha256.to_ascii_lowercase().as_bytes());
            }
            WireFactorSource::Gru {
                spec_hash,
                train_universe,
                train_benchmark,
                train_min_list_days,
                gru_config,
                extra_factors,
                model_sha256,
                model_blob: _,
            } => {
                feed(&mut h, b"gru");
                feed_feature_identity(&mut h, gru_config.feature_neutralize.as_ref());
                feed(&mut h, spec_hash.as_bytes());
                feed(
                    &mut h,
                    serde_json::to_string(train_universe)
                        .unwrap_or_default()
                        .as_bytes(),
                );
                feed(&mut h, train_benchmark.to_string().as_bytes());
                h.update(train_min_list_days.to_le_bytes());
                feed(
                    &mut h,
                    serde_json::to_string(gru_config)
                        .unwrap_or_default()
                        .as_bytes(),
                );
                h.update((extra_factors.len() as u64).to_le_bytes());
                for extra in extra_factors {
                    feed(&mut h, extra.expr_toml.as_bytes());
                }
                feed(&mut h, model_sha256.as_bytes());
            }
        }
        if let Some(id) = pinned.or(self.market_manifest.as_deref()) {
            feed(&mut h, id.as_bytes());
        }
        let digest = h.finalize();
        let mut hex = String::with_capacity(16);
        for b in &digest[..8] {
            use std::fmt::Write as _;
            let _ = write!(hex, "{b:02x}");
        }
        format!("bt:{}:{end}:{}:{hex}", self.start_date, self.lookback_days)
    }

    /// Workers advertise one string per completed backtest. Return that string
    /// verbatim so the scheduler's ordinary warm_scopes membership test applies.
    pub fn preferred_affinity_scope<'a>(
        &self,
        exact: String,
        warm_scopes: impl Iterator<Item = &'a String>,
    ) -> String {
        let mut covering = None;
        for scope in warm_scopes {
            if scope == &exact {
                return exact;
            }
            let Some((window, coverage)) = scope.split_once('|') else {
                continue;
            };
            if window == exact {
                return scope.clone();
            }
            if covering.is_some()
                || !window.starts_with("bt:")
                || window.rsplit(':').next() != exact.rsplit(':').next()
            {
                continue;
            }
            let Some((lower, upper)) = coverage.split_once(':') else {
                continue;
            };
            // A fixed boundary must match the original request. Only the worker
            // knows the trading calendar and whether EMA was anchored.
            let same = |i| window.split(':').nth(i) == exact.split(':').nth(i);
            let start_ok = if lower == "=" {
                same(1)
            } else {
                lower
                    .parse::<TradeDate>()
                    .is_ok_and(|d| d <= self.start_date)
            };
            let end_ok = match self.end_date {
                Some(end) if upper != "=" => upper.parse::<TradeDate>().is_ok_and(|d| d >= end),
                _ => same(2),
            };
            if start_ok && end_ok {
                covering = Some(scope);
            }
        }
        covering.cloned().unwrap_or(exact)
    }
}

#[test]
fn backtest_request_uses_binary_plugin_attachment() {
    let bytes: Vec<_> = (0..=255u8).cycle().take(100_000).collect();
    let id = "000300.SH".parse().unwrap();
    let request = MasterToWorker::Request {
        req_id: 42,
        manifest_id: None,
        estimated_core_secs: None,
        payload: ComputeRequest::RunBacktest(Box::new(RunBacktestRequest {
            plugin_sha256: "hash".into(),
            plugin_target_abi: WorkerTargetAbi::current(),
            plugin_blob: Some(BlobRef {
                offset: 0,
                len: bytes.len() as u32,
            }),
            blobs: bytes.clone(),
            start_date: "2024-01-02".parse().unwrap(),
            end_date: None,
            lookback_days: 250,
            study_universe: UniverseSpec::AllStock,
            study_benchmark: Some(id),
            study_min_list_days: 60,
            benchmark: Some(id),
            stamp_duty: "historical".into(),
            dividend_tax: "statutory".into(),
            initial_cash: Decimal::from(1000000),
            subportfolios: Vec::new(),
            future_margin_rate: default_future_margin_rate(),
            future_maintenance_margin_rate: default_future_maintenance_margin_rate(),
            future_open_commission_rate: default_future_open_commission_rate(),
            future_close_yesterday_commission_rate: default_future_close_yesterday_commission_rate(
            ),
            future_close_today_commission_rate: default_future_close_today_commission_rate(),
            future_slippage_ticks: default_future_slippage_ticks(),
            future_product_overrides: BTreeMap::from([(
                qsuite_core::FutureProduct::T,
                qsuite_backtest_types::FutureProductRuleOverride {
                    margin_rate: Some(Decimal::new(4, 2)),
                    maintenance_margin_rate: Some(Decimal::new(25, 3)),
                    commission_mode: Some(qsuite_backtest_types::FutureCommissionMode::PerLot),
                    open_commission: Some(Decimal::new(35, 1)),
                    close_yesterday_commission: Some(Decimal::new(35, 1)),
                    close_today_commission: Some(Decimal::ZERO),
                },
            )]),
            commission_rate: Decimal::new(25, 5),
            min_commission: Decimal::from(5),
            etf_min_commission: Decimal::from(5),
            transfer_fee_rate: Decimal::new(1, 5),
            slippage_bps: Decimal::new(12345, 7),
            slippage_ticks: 3,
            etf_slippage_bps: Some(Decimal::new(15, 1)),
            etf_slippage_ticks: Some(1),
            money_market_etf_slippage_bps: Some(Decimal::new(1, 1)),
            money_market_etf_slippage_ticks: Some(0),
            risk_free_rate: Decimal::new(2, 2),
            holdings_attribution: false,
            market_manifest: None,
            max_volume_ratio: Decimal::new(1, 1),
            mounted_factors: Vec::new(),
            params: BTreeMap::new(),
        })),
    };
    let frame = request.encode().unwrap();
    let (json, raw) = decode_frame::<serde_json::Value>(&frame).unwrap();
    assert_eq!(raw, bytes);
    assert!(json.to_string().len() < 2000);
    let MasterToWorker::Request {
        payload: ComputeRequest::RunBacktest(decoded),
        ..
    } = MasterToWorker::decode(&frame).unwrap()
    else {
        panic!("unexpected request")
    };
    assert_eq!(
        decoded.plugin_blob.unwrap().bytes(&decoded.blobs).unwrap(),
        bytes
    );
    assert_eq!(decoded.slippage_bps, Decimal::new(12345, 7));
    assert_eq!(decoded.slippage_ticks, 3);
    assert_eq!(decoded.etf_slippage_bps, Some(Decimal::new(15, 1)));
    assert_eq!(decoded.etf_slippage_ticks, Some(1));
    assert_eq!(
        decoded.money_market_etf_slippage_bps,
        Some(Decimal::new(1, 1))
    );
    assert_eq!(decoded.money_market_etf_slippage_ticks, Some(0));
    assert_eq!(decoded.risk_free_rate, Decimal::new(2, 2));
    assert_eq!(
        decoded
            .future_product_overrides
            .get(&qsuite_core::FutureProduct::T)
            .and_then(|o| o.margin_rate),
        Some(Decimal::new(4, 2))
    );
    assert_eq!(
        decoded
            .future_product_overrides
            .get(&qsuite_core::FutureProduct::T)
            .and_then(|o| o.commission_mode),
        Some(qsuite_backtest_types::FutureCommissionMode::PerLot)
    );
}

#[test]
fn chunk_stats_accept_older_frames_and_preserve_error_measurements() {
    let old: ChunkExecStats = serde_json::from_value(serde_json::json!({
        "compute_core_secs": 0.25,
        "is_cpu_time_exact": false,
        "completed_units": 0,
        "data_fetch_ms": 11,
        "memory_wait_ms": 23,
        "queue_wait_ms": 37
    }))
    .unwrap();
    assert_eq!((old.worker_elapsed_ms, old.peak_reserved_bytes), (0, 0));
    let frame = WorkerToMaster::Response {
        req_id: 7,
        telemetry: Default::default(),
        result: Err(ProtoError::ResourceBusy("memory".into()).into()),
        stats: ChunkExecStats {
            worker_elapsed_ms: 53,
            peak_reserved_bytes: 5 << 30,
            ..old
        },
    }
    .encode()
    .unwrap();
    let WorkerToMaster::Response {
        result: Err(error),
        stats,
        ..
    } = WorkerToMaster::decode(&frame).unwrap()
    else {
        panic!("expected a failed chunk response");
    };
    assert_eq!(error.kind, ErrorKind::ResourceBusy);
    assert!(error.retryable);
    assert_eq!(stats.worker_elapsed_ms, 53);
    assert_eq!(stats.peak_reserved_bytes, 5 << 30);
    assert_eq!(stats.data_fetch_ms, 11);
    assert_eq!(stats.memory_wait_ms, 23);
    assert_eq!(stats.queue_wait_ms, 37);
}

#[test]
fn seeds_use_binary_attachment() {
    let blobs = vec![255, 0, 128, 9];
    let msg = WorkerToMaster::Response {
        req_id: 9,
        telemetry: Default::default(),
        stats: Default::default(),
        result: Ok(ComputeResponse::SeedsEvaluated(EvalSeedOutput {
            panel_scope: "scope".into(),
            items: vec![],
            meta: ContextMeta {
                warmup_days: 12,
                fp_config_hash: "fp".into(),
                panel_scope: "scope".into(),
                expected_dims: (4, 1),
            },
            blobs: blobs.clone(),
        })),
    };
    assert!(!serde_json::to_string(&msg).unwrap().contains("blobs"));
    let frame = msg.encode().unwrap();
    assert_eq!(decode_frame::<WorkerToMaster>(&frame).unwrap().1, blobs);
    let WorkerToMaster::Response {
        result: Ok(ComputeResponse::SeedsEvaluated(out)),
        ..
    } = WorkerToMaster::decode(&frame).unwrap()
    else {
        panic!()
    };
    assert_eq!(out.blobs, blobs);
}

#[test]
fn gru_shard_messages_round_trip_with_binary_attachments() {
    let eval = EvalConfig::new("2024-01-02".parse().unwrap());
    let prep = MasterToWorker::Request {
        req_id: 1,
        manifest_id: None,
        estimated_core_secs: None,
        payload: ComputeRequest::PrepareGru(PrepareGruRequest {
            diagnose_cne5: false,
            eval: eval.clone(),
            gru_config: Default::default(),
            extra_factors: vec![],
            device_preference: DevicePreference::Cpu,
            fingerprint: None,
            factor_set_slices: vec![],
            fold_index_offset: 0,
        }),
    };
    let MasterToWorker::Request {
        payload: ComputeRequest::PrepareGru(_),
        ..
    } = MasterToWorker::decode(&prep.encode().unwrap()).unwrap()
    else {
        panic!("expected PrepareGru");
    };

    let prep_out = WorkerToMaster::Response {
        req_id: 1,
        result: Ok(ComputeResponse::GruPrepared(PrepareGruOutput {
            total_folds: 11,
            obs_days: 220,
            securities_count: 2700,
            feature_count: 23,
            spec_hash: "abc".into(),
        })),
        stats: Default::default(),
        telemetry: Default::default(),
    };
    let WorkerToMaster::Response {
        result: Ok(ComputeResponse::GruPrepared(p)),
        ..
    } = WorkerToMaster::decode(&prep_out.encode().unwrap()).unwrap()
    else {
        panic!("expected GruPrepared");
    };
    assert_eq!(p.total_folds, 11);

    let shard_req = MasterToWorker::Request {
        req_id: 2,
        manifest_id: None,
        estimated_core_secs: None,
        payload: ComputeRequest::RunGruShard(RunGruShardRequest {
            eval: eval.clone(),
            gru_config: Default::default(),
            extra_factors: vec![],
            device_preference: DevicePreference::Cpu,
            fold_start: 0,
            fold_end: 4,
            total_folds: 11,
            factor_set_slices: vec![],
            fold_index_offset: 0,
        }),
    };
    let MasterToWorker::Request {
        payload: ComputeRequest::RunGruShard(sr),
        ..
    } = MasterToWorker::decode(&shard_req.encode().unwrap()).unwrap()
    else {
        panic!("expected RunGruShard");
    };
    assert_eq!((sr.fold_start, sr.fold_end, sr.total_folds), (0, 4, 11));

    let model_bytes = b"gru-model".to_vec();
    let signal_bytes = b"gru-sig".to_vec();
    let model_sha = crate::sha256_hex(&model_bytes);
    let signal_sha = crate::sha256_hex(&signal_bytes);
    let mut blobs = model_bytes.clone();
    blobs.extend_from_slice(&signal_bytes);
    let model_blob = BlobRef {
        offset: 0,
        len: model_bytes.len() as u32,
    };
    let signal_blob = BlobRef {
        offset: model_bytes.len() as u32,
        len: signal_bytes.len() as u32,
    };

    let shard_out = WorkerToMaster::Response {
        req_id: 2,
        result: Ok(ComputeResponse::GruShardCompleted(Box::new(
            RunGruShardOutput {
                fold_start: 0,
                fold_end: 4,
                oos_row_start: 0,
                oos_row_end: 80,
                securities_count: 10,
                oos_predicted_cells: 800,
                spec_hash: "abc".into(),
                folds: vec![],
                model_sha256: model_sha.clone(),
                model_blob,
                signal_sha256: signal_sha.clone(),
                signal_blob,
                blobs: blobs.clone(),
            },
        ))),
        stats: Default::default(),
        telemetry: Default::default(),
    };
    let WorkerToMaster::Response {
        result: Ok(ComputeResponse::GruShardCompleted(so)),
        ..
    } = WorkerToMaster::decode(&shard_out.encode().unwrap()).unwrap()
    else {
        panic!("expected GruShardCompleted");
    };
    assert_eq!(so.blobs, blobs);

    let fin_req = MasterToWorker::Request {
        req_id: 3,
        manifest_id: None,
        estimated_core_secs: None,
        payload: ComputeRequest::FinalizeGru(FinalizeGruRequest {
            diagnose_cne5: false,
            eval,
            gru_config: Default::default(),
            extra_factors: vec![],
            device_preference: DevicePreference::Cpu,
            fingerprint: None,
            shards: vec![WireGruShardPart {
                fold_start: 0,
                fold_end: 4,
                oos_row_start: 0,
                oos_row_end: 80,
                securities_count: 10,
                oos_predicted_cells: 800,
                folds: vec![],
                model_sha256: model_sha,
                model_blob,
                signal_sha256: signal_sha,
                signal_blob,
            }],
            factor_set_slices: vec![],
            fold_index_offset: 0,
            blobs: blobs.clone(),
        }),
    };
    let MasterToWorker::Request {
        payload: ComputeRequest::FinalizeGru(fr),
        ..
    } = MasterToWorker::decode(&fin_req.encode().unwrap()).unwrap()
    else {
        panic!("expected FinalizeGru");
    };
    assert_eq!(fr.blobs, blobs);
}

#[test]
fn gru_device_and_lightgbm_requirements() {
    let eval = EvalConfig::new("2024-01-02".parse().unwrap());
    let train = |device_preference| {
        ComputeRequest::RunGruTrain(RunGruTrainRequest {
            diagnose_cne5: false,
            eval: eval.clone(),
            gru_config: Default::default(),
            extra_factors: vec![],
            device_preference,
            fingerprint: None,
            factor_set_slices: vec![],
            fold_index_offset: 0,
        })
    };
    let mut caps = WorkerCapabilities::new(false);
    for backend in [
        GruBackendCapability::Cpu,
        GruBackendCapability::Cuda,
        GruBackendCapability::Metal,
    ] {
        caps.gru_backend = backend;
        assert!(caps.supports(&train(DevicePreference::Auto)));
        assert!(caps.supports(&train(DevicePreference::Cpu)));
        assert_eq!(
            caps.supports(&train(DevicePreference::Metal)),
            backend == GruBackendCapability::Metal
        );
        assert_eq!(
            caps.supports(&train(DevicePreference::Cuda)),
            backend == GruBackendCapability::Cuda
        );
    }
    let req = ComputeRequest::EvalGru(EvalGruRequest {
        task: GruEvalTask::Exact {
            candidate: Box::new(WireFactorSource::Gru {
                spec_hash: "hash".into(),
                train_universe: eval.universe.clone(),
                train_benchmark: eval.resolved_benchmark(),
                train_min_list_days: 60,
                gru_config: Default::default(),
                extra_factors: vec![],
                model_sha256: "0".repeat(64),
                model_blob: BlobRef { offset: 0, len: 0 },
            }),
            history: vec![(
                1,
                WireFactorSource::Combine {
                    model_kind: qsuite_factor_types::combine::CombineModelKind::Lgbm,
                    preprocess: FeaturePreprocess::CsZscore,
                    sampling: None,
                    signal_ema_halflife: None,
                    post_neutralize: None,
                    feature_neutralize: None,
                    winsor_clip_sigma: None,
                    train_universe: eval.universe.clone(),
                    train_benchmark: eval.resolved_benchmark(),
                    train_min_list_days: 60,
                    input_exprs: vec![],
                    extra_exprs: vec![],
                    ts_norm_window: None,
                    ts_zscore_col_indices: vec![],
                    leg_sources: vec![],
                    model_sha256: "0".repeat(64),
                    model_blob: BlobRef { offset: 0, len: 0 },
                },
            )],
        },
        eval,
        fp: Default::default(),
        blobs: vec![],
    });
    assert!(!caps.supports(&req));
    assert!(WorkerCapabilities::new(true).supports(&req));
    let mut req = req;
    if let ComputeRequest::EvalGru(EvalGruRequest {
        task: GruEvalTask::Exact { history, .. },
        ..
    }) = &mut req
    {
        history.push((2, history[0].1.clone()));
    }
    let response =
        ComputeResponse::EvalGru(Box::new(EvalGruResponse::Exact(vec![(1, 0.1), (2, 0.2)])));
    assert_eq!(response.completed_units(req.estimated_units()), 2);
    let screened = ComputeResponse::EvalGru(Box::new(EvalGruResponse::Screened(vec![])));
    assert_eq!(screened.completed_units(20), 20);
}

#[test]
fn heterogeneous_backtest_abi_filtering_and_error_kind() {
    let mac_abi = WorkerTargetAbi::for_target("macos", "aarch64");
    let linux_abi = WorkerTargetAbi::for_target("linux", "x86_64");
    assert_ne!(mac_abi, linux_abi);

    let mut linux_worker = WorkerCapabilities::new(true);
    linux_worker.target_abi = linux_abi.clone();
    if !linux_worker
        .compute_kinds
        .contains(&ComputeKind::RunBacktest)
    {
        linux_worker.compute_kinds.push(ComputeKind::RunBacktest);
    }
    let mut mac_worker = WorkerCapabilities::new(true);
    mac_worker.target_abi = mac_abi.clone();
    if !mac_worker.compute_kinds.contains(&ComputeKind::RunBacktest) {
        mac_worker.compute_kinds.push(ComputeKind::RunBacktest);
    }

    let bt_req = ComputeRequest::RunBacktest(Box::new(RunBacktestRequest {
        plugin_sha256: "hash".into(),
        plugin_target_abi: mac_abi,
        plugin_blob: Some(BlobRef { offset: 0, len: 0 }),
        blobs: vec![],
        start_date: "2024-01-02".parse().unwrap(),
        end_date: None,
        lookback_days: 250,
        study_universe: UniverseSpec::AllStock,
        study_benchmark: None,
        study_min_list_days: 60,
        benchmark: None,
        stamp_duty: "historical".into(),
        dividend_tax: "statutory".into(),
        initial_cash: rust_decimal::Decimal::from(1_000_000),
        subportfolios: Vec::new(),
        future_margin_rate: default_future_margin_rate(),
        future_maintenance_margin_rate: default_future_maintenance_margin_rate(),
        future_open_commission_rate: default_future_open_commission_rate(),
        future_close_yesterday_commission_rate: default_future_close_yesterday_commission_rate(),
        future_close_today_commission_rate: default_future_close_today_commission_rate(),
        future_slippage_ticks: default_future_slippage_ticks(),
        future_product_overrides: BTreeMap::new(),
        commission_rate: rust_decimal::Decimal::ZERO,
        min_commission: rust_decimal::Decimal::ZERO,
        etf_min_commission: rust_decimal::Decimal::ZERO,
        transfer_fee_rate: rust_decimal::Decimal::ZERO,
        slippage_bps: rust_decimal::Decimal::ZERO,
        slippage_ticks: 0,
        etf_slippage_bps: None,
        etf_slippage_ticks: None,
        money_market_etf_slippage_bps: None,
        money_market_etf_slippage_ticks: None,
        risk_free_rate: Decimal::ZERO,
        holdings_attribution: false,
        market_manifest: None,
        max_volume_ratio: rust_decimal::Decimal::ONE,
        mounted_factors: vec![],
        params: Default::default(),
    }));
    assert!(!linux_worker.supports(&bt_req));
    assert!(mac_worker.supports(&bt_req));

    // Non-backtest workloads remain platform-agnostic across heterogeneous clusters.
    let eval_req = ComputeRequest::EvalSingleFactor(Box::new(EvalSingleFactorRequest {
        spec_toml: "[steps]\noutput='close'".into(),
        params: Default::default(),
        eval_config: EvalConfig::new("2024-01-02".parse().unwrap()),
        include_series: false,
    }));
    assert!(linux_worker.supports(&eval_req));
    assert!(mac_worker.supports(&eval_req));

    let wire = ComputeErrorWire::from(ProtoError::AbiMismatch("wrong arch".into()));
    assert_eq!(wire.kind, ErrorKind::AbiMismatch);
    assert_ne!(wire.kind, ErrorKind::DeterministicInput);
}

#[cfg(test)]
fn backtest_affinity_fixture() -> RunBacktestRequest {
    RunBacktestRequest {
        plugin_sha256: "hash".into(),
        plugin_target_abi: WorkerTargetAbi::current(),
        plugin_blob: Some(BlobRef { offset: 0, len: 0 }),
        blobs: vec![],
        start_date: "2024-01-02".parse().unwrap(),
        end_date: Some("2024-12-31".parse().unwrap()),
        lookback_days: 250,
        study_universe: UniverseSpec::AllStock,
        study_benchmark: None,
        study_min_list_days: 60,
        benchmark: None,
        stamp_duty: "historical".into(),
        dividend_tax: "statutory".into(),
        initial_cash: rust_decimal::Decimal::from(1_000_000),
        subportfolios: Vec::new(),
        future_margin_rate: default_future_margin_rate(),
        future_maintenance_margin_rate: default_future_maintenance_margin_rate(),
        future_open_commission_rate: default_future_open_commission_rate(),
        future_close_yesterday_commission_rate: default_future_close_yesterday_commission_rate(),
        future_close_today_commission_rate: default_future_close_today_commission_rate(),
        future_slippage_ticks: default_future_slippage_ticks(),
        future_product_overrides: BTreeMap::new(),
        commission_rate: rust_decimal::Decimal::ZERO,
        min_commission: rust_decimal::Decimal::ZERO,
        etf_min_commission: rust_decimal::Decimal::ZERO,
        transfer_fee_rate: rust_decimal::Decimal::ZERO,
        slippage_bps: rust_decimal::Decimal::ZERO,
        slippage_ticks: 0,
        etf_slippage_bps: None,
        etf_slippage_ticks: None,
        money_market_etf_slippage_bps: None,
        money_market_etf_slippage_ticks: None,
        risk_free_rate: Decimal::ZERO,
        holdings_attribution: false,
        market_manifest: None,
        max_volume_ratio: rust_decimal::Decimal::ONE,
        mounted_factors: vec![],
        params: Default::default(),
    }
}

#[cfg(test)]
fn affinity_model() -> WireBacktestFactor {
    WireBacktestFactor {
        slots: vec!["combo".into()],
        source: WireFactorSource::Combine {
            model_kind: qsuite_factor_types::combine::CombineModelKind::Lgbm,
            preprocess: FeaturePreprocess::CsRank,
            sampling: None,
            signal_ema_halflife: None,
            post_neutralize: None,
            feature_neutralize: None,
            winsor_clip_sigma: None,
            train_universe: UniverseSpec::AllStock,
            train_benchmark: "000300.SH".parse().unwrap(),
            train_min_list_days: 60,
            input_exprs: vec!["[steps]\noutput = 'close'".into()],
            extra_exprs: vec![],
            ts_norm_window: None,
            ts_zscore_col_indices: vec![],
            leg_sources: vec![],
            model_sha256: "ab".repeat(32),
            model_blob: BlobRef { offset: 0, len: 0 },
        },
    }
}

#[test]
fn backtest_affinity_scope_matches_and_distinguishes_factors() {
    let base = backtest_affinity_fixture();
    assert_eq!(base.affinity_scope(), "bt:2024-01-02:2024-12-31:250:none");

    let mut with_expr_a = base.clone();
    with_expr_a.mounted_factors.push(WireBacktestFactor {
        slots: vec!["alpha".into()],
        source: WireFactorSource::Expr {
            expr_toml: "[steps]\noutput = 'close'".into(),
        },
    });
    let mut with_expr_b = with_expr_a.clone();
    with_expr_b.mounted_factors[0].slots = vec!["signal".into()];
    // Different slot names / strategy params share the same warm affinity scope.
    with_expr_b.params.insert("top_k".into(), "10".into());
    assert_eq!(with_expr_a.affinity_scope(), with_expr_b.affinity_scope());
    assert!(
        with_expr_a
            .affinity_scope()
            .starts_with("bt:2024-01-02:2024-12-31:250:")
    );

    let mut with_expr_c = with_expr_a.clone();
    with_expr_c.mounted_factors[0].source = WireFactorSource::Expr {
        expr_toml: "[steps]\noutput = 'open'".into(),
    };
    assert_ne!(with_expr_a.affinity_scope(), with_expr_c.affinity_scope());

    // LGBM factor takes priority as primary factor over an earlier Expr factor.
    let mut with_lgbm = with_expr_a.clone();
    with_lgbm.mounted_factors.push(affinity_model());
    assert_ne!(with_expr_a.affinity_scope(), with_lgbm.affinity_scope());

    let mut with_lgbm_ctx = with_lgbm.clone();
    if let WireFactorSource::Combine {
        extra_exprs,
        ts_norm_window,
        ts_zscore_col_indices,
        ..
    } = &mut with_lgbm_ctx.mounted_factors[1].source
    {
        *extra_exprs = vec!["[steps]\noutput = 'ts_std(close, 5)'".into()];
        *ts_norm_window = Some(60);
        *ts_zscore_col_indices = vec![1];
    }
    assert_ne!(with_lgbm.affinity_scope(), with_lgbm_ctx.affinity_scope());
    let mut with_lgbm_ctx_win = with_lgbm_ctx.clone();
    if let WireFactorSource::Combine { ts_norm_window, .. } =
        &mut with_lgbm_ctx_win.mounted_factors[1].source
    {
        *ts_norm_window = Some(120);
    }
    assert_ne!(
        with_lgbm_ctx.affinity_scope(),
        with_lgbm_ctx_win.affinity_scope()
    );
    let mut with_pn = with_lgbm.clone();
    if let WireFactorSource::Combine {
        post_neutralize, ..
    } = &mut with_pn.mounted_factors[1].source
    {
        *post_neutralize = Some(qsuite_factor_types::combine::PostNeutralizeConfig {
            style: qsuite_factor_types::combine::PostNeutralizeStyle::Vol,
            lookback_days: 20,
            strength: 0.5,
            controls: qsuite_factor_types::combine::PostNeutralizeControls::SectorSize,
        });
    }
    assert_ne!(with_lgbm.affinity_scope(), with_pn.affinity_scope());
    assert_ne!(
        serde_json::to_vec(&with_lgbm.mounted_factors[1].source).unwrap(),
        serde_json::to_vec(&with_pn.mounted_factors[1].source).unwrap()
    );
}

#[test]
fn model_attachments_omit_inline_payloads_and_hash_content_not_offset() {
    use crate::frame::{attach_dedup_blob, sha256_hex};

    let lgbm_bytes = b"compressed-lgbm-fold-bundle-bytes";
    let gru_bytes = b"QGRU\x02\x00\x00\x00\x00\x00\x00\x00compressed-gru-bundle";
    let lgbm_sha = sha256_hex(lgbm_bytes);
    let gru_sha = sha256_hex(gru_bytes);

    // 1. EvalCombineRequest carries only BlobRef + digest in JSON header, never raw bytes.
    let mut eval_req = EvalCombineRequest {
        diagnose_cne5: false,
        scope_parent: None,
        segment_start: "2024-01-02".parse().unwrap(),
        segment_end: Some("2024-06-28".parse().unwrap()),
        eval_template: EvalConfig::new("2024-01-02".parse().unwrap()),
        factor_expr_hash: "deadbeef".into(),
        model_kind: qsuite_factor_types::combine::CombineModelKind::Lgbm,
        preprocess: FeaturePreprocess::CsRank,
        sampling: None,
        signal_ema_halflife: None,
        post_neutralize: None,
        feature_neutralize: None,
        winsor_clip_sigma: None,
        ts_norm_window: None,
        ts_zscore_col_indices: vec![],
        inputs: vec![],
        extra_inputs: vec![],
        leg_sources: vec![],
        fold_count: None,
        model_sha256: lgbm_sha.clone(),
        model_blob: BlobRef { offset: 0, len: 0 },
        blobs: vec![],
    };
    let mut map = std::collections::HashMap::new();
    eval_req.model_blob =
        attach_dedup_blob(&mut eval_req.blobs, &mut map, &lgbm_sha, lgbm_bytes).unwrap();
    let header_json = serde_json::to_string(&eval_req).unwrap();
    assert!(!header_json.contains("\"blobs\""));
    assert!(!header_json.contains("compressed-lgbm-fold-bundle-bytes"));

    let frame = MasterToWorker::Request {
        req_id: 7,
        manifest_id: None,
        estimated_core_secs: None,
        payload: ComputeRequest::EvalCombine(eval_req),
    }
    .encode()
    .unwrap();
    let MasterToWorker::Request {
        payload: ComputeRequest::EvalCombine(decoded),
        ..
    } = MasterToWorker::decode(&frame).unwrap()
    else {
        panic!("expected EvalCombine");
    };
    assert_eq!(decoded.model_sha256, lgbm_sha);
    assert_eq!(
        decoded.model_blob.bytes(&decoded.blobs).unwrap(),
        lgbm_bytes
    );

    // 2. RunBacktestRequest deduplicates shared blobs and affinity_scope ignores BlobRef.offset.
    let make_bt = |offset_first: bool| {
        let mut blobs = Vec::new();
        let mut dedup = std::collections::HashMap::new();
        let (b_lgbm, b_gru) = if offset_first {
            let l = attach_dedup_blob(&mut blobs, &mut dedup, &lgbm_sha, lgbm_bytes).unwrap();
            let l2 = attach_dedup_blob(&mut blobs, &mut dedup, &lgbm_sha, lgbm_bytes).unwrap();
            assert_eq!(l, l2);
            let g = attach_dedup_blob(&mut blobs, &mut dedup, &gru_sha, gru_bytes).unwrap();
            (l, g)
        } else {
            let _pad = attach_dedup_blob(&mut blobs, &mut dedup, &gru_sha, gru_bytes).unwrap();
            let l = attach_dedup_blob(&mut blobs, &mut dedup, &lgbm_sha, lgbm_bytes).unwrap();
            (l, _pad)
        };
        assert_eq!(blobs.len(), lgbm_bytes.len() + gru_bytes.len());
        let mut req = RunBacktestRequest {
            plugin_sha256: "plugin".into(),
            plugin_target_abi: WorkerTargetAbi::current(),
            plugin_blob: None,
            blobs,
            start_date: "2024-01-02".parse().unwrap(),
            end_date: Some("2024-06-28".parse().unwrap()),
            lookback_days: 60,
            study_universe: UniverseSpec::AllStock,
            study_benchmark: None,
            study_min_list_days: 60,
            benchmark: None,
            stamp_duty: "historical".into(),
            dividend_tax: "statutory".into(),
            initial_cash: Decimal::from(1_000_000),
            subportfolios: Vec::new(),
            future_margin_rate: default_future_margin_rate(),
            future_maintenance_margin_rate: default_future_maintenance_margin_rate(),
            future_open_commission_rate: default_future_open_commission_rate(),
            future_close_yesterday_commission_rate: default_future_close_yesterday_commission_rate(
            ),
            future_close_today_commission_rate: default_future_close_today_commission_rate(),
            future_slippage_ticks: default_future_slippage_ticks(),
            future_product_overrides: BTreeMap::new(),
            commission_rate: Decimal::ZERO,
            min_commission: Decimal::ZERO,
            etf_min_commission: Decimal::ZERO,
            transfer_fee_rate: Decimal::ZERO,
            slippage_bps: Decimal::ZERO,
            slippage_ticks: 0,
            etf_slippage_bps: None,
            etf_slippage_ticks: None,
            money_market_etf_slippage_bps: None,
            money_market_etf_slippage_ticks: None,
            risk_free_rate: Decimal::ZERO,
            holdings_attribution: false,
            market_manifest: None,
            max_volume_ratio: Decimal::ONE,
            mounted_factors: vec![
                WireBacktestFactor {
                    slots: vec!["a".into()],
                    source: WireFactorSource::Combine {
                        model_kind: qsuite_factor_types::combine::CombineModelKind::Lgbm,
                        preprocess: FeaturePreprocess::CsRank,
                        sampling: None,
                        signal_ema_halflife: None,
                        post_neutralize: None,
                        feature_neutralize: None,
                        winsor_clip_sigma: None,
                        train_universe: UniverseSpec::AllStock,
                        train_benchmark: "000300.SH".parse().unwrap(),
                        train_min_list_days: 60,
                        input_exprs: vec!["[steps]\noutput='close'".into()],
                        extra_exprs: vec![],
                        ts_norm_window: None,
                        ts_zscore_col_indices: vec![],
                        leg_sources: vec![],
                        model_sha256: lgbm_sha.clone(),
                        model_blob: b_lgbm,
                    },
                },
                WireBacktestFactor {
                    slots: vec!["b".into()],
                    source: WireFactorSource::Gru {
                        spec_hash: "gru-spec".into(),
                        train_universe: UniverseSpec::AllStock,
                        train_benchmark: "000300.SH".parse().unwrap(),
                        train_min_list_days: 60,
                        gru_config: GruTrainConfig::default(),
                        extra_factors: vec![],
                        model_sha256: gru_sha.clone(),
                        model_blob: b_gru,
                    },
                },
            ],
            params: Default::default(),
        };
        let bt_json = serde_json::to_string(&req).unwrap();
        assert!(!bt_json.contains("\"blobs\""));
        let frame = MasterToWorker::Request {
            req_id: 8,
            manifest_id: None,
            estimated_core_secs: None,
            payload: ComputeRequest::RunBacktest(Box::new(std::mem::replace(
                &mut req,
                RunBacktestRequest {
                    plugin_sha256: String::new(),
                    plugin_target_abi: WorkerTargetAbi::current(),
                    plugin_blob: None,
                    blobs: vec![],
                    start_date: "2024-01-02".parse().unwrap(),
                    end_date: None,
                    lookback_days: 0,
                    study_universe: UniverseSpec::AllStock,
                    study_benchmark: None,
                    study_min_list_days: 0,
                    benchmark: None,
                    stamp_duty: String::new(),
                    dividend_tax: String::new(),
                    initial_cash: Decimal::ZERO,
                    subportfolios: Vec::new(),
                    future_margin_rate: default_future_margin_rate(),
                    future_maintenance_margin_rate: default_future_maintenance_margin_rate(),
                    future_open_commission_rate: default_future_open_commission_rate(),
                    future_close_yesterday_commission_rate:
                        default_future_close_yesterday_commission_rate(),
                    future_close_today_commission_rate: default_future_close_today_commission_rate(
                    ),
                    future_slippage_ticks: default_future_slippage_ticks(),
                    future_product_overrides: BTreeMap::new(),
                    commission_rate: Decimal::ZERO,
                    min_commission: Decimal::ZERO,
                    etf_min_commission: Decimal::ZERO,
                    transfer_fee_rate: Decimal::ZERO,
                    slippage_bps: Decimal::ZERO,
                    slippage_ticks: 0,
                    etf_slippage_bps: None,
                    etf_slippage_ticks: None,
                    money_market_etf_slippage_bps: None,
                    money_market_etf_slippage_ticks: None,
                    risk_free_rate: Decimal::ZERO,
                    holdings_attribution: false,
                    market_manifest: None,
                    max_volume_ratio: Decimal::ONE,
                    mounted_factors: vec![],
                    params: Default::default(),
                },
            ))),
        }
        .encode()
        .unwrap();
        let MasterToWorker::Request {
            payload: ComputeRequest::RunBacktest(dec),
            ..
        } = MasterToWorker::decode(&frame).unwrap()
        else {
            panic!("expected RunBacktest");
        };
        dec.affinity_scope()
    };
    assert_eq!(make_bt(true), make_bt(false));

    // 3. Overflow / out-of-bounds BlobRef fails closed.
    let overflow = BlobRef {
        offset: u32::MAX - 2,
        len: 8,
    };
    assert!(overflow.bytes(lgbm_bytes).is_err());
    let oob = BlobRef {
        offset: lgbm_bytes.len() as u32,
        len: 1,
    };
    assert!(oob.bytes(lgbm_bytes).is_err());
}

#[test]
fn eval_gp_batch_uses_binary_attachment_and_protocol_v28() {
    const { assert!(crate::PROTOCOL_VERSION >= 28) };
    let fp_bytes = vec![0x78u8, 0x9c, 0x03, 0x00, 0x00, 0x00, 0x00, 0x01];
    let req = MasterToWorker::Request {
        req_id: 77,
        manifest_id: None,
        estimated_core_secs: Some(1.5),
        payload: ComputeRequest::EvalGpBatch(EvalGpBatchRequest {
            eval: EvalConfig::new("2024-01-04".parse().unwrap()),
            fp: Some(FingerprintConfig::default()),
            warmup_days: 5,
            extra_fields: vec!["close".into()],
            subperiod_count: 3,
            min_coverage_ratio: 0.7,
            max_tie_ratio: 0.4,
            min_ic_periods: 60,
            min_rank_autocorr: 0.5,
            style_gate: Default::default(),
            auto_flip_sign: true,
            items: vec![EvalGpBatchItem {
                key_id: 11,
                expr_toml: "[steps]\noutput='cs_rank(close)'".into(),
            }],
        }),
    };
    let req_frame = req.encode().unwrap();
    let MasterToWorker::Request {
        req_id,
        payload: ComputeRequest::EvalGpBatch(dec_req),
        ..
    } = MasterToWorker::decode(&req_frame).unwrap()
    else {
        panic!("expected EvalGpBatch request");
    };
    assert_eq!(req_id, 77);
    assert_eq!(dec_req.items.len(), 1);
    assert_eq!(dec_req.items[0].key_id, 11);

    let resp = WorkerToMaster::Response {
        req_id: 77,
        telemetry: Default::default(),
        stats: Default::default(),
        result: Ok(ComputeResponse::GpBatchEvaluated(EvalGpBatchOutput {
            meta: ContextMeta {
                warmup_days: 5,
                fp_config_hash: "fp_hash".into(),
                panel_scope: "cn_a:test".into(),
                expected_dims: (3, 10),
            },
            items: vec![EvalGpBatchItemResult {
                key_id: 11,
                metrics: Ok(qsuite_factor_types::gp::GpFastMetrics {
                    coverage_ratio: 0.9,
                    max_tie_ratio: 0.1,
                    ic_periods: 80,
                    rank_ic_mean: Some(0.03),
                    rank_ic_std: Some(0.08),
                    rank_ic_ann_ir: Some(1.5),
                    pos_subperiod_ratio: 0.67,
                    rank_autocorr_1d: Some(0.85),
                    viable: true,
                }),
                fingerprint: Some(WireFingerprint {
                    fp_config_hash: "fp_hash".into(),
                    data_latest_date: "2024-01-04".into(),
                    start_date: "2024-01-02".into(),
                    end_date: "2024-01-04".into(),
                    universe: "all-stock".into(),
                    neutralize: NeutralizeMode::None,
                    sample_days: 3,
                    security_count: 10,
                    coverage_ratio: 0.9,
                    encoding: crate::FingerprintEncoding::Raw,
                    expanded_len: fp_bytes.len(),
                    blob_sha256: "abc".into(),
                    data: BlobRef {
                        offset: 0,
                        len: fp_bytes.len() as u32,
                    },
                }),
            }],
            perf: Default::default(),
            batch: Default::default(),
            blobs: fp_bytes.clone(),
        })),
    };
    let resp_frame = resp.encode().unwrap();
    let (_json, raw) = decode_frame::<serde_json::Value>(&resp_frame).unwrap();
    assert_eq!(raw, fp_bytes);
    let WorkerToMaster::Response {
        result: Ok(ComputeResponse::GpBatchEvaluated(dec_resp)),
        ..
    } = WorkerToMaster::decode(&resp_frame).unwrap()
    else {
        panic!("expected GpBatchEvaluated response");
    };
    assert_eq!(dec_resp.blobs, fp_bytes);
    assert_eq!(
        dec_resp.items[0]
            .fingerprint
            .as_ref()
            .unwrap()
            .data
            .bytes(&dec_resp.blobs)
            .unwrap(),
        fp_bytes
    );

    // Optional missing GP metrics round-trip cleanly as JSON null -> None.
    let missing_gp = |metrics: qsuite_factor_types::gp::GpFastMetrics| WorkerToMaster::Response {
        req_id: 78,
        telemetry: Default::default(),
        stats: Default::default(),
        result: Ok(ComputeResponse::GpBatchEvaluated(EvalGpBatchOutput {
            meta: ContextMeta {
                warmup_days: 0,
                fp_config_hash: "fp_hash".into(),
                panel_scope: "cn_a:test".into(),
                expected_dims: (1, 1),
            },
            items: vec![EvalGpBatchItemResult {
                key_id: 1,
                metrics: Ok(metrics),
                fingerprint: None,
            }],
            perf: Default::default(),
            batch: Default::default(),
            blobs: Vec::new(),
        })),
    };
    let none_metrics = qsuite_factor_types::gp::GpFastMetrics {
        coverage_ratio: 0.5,
        max_tie_ratio: 0.2,
        ic_periods: 0,
        rank_ic_mean: None,
        rank_ic_std: None,
        rank_ic_ann_ir: None,
        pos_subperiod_ratio: 0.0,
        rank_autocorr_1d: None,
        viable: false,
    };
    let none_frame = missing_gp(none_metrics.clone()).encode().unwrap();
    let WorkerToMaster::Response {
        result: Ok(ComputeResponse::GpBatchEvaluated(decoded_none)),
        ..
    } = WorkerToMaster::decode(&none_frame).unwrap()
    else {
        panic!("expected GpBatchEvaluated");
    };
    assert_eq!(
        decoded_none.items[0].metrics.as_ref().unwrap(),
        &none_metrics
    );

    // Non-finite floats in GpFastMetrics are rejected on encode rather than emitting JSON null for f64.
    for bad in [
        qsuite_factor_types::gp::GpFastMetrics {
            coverage_ratio: f64::NAN,
            ..none_metrics.clone()
        },
        qsuite_factor_types::gp::GpFastMetrics {
            max_tie_ratio: f64::INFINITY,
            ..none_metrics.clone()
        },
        qsuite_factor_types::gp::GpFastMetrics {
            pos_subperiod_ratio: f64::NEG_INFINITY,
            ..none_metrics.clone()
        },
        qsuite_factor_types::gp::GpFastMetrics {
            rank_ic_mean: Some(f64::NAN),
            ..none_metrics.clone()
        },
        qsuite_factor_types::gp::GpFastMetrics {
            rank_ic_std: Some(f64::INFINITY),
            ..none_metrics.clone()
        },
        qsuite_factor_types::gp::GpFastMetrics {
            rank_ic_ann_ir: Some(f64::NAN),
            ..none_metrics.clone()
        },
        qsuite_factor_types::gp::GpFastMetrics {
            rank_autocorr_1d: Some(f64::NEG_INFINITY),
            ..none_metrics.clone()
        },
    ] {
        assert!(matches!(
            missing_gp(bad).encode(),
            Err(ProtoError::Invalid("non-finite GP fast metric"))
        ));
    }

    // Non-finite telemetry/stats/progress floats are sanitized before encode so decode always succeeds.
    let bad_telemetry = WorkerTelemetry {
        remaining_core_secs: f64::INFINITY,
        request_progress: BTreeMap::from([(1, f64::NAN), (2, 0.5)]),
        ..Default::default()
    };
    let bad_stats = ChunkExecStats {
        compute_core_secs: f64::NAN,
        ..Default::default()
    };
    let resp_frame = WorkerToMaster::Response {
        req_id: 79,
        telemetry: bad_telemetry.clone(),
        stats: bad_stats,
        result: Ok(ComputeResponse::RoundFinalized),
    }
    .encode()
    .unwrap();
    let WorkerToMaster::Response {
        telemetry: dec_t,
        stats: dec_s,
        ..
    } = WorkerToMaster::decode(&resp_frame).unwrap()
    else {
        panic!("expected Response");
    };
    assert_eq!(dec_t.remaining_core_secs, 0.0);
    assert_eq!(dec_t.request_progress, BTreeMap::from([(2, 0.5)]));
    assert_eq!(dec_s.compute_core_secs, 0.0);

    let prog_frame = WorkerToMaster::Progress {
        req_id: 80,
        stage: None,
        done: 1,
        total: 2,
        line: "hi".into(),
        fraction: Some(f64::INFINITY),
    }
    .encode()
    .unwrap();
    let WorkerToMaster::Progress { fraction, .. } = WorkerToMaster::decode(&prog_frame).unwrap()
    else {
        panic!("expected Progress");
    };
    assert_eq!(fraction, None);

    // Malformed Response with JSON null in a plain f64 field still yields req_id via peek helper.
    let malformed = encode_frame(
        &serde_json::json!({
            "Response": {
                "req_id": 999,
                "result": {
                    "Ok": {
                        "GpBatchEvaluated": {
                            "meta": {
                                "warmup_days": 0,
                                "fp_config_hash": "h",
                                "panel_scope": "s",
                                "expected_dims": [1, 1]
                            },
                            "items": [{
                                "key_id": 0,
                                "metrics": {
                                    "Ok": {
                                        "coverage_ratio": null,
                                        "max_tie_ratio": 0.0,
                                        "ic_periods": 0,
                                        "rank_ic_mean": null,
                                        "rank_ic_std": null,
                                        "rank_ic_ann_ir": null,
                                        "pos_subperiod_ratio": 0.0,
                                        "rank_autocorr_1d": null,
                                        "viable": false
                                    }
                                },
                                "fingerprint": null
                            }],
                            "perf": {},
                            "batch": {}
                        }
                    }
                },
                "telemetry": serde_json::to_value(WorkerTelemetry::default()).unwrap(),
                "stats": serde_json::to_value(ChunkExecStats::default()).unwrap(),
            }
        }),
        &[],
    )
    .unwrap();
    assert!(WorkerToMaster::decode(&malformed).is_err());
    assert_eq!(peek_worker_response_req_id(&malformed), Some(999));
    assert_eq!(peek_worker_response_req_id(b"corrupt"), None);
}

#[test]
fn combine_affinity_scope_tracks_winsor_clip_sigma() {
    let start = TradeDate::from_ymd(2024, 1, 2).unwrap();
    let end = TradeDate::from_ymd(2024, 1, 10).unwrap();
    let bench: SecurityId = "000300.SH".parse().unwrap();
    let mk_source = |sigma: Option<f64>| WireFactorSource::Combine {
        model_kind: qsuite_factor_types::combine::CombineModelKind::Linear,
        preprocess: FeaturePreprocess::CsZscore,
        sampling: None,
        signal_ema_halflife: Some(3.0),
        post_neutralize: None,
        feature_neutralize: None,
        winsor_clip_sigma: sigma,
        train_universe: UniverseSpec::AllStock,
        train_benchmark: bench,
        train_min_list_days: 60,
        input_exprs: vec!["[steps]\noutput='close'".into()],
        extra_exprs: vec![],
        ts_norm_window: None,
        ts_zscore_col_indices: vec![],
        leg_sources: vec![],
        model_sha256: "sha-1".into(),
        model_blob: BlobRef { offset: 0, len: 0 },
    };

    let export_req = |sigma: Option<f64>| ExportFactorScoresRequest {
        blobs: vec![],
        market_manifest: "m1".into(),
        window_start: start,
        window_end: end,
        export_start: start,
        export_end: end,
        study_universe: UniverseSpec::AllStock,
        study_benchmark: Some(bench),
        study_min_list_days: 60,
        source: mk_source(sigma),
        top_k: 10,
        bottom_k: 10,
        format: ExportScoreFormat::Parquet,
    };
    let e_none = export_req(None).affinity_scope();
    let e_25 = export_req(Some(2.5)).affinity_scope();
    let e_30 = export_req(Some(3.0)).affinity_scope();
    assert_ne!(e_none, e_25);
    assert_ne!(e_25, e_30);

    let bt_req = |sigma: Option<f64>| RunBacktestRequest {
        plugin_sha256: "plugin".into(),
        plugin_target_abi: WorkerTargetAbi::current(),
        plugin_blob: None,
        blobs: vec![],
        start_date: start,
        end_date: Some(end),
        lookback_days: 0,
        study_universe: UniverseSpec::AllStock,
        study_benchmark: Some(bench),
        study_min_list_days: 60,
        benchmark: None,
        stamp_duty: "historical".into(),
        dividend_tax: "statutory".into(),
        initial_cash: Decimal::from(1_000_000),
        subportfolios: Vec::new(),
        future_margin_rate: default_future_margin_rate(),
        future_maintenance_margin_rate: default_future_maintenance_margin_rate(),
        future_open_commission_rate: default_future_open_commission_rate(),
        future_close_yesterday_commission_rate: default_future_close_yesterday_commission_rate(),
        future_close_today_commission_rate: default_future_close_today_commission_rate(),
        future_slippage_ticks: default_future_slippage_ticks(),
        future_product_overrides: BTreeMap::new(),
        commission_rate: Decimal::ZERO,
        min_commission: Decimal::ZERO,
        etf_min_commission: Decimal::ZERO,
        transfer_fee_rate: Decimal::ZERO,
        slippage_bps: Decimal::ZERO,
        slippage_ticks: 0,
        etf_slippage_bps: None,
        etf_slippage_ticks: None,
        money_market_etf_slippage_bps: None,
        money_market_etf_slippage_ticks: None,
        risk_free_rate: Decimal::ZERO,
        holdings_attribution: false,
        market_manifest: None,
        max_volume_ratio: Decimal::ONE,
        mounted_factors: vec![WireBacktestFactor {
            slots: vec!["a".into()],
            source: mk_source(sigma),
        }],
        params: Default::default(),
    };
    let b_none = bt_req(None).affinity_scope();
    let b_25 = bt_req(Some(2.5)).affinity_scope();
    let b_30 = bt_req(Some(3.0)).affinity_scope();
    assert_ne!(b_none, b_25);
    assert_ne!(b_25, b_30);

    let mut clip_only = bt_req(Some(3.0));
    let WireFactorSource::Combine {
        signal_ema_halflife,
        ..
    } = &mut clip_only.mounted_factors[0].source
    else {
        unreachable!()
    };
    *signal_ema_halflife = None;
    assert_ne!(b_none, clip_only.affinity_scope());
    assert_ne!(b_30, clip_only.affinity_scope());
}

#[test]
fn backtest_dispatch_prefers_exact_then_a_covering_scope_for_the_pinned_model() {
    let mut req = backtest_affinity_fixture();
    req.mounted_factors.push(affinity_model());
    let wide = req.affinity_scope_for_manifest(Some("a"));
    req.market_manifest = Some("a".into());
    assert_eq!(wide, req.affinity_scope());
    let covering = format!("{wide}|2024-01-02:2024-12-31");
    let prefix = format!("{wide}|=:2024-12-31");
    let same_end = format!("{wide}|2024-01-02:=");
    let choose = |r: &RunBacktestRequest, scopes: &[&String]| {
        r.preferred_affinity_scope(r.affinity_scope(), scopes.iter().copied())
    };
    let mut narrow = req.clone();
    narrow.lookback_days = 3;
    narrow.start_date = "2024-03-01".parse().unwrap();
    assert_eq!(choose(&narrow, &[&same_end]), same_end);
    narrow.end_date = Some("2024-05-31".parse().unwrap());
    let exact = narrow.affinity_scope();
    assert_ne!(wide, exact);
    assert_eq!(choose(&narrow, &[&wide, &prefix, &same_end]), exact);
    assert_eq!(choose(&narrow, &[&covering]), covering);
    assert_eq!(
        choose(&narrow, &[&format!("{wide}|2024-03-02:2024-12-31")]),
        exact
    );
    assert_eq!(
        choose(&narrow, &[&format!("{wide}|2024-01-02:2024-05-30")]),
        exact
    );
    let annotated = format!("{exact}|2024-03-01:2024-05-31");
    assert_eq!(choose(&narrow, &[&covering, &annotated]), annotated);
    assert_eq!(choose(&narrow, &[&covering, &exact]), exact);
    assert_eq!(choose(&narrow, &[&format!("{wide}|bad")]), exact);
    narrow.start_date = req.start_date;
    assert_eq!(choose(&narrow, &[&prefix]), prefix);
    narrow.end_date = None;
    assert_eq!(choose(&narrow, &[&covering]), narrow.affinity_scope());
    req.end_date = None;
    let latest = format!("{}|2024-01-02:2024-12-31", req.affinity_scope());
    assert_eq!(choose(&narrow, &[&latest]), latest);
    narrow.market_manifest = Some("b".into());
    assert_ne!(choose(&narrow, &[&latest]), latest);
    narrow.market_manifest = Some("a".into());
    let WireFactorSource::Combine {
        model_sha256,
        model_blob,
        ..
    } = &mut narrow.mounted_factors[0].source
    else {
        unreachable!()
    };
    model_blob.offset = 40;
    model_sha256.make_ascii_uppercase();
    assert_eq!(choose(&narrow, &[&latest]), latest);
    let WireFactorSource::Combine { model_sha256, .. } = &mut narrow.mounted_factors[0].source
    else {
        unreachable!()
    };
    *model_sha256 = "cd".repeat(32);
    assert_ne!(choose(&narrow, &[&latest]), latest);
}

#[cfg(test)]
#[test]
fn market_stats_wire_round_trip_with_binary_payload() {
    let req = ComputeRequest::ComputeMarketStats(Box::new(ComputeMarketStatsRequest {
        market_manifest: "manifest-abc".into(),
        start_date: "2020-01-02".parse().unwrap(),
        end_date: "2024-12-31".parse().unwrap(),
        format: ExportScoreFormat::Parquet,
    }));
    assert_eq!(req.kind(), ComputeKind::MarketStats);
    assert!(!req.requires_lightgbm());
    assert_eq!(
        WorkerCapabilities::new(false)
            .compute_kinds
            .contains(&ComputeKind::MarketStats),
        cfg!(feature = "backtest")
    );

    let payload = b"PAR1-mock-market-stats-payload".to_vec();
    let out = ComputeResponse::MarketStatsComputed(Box::new(ComputeMarketStatsOutput {
        format: ExportScoreFormat::Parquet,
        row_count: 10,
        day_count: 10,
        total_bytes: payload.len() as u64,
        file_sha256: "deadbeef".into(),
        chunk_sizes: vec![payload.len() as u32],
        payload: payload.clone(),
    }));
    let msg = WorkerToMaster::Response {
        req_id: 7,
        result: Ok(out),
        stats: Default::default(),
        telemetry: Default::default(),
    };
    let encoded = msg.encode().unwrap();
    let decoded = WorkerToMaster::decode(&encoded).unwrap();
    match decoded {
        WorkerToMaster::Response {
            req_id: 7,
            result: Ok(ComputeResponse::MarketStatsComputed(o)),
            ..
        } => {
            assert_eq!(o.row_count, 10);
            assert_eq!(o.day_count, 10);
            assert_eq!(o.total_bytes, payload.len() as u64);
            assert_eq!(o.payload, payload);
        }
        other => panic!("unexpected decoded message: {other:?}"),
    }
}

#[cfg(test)]
#[test]
fn gru_training_units_with_latest_and_cpu_thread_helpers() {
    let mut cfg = GruTrainConfig {
        retrain_every: 120,
        ..Default::default()
    };
    cfg.gru.seeds = vec![42, 1024];

    let open = EvalConfig::new("2025-01-02".parse().unwrap());
    assert_eq!(gru_training_units(&open, &cfg), 2);
    assert_eq!(gru_training_units_with_latest(&open, &cfg, None), 2);

    let latest: TradeDate = "2026-12-25".parse().unwrap();
    // 722 calendar days * 5 / 7 = 515 weekdays -> ceil(515 / 120) = 5 folds * 2 seeds = 10.
    assert_eq!(
        gru_training_units_with_latest(&open, &cfg, Some(latest)),
        10
    );

    let mut closed = open.clone();
    closed.end = Some("2025-06-02".parse().unwrap());
    assert_eq!(
        gru_training_units_with_latest(&closed, &cfg, Some(latest)),
        gru_training_units(&closed, &cfg)
    );
    assert_eq!(gru_training_units(&closed, &cfg), 2);

    assert_eq!(gru_train_cpu_threads(&open, &cfg, 4), 4);
    assert_eq!(gru_train_cpu_threads(&closed, &cfg, 4), 2);
    assert_eq!(gru_train_cpu_threads(&open, &cfg, 0), 1);

    assert_eq!(gru_shard_cpu_threads(0, 1, &cfg, 64), 2);
    assert_eq!(gru_shard_cpu_threads(0, 2, &cfg, 64), 4);
    assert_eq!(gru_shard_cpu_threads(0, 2, &cfg, 3), 3);
}
