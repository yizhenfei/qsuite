use crate::screen::{
    MiningScreenLibrary, MiningShardProvider, RawCandidateFingerprint, RecheckShardProvider,
    SupplyGuard,
};
use crate::*;
#[cfg(any(test, feature = "test-support"))]
use qsuite_data_engine::DataEngine;
#[cfg(test)]
use qsuite_eval::FactorEvalRunTiming;
use qsuite_eval::{BatchPoolStats, EvalConfig, FactorEvalReport, FingerprintConfig};
#[cfg(any(test, feature = "test-support"))]
use qsuite_eval::{ComputePool, DedupPanelCache, default_compute_threads};
use qsuite_factor::{CheckedFactor, FactorSpec, FieldSet, check_factor_for_market};
use qsuite_factor_service::*;
use qsuite_worker_proto::{
    CandidateTiming, ComputeFingerprintsBatch, ComputeKind, ContextMeta, DedupCandidateSpec,
    EvalCandidateItem, EvalCandidatesBatch, ExactDedupBatch, ExactDedupOutput, FinalizeRoundBatch,
    LogicalScreenRequest, PortfolioPair, StreamDecision, WireCurationRep, WorkerTelemetry,
};
pub use qsuite_worker_proto::{
    DataEnginePerf, DedupBreakdownPerf, EvalBreakdownPerf, OpPerf, SlowCandidatePerf,
};
#[cfg(any(test, feature = "test-support"))]
use qsuite_worker_proto::{EphemeralPanelStash, KernelSession};
use serde_json::{Value, json};
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

const MAX_CONSECUTIVE_PARSE_ERRORS: usize = 3;
const ACCEPTED_SCAN_PAGE: usize = 256;
const MAX_GENERATION_RETRIES: usize = 8;

/// Constructs the bounded LLM conversation window: fixed system + opening user prompts
/// followed by the most recent `window_rounds` completed `(assistant, feedback_user)` pairs.
pub fn build_feedback_window_messages(
    system: &str,
    opening: &str,
    completed_rounds: &std::collections::VecDeque<(usize, String, String)>,
    window_rounds: usize,
) -> Vec<ChatMessage> {
    let take = window_rounds.max(1);
    let skip = completed_rounds.len().saturating_sub(take);
    let mut messages = Vec::with_capacity(2 + 2 * completed_rounds.len().min(take));
    messages.push(ChatMessage::system(system.to_owned()));
    messages.push(ChatMessage::user(opening.to_owned()));
    for (_, assistant, followup) in completed_rounds.iter().skip(skip) {
        messages.push(ChatMessage::assistant(assistant.clone()));
        messages.push(ChatMessage::user(followup.clone()));
    }
    messages
}
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MemoryPerf {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub field_cache_mb: Option<u64>,
    pub rss_mb: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hwm_mb: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dedup_panel_cache_mb: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dedup_panel_cache_entries: Option<usize>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RoundTiming {
    pub total_ms: u64,
    pub llm_ms: u64,
    pub ctx_ms: u64,
    pub eval_ms: u64,
    pub dedup_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data_engine: Option<DataEnginePerf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eval_breakdown: Option<EvalBreakdownPerf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dedup_breakdown: Option<DedupBreakdownPerf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory: Option<MemoryPerf>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_control: Option<MiningMemoryStats>,
}

impl RoundTiming {
    pub fn add_assign(&mut self, other: &RoundTiming) {
        self.total_ms = self.total_ms.saturating_add(other.total_ms);
        self.llm_ms = self.llm_ms.saturating_add(other.llm_ms);
        self.ctx_ms = self.ctx_ms.saturating_add(other.ctx_ms);
        self.eval_ms = self.eval_ms.saturating_add(other.eval_ms);
        self.dedup_ms = self.dedup_ms.saturating_add(other.dedup_ms);
    }
}

#[derive(Default)]
struct EvalPerfAcc {
    timings: Vec<CandidateTiming>,
    stats: BatchPoolStats,
    evaluated_candidates: usize,
    probe_variants: usize,
    probe_wall_ms: u64,
    probe_busy_sum_ms: u64,
    peak_reserved_bytes: usize,
    forward_shared_batches: usize,
    forward_prepare_ms: u64,
}

impl EvalPerfAcc {
    fn record_batch(
        &mut self,
        timings: Vec<CandidateTiming>,
        stats: BatchPoolStats,
        is_probe: bool,
    ) {
        if is_probe {
            self.probe_variants += timings.len();
            self.probe_busy_sum_ms += stats.worker_busy_sum_ms;
        } else {
            self.evaluated_candidates += timings.len();
        }
        self.stats.active_workers = self.stats.active_workers.max(stats.active_workers);
        self.stats.worker_busy_sum_ms += stats.worker_busy_sum_ms;
        self.stats.queue_wait_sum_ms += stats.queue_wait_sum_ms;
        self.stats.queue_wait_max_ms = self.stats.queue_wait_max_ms.max(stats.queue_wait_max_ms);
        self.stats.tail_idle_ms += stats.tail_idle_ms;
        self.timings.extend(timings);
    }

    fn finish(self) -> EvalBreakdownPerf {
        let mut perf = EvalBreakdownPerf::aggregate_with_probes(
            self.timings,
            self.stats,
            self.evaluated_candidates,
            self.probe_variants,
        );
        perf.probe_wall_ms = self.probe_wall_ms;
        perf.probe_busy_sum_ms = self.probe_busy_sum_ms;
        perf.batch_cache_peak_reserved_bytes = self.peak_reserved_bytes;
        perf.forward_shared_batches = self.forward_shared_batches;
        perf.forward_prepare_ms = self.forward_prepare_ms;
        perf
    }
}

fn duration_ms(duration: std::time::Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

fn elapsed_ms(t: Instant) -> u64 {
    duration_ms(t.elapsed())
}

fn timed<T>(ms: &mut u64, work: impl FnOnce() -> T) -> T {
    let start = Instant::now();
    let result = work();
    *ms = ms.saturating_add(elapsed_ms(start));
    result
}

fn batch_fields<'b>(
    config: &EvalConfig,
    specs: impl IntoIterator<Item = &'b FactorSpec>,
) -> Result<FieldSet, LlmError> {
    let mut fields = FieldSet::new();
    for spec in specs {
        fields = fields.union(&FieldSet::from_factor(
            &spec.with_param_overrides(&config.param_overrides)?,
        )?);
    }
    Ok(fields)
}

#[derive(Debug, Default)]
pub struct RoundSummary {
    pub round_no: usize,
    pub generated: usize,
    pub accepted: usize,
    pub quality_failed: usize,
    pub too_correlated: usize,
    pub hash_dup: usize,
    pub rejected_syntax: usize,
    pub usage: TokenUsage,
    pub timing: RoundTiming,
}

impl RoundSummary {
    pub fn format_log_line(&self) -> String {
        let t = &self.timing;
        let probe_ms = t.eval_breakdown.as_ref().map_or(0, |eb| eb.probe_wall_ms);
        let init_eval_ms = t.eval_ms.saturating_sub(probe_ms);
        let probe_vars = t.eval_breakdown.as_ref().map_or(0, |eb| eb.probe_variants);
        let (field_mb, field_blocks) = t
            .data_engine
            .as_ref()
            .map_or((0, 0), |e| (e.field_cache_mb, e.field_cache_blocks));
        let (cache_hits, coarse_hits, cache_mb, cache_entries) =
            t.dedup_breakdown.as_ref().map_or((0, 0, 0, 0), |db| {
                (
                    db.panel_cache_hits,
                    db.coarse_hits,
                    db.dedup_panel_cache_mb,
                    db.dedup_panel_cache_entries,
                )
            });
        let rss_suffix = t
            .memory
            .as_ref()
            .map_or_else(String::new, |m| format!(" rss={}MB", m.rss_mb));
        let sec = |ms: u64| format!("{}.{}s", ms / 1000, (ms % 1000) / 100);
        format!(
            "[round {}] gen={} acc={} qf={} corr={} dup={} err={} | total={} (llm={} ctx={} eval={} probe={} dedup={}) | probe_vars={} fcache={}MB/{} cache={}/{} ({}MB/{}){}",
            self.round_no,
            self.generated,
            self.accepted,
            self.quality_failed,
            self.too_correlated,
            self.hash_dup,
            self.rejected_syntax,
            sec(t.total_ms),
            sec(t.llm_ms),
            sec(t.ctx_ms),
            sec(init_eval_ms),
            sec(probe_ms),
            sec(t.dedup_ms),
            probe_vars,
            field_mb,
            field_blocks,
            cache_hits,
            coarse_hits,
            cache_mb,
            cache_entries,
            rss_suffix,
        )
    }
}

#[derive(Debug)]
pub struct MineRunSummary {
    pub run_id: i64,
    pub status: MiningRunStatus,
    pub rounds_completed: usize,
    pub total_generated: usize,
    pub total_accepted: usize,
    pub usage: TokenUsage,
    pub timing: RoundTiming,
    pub stop_reason: String,
}

type CreateJobRun<'a> =
    dyn Fn(CreateMiningRunInput<'_>) -> Result<MiningRunRecord, FactorServiceError> + 'a;

struct MiningJob<'a> {
    id: i64,
    create_run: &'a CreateJobRun<'a>,
}

pub struct MineOrchestrator<'a> {
    mining_arena_id: Option<i64>,
    job: Option<MiningJob<'a>>,
    backend: RefCell<Option<Box<dyn ComputeBackend + 'a>>>,
    factor_store: &'a FactorService,
    config: MineConfig,
    raw_config_toml: String,
    stop_flag: Arc<AtomicBool>,
    drain_flag: Arc<AtomicBool>,
    reset_parse_errors_on_resume: bool,
    preserve_legacy_ic_horizon: bool,
    log: Option<&'a dyn Fn(String)>,
    #[cfg(any(test, feature = "test-support"))]
    local_engine: RefCell<Option<DataEngine>>,
    #[cfg(any(test, feature = "test-support"))]
    max_eval_concurrency: usize,
    #[cfg(any(test, feature = "test-support"))]
    pool: Option<&'a ComputePool>,
    #[cfg(any(test, feature = "test-support"))]
    panel_cache: Option<&'a DedupPanelCache>,
}

#[derive(Default)]
struct RoundPerf {
    engine: DataEnginePerf,
    dedup: DedupBreakdownPerf,
    eval: EvalPerfAcc,
    coarse: std::time::Duration,
    memory: Option<MiningMemoryStats>,
}

impl RoundPerf {
    fn finish(mut self, timing: &mut RoundTiming, telemetry: WorkerTelemetry) {
        let field_cache_mb = telemetry.field_cache_used_mb;
        self.engine.field_cache_mb = field_cache_mb;
        self.engine.field_cache_blocks = telemetry.field_cache_blocks;
        let cache_entries = telemetry.dedup_cache_entries;
        let cache_mb = telemetry.dedup_cache_used_mb;
        if timing.memory_control.is_none() {
            timing.memory_control = self.memory;
        }
        self.engine.fields_loaded.sort_unstable();
        self.engine.fields_loaded.dedup();
        self.dedup.prepare_ms = self.engine.dedup_prepare_ms;

        self.dedup.coarse_ms = duration_ms(self.coarse);

        self.dedup.dedup_panel_cache_entries = cache_entries;
        self.dedup.dedup_panel_cache_mb = cache_mb;
        timing.data_engine = Some(self.engine);
        timing.eval_breakdown = Some(self.eval.finish());
        timing.dedup_breakdown = Some(self.dedup);
        let _ = (field_cache_mb, cache_mb, cache_entries);
        timing.memory = None;
    }
}
fn dedup_key(checked: &CheckedFactor, auto_flip_sign: bool) -> &str {
    if auto_flip_sign {
        &checked.canonical_hash
    } else {
        &checked.oriented_canonical_hash
    }
}

type HistoryMatches = HashMap<String, (Option<i64>, FactorStatus)>;

fn lookup_history<'a>(
    store: &FactorService,
    mining_arena_id: i64,
    candidates: impl Iterator<Item = &'a CheckedFactor>,
    auto_flip: bool,
    ic_horizon: Option<u32>,
) -> Result<HistoryMatches, LlmError> {
    let candidates: Vec<_> = candidates.collect();
    if candidates.is_empty() {
        return Ok(HistoryMatches::new());
    }
    let found =
        store.check_candidates_for_horizon(mining_arena_id, &candidates, auto_flip, ic_horizon)?;
    let mut matches = HistoryMatches::new();
    for (checked, hit) in candidates.into_iter().zip(found) {
        let Some(hit) = hit else {
            continue;
        };
        let entry = match hit {
            qsuite_factor_service::ArenaCandidateMatch::InArena { factor_id, status } => {
                let fs = match status {
                    MiningArenaFactorStatus::Accepted => FactorStatus::Accepted,
                    MiningArenaFactorStatus::Rejected => FactorStatus::Rejected,
                };
                (Some(factor_id), fs)
            }
            qsuite_factor_service::ArenaCandidateMatch::Rejected { .. } => {
                (None, FactorStatus::Rejected)
            }
        };
        matches.insert(dedup_key(checked, auto_flip).to_owned(), entry);
    }
    Ok(matches)
}

struct MiningSession<'a> {
    mining_arena_id: i64,
    enforce_arena_ic_horizon: bool,
    market: String,
    perf: RoundPerf,
    backend: &'a mut dyn ComputeBackend,
    stop: &'a AtomicBool,
    seen_generation: i64,
    accepted_meta: BTreeMap<i64, (String, usize)>,
    /// Accepted arena factors whose AST warmup exceeds `context.warmup_days` (or whose stored
    /// fingerprint dimensions cannot be aligned into the current `CurateScreen` context). They
    /// bypass `ComputeFingerprints` backfill at the lower warmup and go directly to `ExactDedup`.
    direct_exact_accepted: BTreeSet<i64>,
    /// External factor IDs concurrently accepted into this arena AFTER `prepare_dedup_gate`
    /// finished for the current round. Tracked at session level so every remaining candidate in
    /// the round independently checks any external delta it has not yet verified.
    round_external_delta: BTreeSet<i64>,
    screen_lib: MiningScreenLibrary,
    portfolios: BTreeMap<i64, PortfolioPair>,
    corrs: HashMap<(usize, usize), f64>,
    invalidated: Vec<i64>,
    cleanup: HashMap<(String, usize), Vec<String>>,
    eval: Option<EvalConfig>,
    ts_eval: Option<(Vec<String>, qsuite_eval::TimeSeriesEvalConfig)>,
    style_gate: StyleGateConfig,
    arena_gate: Option<ArenaAdmissionGate>,
    fp: FingerprintConfig,
    context: Option<ContextMeta>,
    round_accepted: HashMap<usize, (String, i64)>,
    round_fields: FieldSet,
    hashes: HistoryMatches,
}

fn build_crypto_ts_eval(
    range: &MiningArenaRecord,
) -> Result<(Vec<String>, qsuite_eval::TimeSeriesEvalConfig), LlmError> {
    let interval = range
        .bar_interval
        .parse::<qsuite_core::BarInterval>()
        .map_err(|e| LlmError::Config(format!("invalid bar_interval: {e}")))?;
    let start_date = chrono::NaiveDate::parse_from_str(&range.start_date, "%Y-%m-%d")
        .map_err(|e| LlmError::Config(format!("invalid start_date: {e}")))?;
    let end_date = chrono::NaiveDate::parse_from_str(&range.end_date, "%Y-%m-%d")
        .map_err(|e| LlmError::Config(format!("invalid end_date: {e}")))?;
    let start_time_ms = start_date
        .and_hms_opt(0, 0, 0)
        .ok_or_else(|| LlmError::Config("invalid start_date boundary".into()))?
        .and_utc()
        .timestamp_millis();
    let end_time_ms = end_date
        .succ_opt()
        .and_then(|d| d.and_hms_opt(0, 0, 0))
        .ok_or_else(|| LlmError::Config("invalid end_date boundary".into()))?
        .and_utc()
        .timestamp_millis()
        - 1;
    if start_time_ms > end_time_ms {
        return Err(LlmError::Config(format!(
            "start_time_ms ({start_time_ms}) exceeds end_time_ms ({end_time_ms})"
        )));
    }
    let exec_price = range
        .exec_price
        .parse::<qsuite_eval::ExecPriceMode>()
        .map_err(|e| LlmError::Config(format!("invalid exec_price: {e}")))?;
    let ts_cfg = qsuite_eval::TimeSeriesEvalConfig {
        interval,
        start_time_ms,
        end_time_ms: Some(end_time_ms),
        fee_bps: range.fee_bps,
        exec_price,
        ..qsuite_eval::TimeSeriesEvalConfig::new(interval, start_time_ms)
    };
    ts_cfg
        .validate()
        .map_err(|e| LlmError::Config(e.to_string()))?;
    Ok((vec![range.universe.clone()], ts_cfg))
}

pub(crate) enum Precheck {
    Rejected(RejectedCandidate),
    Ready(Box<PendingCandidate>),
}

type AttemptHashes<'a> = Option<(&'a str, &'a str)>;

type AttemptOutcome = (MiningOutcome, RoundFeedbackItem);

pub(crate) struct RejectedCandidate {
    pub(crate) outcome: MiningOutcome,
    factor_id: Option<i64>,
    expr_hash: Option<String>,
    canonical_hash: Option<String>,
    detail: Value,
    feedback: SanitizedOutcome,
}

impl RejectedCandidate {
    fn duplicate(
        (id, status): (Option<i64>, FactorStatus),
        hash: &str,
        canonical_hash: &str,
    ) -> Self {
        Self {
            outcome: MiningOutcome::HashDup,
            factor_id: id,
            expr_hash: Some(hash.into()),
            canonical_hash: Some(canonical_hash.into()),
            detail: Value::Null,
            feedback: SanitizedOutcome::ExactDuplicate {
                previous_status: status.to_string(),
            },
        }
    }

    fn invalid(outcome: MiningOutcome, error: qsuite_factor::FactorError) -> Self {
        let error = error.to_string();
        Self {
            outcome,
            factor_id: None,
            expr_hash: None,
            canonical_hash: None,
            detail: json!(error),
            feedback: SanitizedOutcome::SyntaxOrTypeError { error },
        }
    }

    fn too_complex(checked: &CheckedFactor, failures: Vec<ComplexityFailure>) -> Self {
        let reasons: Vec<_> = failures
            .iter()
            .map(|failure| format!("{failure:?}"))
            .collect();
        Self {
            outcome: MiningOutcome::ComplexityExceeded,
            factor_id: None,
            expr_hash: Some(checked.expr_hash.clone()),
            canonical_hash: Some(checked.canonical_hash.clone()),
            detail: json!(reasons),
            feedback: SanitizedOutcome::TooComplex { reasons },
        }
    }
}

struct QualityEvaluation {
    report: FactorEvalReport,
    verdict: QualityVerdict,
    style_failures: Vec<StyleFailure>,
    health: qsuite_eval::SignalHealthSummary,
    universe_avg: f64,
    fingerprint: Option<RawCandidateFingerprint>,
}

pub(crate) struct PendingCandidate {
    spec: FactorSpec,
    checked: CheckedFactor,
    expr_toml: String,
    unflipped_toml: Option<String>,
    rebound_to_stored_expr: bool,
    raw_rank_ic_mean: Option<f64>,
    probe_screened_out: bool,
    probe_audit: Option<WindowProbeAudit>,
    probe_style_failures: BTreeMap<i64, Vec<StyleFailure>>,
    task_restricted_probe: bool,
    evaluation: Option<Result<QualityEvaluation, LlmError>>,
    conflicts: Vec<(i64, f64)>,
    earlier: Vec<usize>,
}

#[derive(Default)]
struct RecordedRound {
    candidates: Vec<GeneratedCandidate>,
    feedback: Vec<RoundFeedbackItem>,
    assistant_response: Option<String>,
    accepted: usize,
    quality_failed: usize,
    too_correlated: usize,
    hash_dup: usize,
    rejected_syntax: usize,
}

enum PendingAssistantOutcome {
    Valid(Vec<GeneratedCandidate>),
    ParseError(String),
}

struct PendingAssistantRound {
    content: String,
    outcome: PendingAssistantOutcome,
    usage: TokenUsage,
    llm_ms: u64,
    user_followup: Option<String>,
}

impl RecordedRound {
    fn assistant_content(&self) -> String {
        self.assistant_response
            .clone()
            .unwrap_or_else(|| json!({"candidates": self.candidates}).to_string())
    }
}

#[derive(Default, serde::Serialize)]
struct ConversationSnapshot<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    opening_prompt: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    assistant_response: Option<&'a str>,
}

fn legacy_feedback(
    mining_arena_id: i64,
    store: &FactorService,
    attempt: &MiningAttemptRecord,
    diagnostic: &Value,
) -> Result<SanitizedOutcome, LlmError> {
    let detail = &diagnostic["detail"];
    let feedback = &diagnostic["feedback"]["outcome"]["details"];
    let outcome = match attempt.outcome {
        MiningOutcome::Accepted => SanitizedOutcome::Accepted,
        MiningOutcome::ParseError | MiningOutcome::TypeError => {
            SanitizedOutcome::SyntaxOrTypeError {
                error: detail
                    .as_str()
                    .map_or_else(|| attempt.outcome.to_string(), str::to_owned),
            }
        }
        MiningOutcome::ComplexityExceeded => SanitizedOutcome::TooComplex {
            reasons: serde_json::from_value(detail.clone()).unwrap_or_default(),
        },
        MiningOutcome::HashDup => SanitizedOutcome::ExactDuplicate {
            previous_status: match attempt.factor_id {
                Some(id) => store
                    .get_factor_in_arena(mining_arena_id, &id.to_string())?
                    .status
                    .to_string(),
                None => "unknown".into(),
            },
        },
        MiningOutcome::TooCorrelated => SanitizedOutcome::from_correlated_conflict(
            match detail["conflict_id"].as_i64() {
                Some(id) => store
                    .get_factor_in_arena(mining_arena_id, &id.to_string())?
                    .expr_toml
                    .unwrap_or_default(),
                None => String::new(),
            },
            detail["corr"].as_f64().unwrap_or_default(),
        ),
        MiningOutcome::QualityFailed => {
            serde_json::from_value(json!({"kind": "quality_failed", "details": {
                "coverage": feedback["coverage_bucket"].as_str().unwrap_or("low"),
                "stability": feedback["stability_bucket"].as_str().unwrap_or("low"),
                "failed_checks": detail["failures"].as_array().cloned().unwrap_or_default(),
                "style_failures": detail["style_failures"].as_array().cloned().unwrap_or_default(),
            }}))
            .map_err(|error| LlmError::Parse(error.to_string()))?
        }
    };
    Ok(outcome)
}

#[cfg(test)]
pub(crate) fn precheck_candidate_for_market(
    market: qsuite_core::MarketDomain,
    raw: &str,
    complexity_gate: &ComplexityGateConfig,
) -> Result<Precheck, LlmError> {
    precheck_candidate_for_market_with_exclusions(market, raw, complexity_gate, &HashSet::new())
}

pub(crate) fn precheck_candidate_for_market_with_exclusions(
    market: qsuite_core::MarketDomain,
    raw: &str,
    complexity_gate: &ComplexityGateConfig,
    excluded_field_groups: &HashSet<qsuite_factor::FieldGroup>,
) -> Result<Precheck, LlmError> {
    use MiningOutcome::*;
    let mut expr_toml = raw.to_owned();
    let spec = match FactorSpec::parse_toml(raw) {
        Ok(spec) => spec,
        Err(error @ qsuite_factor::FactorError::TomlParse(_)) => {
            match normalize_expr_toml(raw).and_then(|normalized| {
                FactorSpec::parse_toml(&normalized)
                    .ok()
                    .map(|spec| (normalized, spec))
            }) {
                Some((normalized, spec)) => {
                    expr_toml = normalized;
                    spec
                }
                None => {
                    return Ok(Precheck::Rejected(RejectedCandidate::invalid(
                        ParseError, error,
                    )));
                }
            }
        }
        Err(error) => {
            return Ok(Precheck::Rejected(RejectedCandidate::invalid(
                ParseError, error,
            )));
        }
    };
    if let Err(error) = spec.reject_builtin_shadowing(market) {
        return Ok(Precheck::Rejected(RejectedCandidate::invalid(
            ParseError, error,
        )));
    }
    let checked = match check_factor_for_market(&spec, market) {
        Ok(checked) => checked,
        Err(error) => {
            return Ok(Precheck::Rejected(RejectedCandidate::invalid(
                TypeError, error,
            )));
        }
    };
    if !excluded_field_groups.is_empty() {
        let hit: Vec<&'static str> = checked
            .field_groups
            .iter()
            .filter(|g| excluded_field_groups.contains(g))
            .map(|g| g.as_str())
            .collect();
        if !hit.is_empty() {
            let error = format!(
                "disallowed field group(s): {}; excluded by mining config",
                hit.join(", ")
            );
            return Ok(Precheck::Rejected(RejectedCandidate {
                outcome: TypeError,
                factor_id: None,
                expr_hash: Some(checked.expr_hash),
                canonical_hash: Some(checked.canonical_hash),
                detail: json!(error),
                feedback: SanitizedOutcome::SyntaxOrTypeError { error },
            }));
        }
    }
    if let Err(failures) = check_complexity_gate(&spec, complexity_gate) {
        let reasons: Vec<_> = failures
            .iter()
            .map(|failure| format!("{failure:?}"))
            .collect();
        return Ok(Precheck::Rejected(RejectedCandidate {
            outcome: ComplexityExceeded,
            factor_id: None,
            expr_hash: Some(checked.expr_hash),
            canonical_hash: Some(checked.canonical_hash),
            detail: json!(reasons),
            feedback: SanitizedOutcome::TooComplex { reasons },
        }));
    }
    Ok(Precheck::Ready(Box::new(PendingCandidate::new(
        spec, checked, expr_toml,
    ))))
}

impl<'a> MineOrchestrator<'a> {
    pub fn new(
        factor_store: &'a FactorService,
        config: MineConfig,
        raw_config_toml: String,
        stop_flag: Arc<AtomicBool>,
        backend: impl ComputeBackend + 'a,
    ) -> Self {
        Self {
            mining_arena_id: None,
            job: None,
            backend: RefCell::new(Some(Box::new(backend))),
            factor_store,
            config,
            raw_config_toml,
            stop_flag,
            drain_flag: Arc::new(AtomicBool::new(false)),
            reset_parse_errors_on_resume: false,
            preserve_legacy_ic_horizon: false,
            log: None,
            #[cfg(any(test, feature = "test-support"))]
            local_engine: RefCell::new(None),
            #[cfg(any(test, feature = "test-support"))]
            max_eval_concurrency: default_compute_threads(),
            #[cfg(any(test, feature = "test-support"))]
            #[cfg(any(test, feature = "test-support"))]
            pool: None,
            #[cfg(any(test, feature = "test-support"))]
            panel_cache: None,
        }
    }

    pub fn for_dry_run(
        factor_store: &'a FactorService,
        config: MineConfig,
        raw_config_toml: String,
    ) -> Self {
        Self {
            mining_arena_id: None,
            job: None,
            backend: RefCell::new(None),
            factor_store,
            config,
            raw_config_toml,
            stop_flag: Arc::new(AtomicBool::new(false)),
            drain_flag: Arc::new(AtomicBool::new(false)),
            reset_parse_errors_on_resume: false,
            preserve_legacy_ic_horizon: false,
            log: None,
            #[cfg(any(test, feature = "test-support"))]
            local_engine: RefCell::new(None),
            #[cfg(any(test, feature = "test-support"))]
            max_eval_concurrency: default_compute_threads(),
            #[cfg(any(test, feature = "test-support"))]
            #[cfg(any(test, feature = "test-support"))]
            pool: None,
            #[cfg(any(test, feature = "test-support"))]
            panel_cache: None,
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn with_local_engine(
        engine: impl Into<DataEngine>,
        factor_store: &'a FactorService,
        config: MineConfig,
        raw_config_toml: String,
        stop_flag: Arc<AtomicBool>,
    ) -> Self {
        Self {
            mining_arena_id: None,
            job: None,
            backend: RefCell::new(None),
            factor_store,
            config,
            raw_config_toml,
            stop_flag,
            drain_flag: Arc::new(AtomicBool::new(false)),
            reset_parse_errors_on_resume: false,
            preserve_legacy_ic_horizon: false,
            log: None,
            local_engine: RefCell::new(Some(engine.into())),
            max_eval_concurrency: default_compute_threads(),
            pool: None,
            panel_cache: None,
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn with_compute_backend(mut self, backend: impl ComputeBackend + 'a) -> Self {
        self.backend = RefCell::new(Some(Box::new(backend)));
        self
    }
    pub fn with_mining_arena_id(self, arena_id: i64) -> Self {
        self.with_optional_mining_arena_id(Some(arena_id))
    }

    pub fn with_optional_mining_arena_id(mut self, arena_id: Option<i64>) -> Self {
        self.mining_arena_id = arena_id;
        self
    }

    pub fn with_job(mut self, id: i64, create_run: &'a CreateJobRun<'a>) -> Self {
        self.job = Some(MiningJob { id, create_run });
        self
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn with_dedup_panel_cache(mut self, cache: &'a DedupPanelCache) -> Self {
        self.panel_cache = Some(cache);
        self
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn with_compute_pool(mut self, pool: &'a ComputePool) -> Self {
        self.pool = Some(pool);
        self
    }
    pub fn with_log(mut self, log: &'a dyn Fn(String)) -> Self {
        self.log = Some(log);
        self
    }

    pub fn with_drain_flag(mut self, drain_flag: Arc<AtomicBool>) -> Self {
        self.drain_flag = drain_flag;
        self
    }

    pub fn with_reset_parse_errors(mut self, reset: bool) -> Self {
        self.reset_parse_errors_on_resume = reset;
        self
    }

    pub fn with_preserve_legacy_ic_horizon(mut self, preserve: bool) -> Self {
        self.preserve_legacy_ic_horizon = preserve;
        self
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn with_max_eval_concurrency(mut self, n: usize) -> Self {
        self.max_eval_concurrency = n.max(1);
        self
    }
}

impl<'a> MineOrchestrator<'a> {
    fn audit_config_toml(&self) -> Result<String, LlmError> {
        let Ok(mut raw) = self.raw_config_toml.parse::<toml::Table>() else {
            return Ok(self.raw_config_toml.clone());
        };
        let mut changed = raw
            .get_mut("llm")
            .and_then(toml::Value::as_table_mut)
            .and_then(|llm| llm.remove("api_key"))
            .is_some();
        if !self.config.style_gate.is_empty() {
            let style = toml::Value::try_from(self.config.style_gate)
                .map_err(|e| LlmError::Config(e.to_string()))?;
            if raw.get("style_gate") != Some(&style) {
                raw.insert("style_gate".into(), style);
                changed = true;
            }
        }
        if changed {
            return toml::to_string(&raw).map_err(|e| LlmError::Config(e.to_string()));
        }
        Ok(self.raw_config_toml.clone())
    }

    fn crowded_list(&self, mining_arena_id: i64) -> Result<Vec<SanitizedCrowdedEntry>, LlmError> {
        Ok(self
            .factor_store
            .list_crowded_accepted_factors_in_arena(
                mining_arena_id,
                self.config.llm.crowded_library_limit,
            )?
            .into_iter()
            .map(|entry| SanitizedCrowdedEntry {
                expr_preview: entry.expr_toml,
                blocked_count: entry.blocked_count,
            })
            .collect())
    }

    fn avoid_list(&self, mining_arena_id: i64) -> Result<Vec<SanitizedAvoidEntry>, LlmError> {
        let limit = self.config.llm.rejected_avoid_limit;
        let fetch_limit = limit.saturating_mul(8).max(200);
        let raw = self
            .factor_store
            .list_rejected_avoid_candidates_in_arena(mining_arena_id, fetch_limit)?;
        Ok(crate::prompt_memory::diversify_avoid_list(raw, limit)
            .into_iter()
            .map(|entry| SanitizedAvoidEntry {
                expr_preview: entry.expr_toml,
                reason: entry.reason,
                repeat_count: entry.dup_count,
            })
            .collect())
    }

    fn opening_prompt(
        &self,
        mining_arena_id: i64,
        market: qsuite_core::MarketDomain,
        universe: &str,
        style: &StyleGateConfig,
    ) -> Result<String, LlmError> {
        let llm = &self.config.llm;
        let mut coverage = LibraryCoverageStats::empty_for_market_with_exclusions(
            market,
            llm.exclude_market_specific_fields,
            universe,
            &llm.exclude_field_groups,
        );
        let mut after_id = i64::MIN;
        loop {
            let page = self.factor_store.scan_accepted_expr_page_in_arena(
                mining_arena_id,
                after_id,
                ACCEPTED_SCAN_PAGE,
            )?;
            if page.is_empty() {
                break;
            }
            for (id, expr_toml) in page {
                after_id = id;
                coverage.record_expr_toml(&expr_toml);
            }
        }
        // Targeted proposals already include the effective limits in the stored brief.
        let mut extra = llm.extra_prompt.clone().unwrap_or_default();
        if !style.is_empty() {
            let constraints = crate::prompt::style_constraints(style);
            if !extra.trim_end().ends_with(&constraints) {
                if !extra.is_empty() {
                    extra.push('\n');
                }
                extra.push_str("Required style limits are ");
                extra.push_str(&constraints);
            }
            extra.push_str("\nIn style_failures, low_corr_* means below the minimum, high_corr_* above the maximum, and high_abs_corr_* above the absolute limit. Missing metrics fail the configured checks.");
        }
        Ok(build_opening_user_prompt_for_market_with_exclusions(
            market,
            llm.batch_size,
            (!extra.is_empty()).then_some(extra.as_str()),
            &coverage,
            &self.crowded_list(mining_arena_id)?,
            &self.avoid_list(mining_arena_id)?,
            &llm.exclude_field_groups,
        ))
    }

    fn resolve_range(&self, id: i64) -> Result<MiningArenaRecord, LlmError> {
        Ok(self.factor_store.get_mining_arena(&id.to_string())?.arena)
    }

    pub fn build_dry_run_prompt(&self) -> Result<(String, String), LlmError> {
        let arena_id = self
            .mining_arena_id
            .ok_or_else(|| LlmError::Config("mining_arena_id is required".into()))?;
        let range = self.resolve_range(arena_id)?;
        let market = range
            .market
            .parse::<qsuite_core::MarketDomain>()
            .map_err(|e| LlmError::Config(e.to_string()))?;
        let bar_interval = range.bar_interval.parse::<qsuite_core::BarInterval>().ok();
        let mut style = self.config.style_gate;
        style
            .validate_for_market(market, &range.universe)
            .map_err(LlmError::Config)?;
        style.tighten(range.style_gate());
        style
            .validate_for_market(market, &range.universe)
            .map_err(LlmError::Config)?;
        Ok((
            crate::prompt::build_system_prompt_for_market_with_auto_flip(
                &self.config.llm,
                &self.config.complexity_gate,
                &self.config.window_probe,
                market,
                &range.universe,
                bar_interval,
                self.config.quality_gate.auto_flip_sign,
            ),
            self.opening_prompt(range.id, market, &range.universe, &style)?,
        ))
    }

    pub fn run(
        &mut self,
        provider: &dyn LlmProvider,
        resume_run_id: Option<i64>,
        on_round: Option<&mut dyn FnMut(&RoundSummary)>,
    ) -> Result<MineRunSummary, LlmError> {
        self.run_with_hooks(provider, resume_run_id, None, on_round)
    }

    pub fn run_with_hooks(
        &mut self,
        provider: &dyn LlmProvider,
        resume_run_id: Option<i64>,
        on_start: Option<&mut dyn FnMut(i64)>,
        mut on_round: Option<&mut dyn FnMut(&RoundSummary)>,
    ) -> Result<MineRunSummary, LlmError> {
        let store = self.factor_store;
        let existing = resume_run_id
            .map(|id| store.get_mining_run(id))
            .transpose()?;
        let previous = existing.as_ref().map(|run| run.mining_arena_id);
        if self
            .mining_arena_id
            .zip(previous)
            .is_some_and(|(selected, original)| selected != original)
        {
            return Err(LlmError::Config(
                "resume_run_id belongs to a different mining range".into(),
            ));
        }
        let arena_id = self
            .mining_arena_id
            .or(previous)
            .ok_or_else(|| LlmError::Config("mining_arena_id is required".into()))?;
        let range = self.resolve_range(arena_id)?;
        if range.status != MiningArenaStatus::Active {
            return Err(FactorServiceError::Conflict(format!(
                "mining range {:?} is archived and read-only",
                range.name
            ))
            .into());
        }
        if let Some(end) = self.config.eval.end_date.as_deref()
            && end > range.end_date.as_str()
        {
            return Err(FactorServiceError::InvalidInput(format!(
                "eval.end_date {end} exceeds mining range end_date {}",
                range.end_date
            ))
            .into());
        }
        self.config.eval.start_date = range.start_date.clone();
        self.config.eval.end_date = Some(range.end_date.clone());
        self.config.eval.universe = range.universe.clone();
        self.config.eval.benchmark = Some(range.benchmark.clone());
        self.config.eval.min_list_days = range.min_list_days;
        self.config.eval.neutralize = Some(range.neutralize.clone());
        self.config.eval.exec_price = range.exec_price.clone();
        self.config.eval.fee_bps = qsuite_factor_types::eval::normalize_fee_bps(range.fee_bps);
        let legacy_horizon_run = (existing.is_some() || self.preserve_legacy_ic_horizon)
            && self.config.eval.ic_horizon != range.ic_horizon as usize;
        if !legacy_horizon_run {
            self.config.eval.ic_horizon = range.ic_horizon as usize;
        }
        let arena_market = range
            .market
            .parse::<qsuite_core::MarketDomain>()
            .map_err(|e| LlmError::Config(e.to_string()))?;
        self.config.validate_for_market(arena_market)?;
        range.enforce_quality_gate_floors(&mut self.config.quality_gate);
        self.config.style_gate.tighten(range.style_gate());
        self.config.validate_for_market(arena_market)?;
        let mut backend = self.backend.borrow_mut();
        #[cfg(any(test, feature = "test-support"))]
        let mut local_data = self.local_engine.borrow_mut();
        #[cfg(any(test, feature = "test-support"))]
        let stash = EphemeralPanelStash::default();
        let config_hash = self.config.config_hash();
        let mut run = match existing {
            Some(run) => run,
            None => {
                let input = CreateMiningRunInput {
                    model: &self.config.llm.model,
                    endpoint: &self.config.llm.endpoint,
                    config_hash: &config_hash,
                    config_toml: &self.audit_config_toml()?,
                };
                match &self.job {
                    Some(job) => (job.create_run)(input)?,
                    None => store.create_mining_run_in_arena(range.id, input)?,
                }
            }
        };
        if run.config_hash != config_hash {
            return Err(LlmError::Config("resume config hash mismatch".into()));
        }
        if let Some(callback) = on_start {
            callback(run.id);
        }
        run.status = MiningRunStatus::Running;
        let mut usage = TokenUsage {
            prompt_tokens: run.prompt_tokens,
            cached_tokens: 0,
            prompt_cache_miss_tokens: None,
            completion_tokens: run.completion_tokens,
            reported_cost: None,
        };
        let mut run_timing = RoundTiming::default();
        let result: Result<&str, LlmError> = (|| {
            save_run(store, &run, usage)?;
            let dedup_gate = &self.config.dedup_gate;
            #[cfg(any(test, feature = "test-support"))]
            let local_pool;
            #[cfg(any(test, feature = "test-support"))]
            let local_cache;
            #[cfg(any(test, feature = "test-support"))]
            let curation;
            #[cfg(any(test, feature = "test-support"))]
            let mut local;
            let compute: &mut dyn ComputeBackend = match &mut *backend {
                Some(b) => b.as_mut(),
                None => {
                    #[cfg(any(test, feature = "test-support"))]
                    {
                        let data = local_data.as_mut().ok_or_else(|| {
                            LlmError::Config("mining orchestrator missing compute backend".into())
                        })?;
                        let pool = match self.pool {
                            Some(pool) => pool,
                            None => {
                                local_pool = ComputePool::new(self.max_eval_concurrency);
                                &local_pool
                            }
                        };
                        let panel_cache = match self.panel_cache {
                            Some(cache) => cache,
                            None => {
                                local_cache = DedupPanelCache::default();
                                &local_cache
                            }
                        };
                        curation = Default::default();
                        local = KernelSession {
                            lgbm_library_path: None,
                            crypto_store: None,
                            crypto_manifest: None,
                            data,
                            pool,
                            broker: None,
                            panel_cache,
                            stash: &stash,
                            curation: &curation,
                            scratch: None,
                            combine_memory_limit_bytes: None,
                            gru_memory_limit_bytes: None,
                        };
                        &mut local
                    }
                    #[cfg(not(any(test, feature = "test-support")))]
                    {
                        return Err(LlmError::Config(
                            "mining orchestrator missing compute backend".into(),
                        ));
                    }
                }
            };
            let (session_eval, session_ts_eval) = match arena_market {
                qsuite_core::MarketDomain::CnA => (Some(self.config.eval.to_eval_config()?), None),
                qsuite_core::MarketDomain::Crypto => (None, Some(build_crypto_ts_eval(&range)?)),
            };
            let mut session = MiningSession {
                mining_arena_id: range.id,
                enforce_arena_ic_horizon: !legacy_horizon_run,
                market: range.market.clone(),
                perf: RoundPerf::default(),
                backend: compute,
                stop: &self.stop_flag,
                seen_generation: store.arena_accepted_generation(range.id)?,
                accepted_meta: BTreeMap::new(),
                direct_exact_accepted: BTreeSet::new(),
                round_external_delta: BTreeSet::new(),
                screen_lib: MiningScreenLibrary::default(),
                portfolios: Default::default(),
                corrs: Default::default(),
                cleanup: Default::default(),
                invalidated: vec![],
                eval: session_eval,
                ts_eval: session_ts_eval,
                style_gate: self.config.style_gate,
                arena_gate: range.admission_gate(),
                fp: FingerprintConfig {
                    sample_days: dedup_gate.sample_days,
                    coarse_margin: dedup_gate.coarse_margin,
                    low_coverage_fallback: dedup_gate.low_coverage_fallback,
                },
                context: None,
                round_accepted: HashMap::new(),
                round_fields: FieldSet::new(),
                hashes: HashMap::new(),
            };
            let llm = &self.config.llm;
            let window_rounds = self.config.llm.feedback_window_rounds.max(1);
            let min_window_round = run.rounds_completed.saturating_sub(window_rounds) + 1;
            let mut rounds: BTreeMap<_, RecordedRound> = BTreeMap::new();
            let mut persisted_opening = None;
            if resume_run_id.is_some() {
                persisted_opening = store.first_mining_opening_prompt(run.id)?;
                for attempt in store.list_mining_attempts_from_round(run.id, min_window_round)? {
                    let diagnostic: Value =
                        serde_json::from_str(&attempt.diagnostic_json).unwrap_or_default();
                    if let Some(opening) = diagnostic["conversation"]["opening_prompt"].as_str() {
                        persisted_opening.get_or_insert_with(|| opening.to_owned());
                    }
                    let round = rounds.entry(attempt.round_no).or_default();
                    if let Some(response) =
                        diagnostic["conversation"]["assistant_response"].as_str()
                    {
                        round.assistant_response = Some(response.to_owned());
                    }
                    match attempt.outcome {
                        MiningOutcome::Accepted => round.accepted += 1,
                        MiningOutcome::QualityFailed => round.quality_failed += 1,
                        MiningOutcome::TooCorrelated => round.too_correlated += 1,
                        MiningOutcome::HashDup => round.hash_dup += 1,
                        _ => round.rejected_syntax += 1,
                    }
                    let feedback = match serde_json::from_value::<RoundFeedbackItem>(
                        diagnostic["feedback"].clone(),
                    ) {
                        Ok(item) => item,
                        Err(_) => RoundFeedbackItem {
                            candidate_index: attempt.candidate_index,
                            name: diagnostic["candidate_name"]
                                .as_str()
                                .map(str::trim)
                                .filter(|name| !name.is_empty())
                                .map(str::to_owned),
                            outcome: legacy_feedback(range.id, store, &attempt, &diagnostic)?,
                        },
                    };
                    round.feedback.push(feedback);
                    round.candidates.push(GeneratedCandidate {
                        name: diagnostic["candidate_name"].as_str().map(str::to_owned),
                        hypothesis: attempt.hypothesis.unwrap_or_default(),
                        expr_toml: attempt.raw_expr_toml,
                        parent_refs: Vec::new(),
                    });
                }
            }
            let mut save_opening = persisted_opening.is_none();
            let opening = match persisted_opening {
                Some(opening) => opening,
                None => self.opening_prompt(
                    range.id,
                    arena_market,
                    &range.universe,
                    &self.config.style_gate,
                )?,
            };
            let batch_size = llm.batch_size;
            let bar_interval = range.bar_interval.parse::<qsuite_core::BarInterval>().ok();
            let system = crate::prompt::build_system_prompt_for_market_with_auto_flip(
                llm,
                &self.config.complexity_gate,
                &self.config.window_probe,
                arena_market,
                &range.universe,
                bar_interval,
                self.config.quality_gate.auto_flip_sign,
            );
            let record_prompt = |round_no, seq, role, content: &str| {
                store.record_mining_message(CreateMiningMessageInput {
                    run_id: run.id,
                    round_no,
                    seq,
                    role,
                    content,
                    reasoning_content: None,
                    parse_error: None,
                    prompt_tokens: None,
                    cached_tokens: None,
                    completion_tokens: None,
                    llm_ms: None,
                })
            };
            let (persisted_messages, max_persisted_seq) = if resume_run_id.is_some() {
                store.list_recent_mining_messages_for_resume(
                    run.id,
                    run.rounds_completed,
                    window_rounds,
                )?
            } else {
                (Vec::new(), 0)
            };
            let mut pending_assistant_by_round: HashMap<usize, PendingAssistantRound> =
                HashMap::new();
            if resume_run_id.is_some() {
                let mut user_followup_by_round: HashMap<usize, String> = HashMap::new();
                for msg in &persisted_messages {
                    if msg.round_no > 0 && msg.role == MiningMessageRole::User {
                        user_followup_by_round.insert(msg.round_no, msg.content.clone());
                    }
                }
                for msg in &persisted_messages {
                    if msg.round_no > run.rounds_completed
                        && msg.role == MiningMessageRole::Assistant
                    {
                        let outcome = if let Some(err) = &msg.parse_error {
                            PendingAssistantOutcome::ParseError(err.clone())
                        } else {
                            match parse_candidates_response(&msg.content) {
                                Ok(parsed_candidates) => {
                                    PendingAssistantOutcome::Valid(parsed_candidates)
                                }
                                Err(err) => PendingAssistantOutcome::ParseError(err.to_string()),
                            }
                        };
                        pending_assistant_by_round.insert(
                            msg.round_no,
                            PendingAssistantRound {
                                content: msg.content.clone(),
                                outcome,
                                usage: TokenUsage {
                                    prompt_tokens: msg.prompt_tokens.unwrap_or(0),
                                    cached_tokens: msg.cached_tokens.unwrap_or(0),
                                    prompt_cache_miss_tokens: None,
                                    completion_tokens: msg.completion_tokens.unwrap_or(0),
                                    reported_cost: None,
                                },
                                llm_ms: msg.llm_ms.unwrap_or(0),
                                user_followup: user_followup_by_round.remove(&msg.round_no),
                            },
                        );
                    }
                }
            }
            let mut next_seq = if resume_run_id.is_some() {
                max_persisted_seq + 1
            } else {
                record_prompt(0, 1, MiningMessageRole::System, &system)?;
                record_prompt(0, 2, MiningMessageRole::User, &opening)?;
                3
            };
            let mut completed_window: std::collections::VecDeque<(usize, String, String)> =
                std::collections::VecDeque::with_capacity(window_rounds);
            for round_no in min_window_round..=run.rounds_completed {
                let Some(round) = rounds.remove(&round_no) else {
                    continue;
                };
                completed_window.push_back((
                    round_no,
                    round.assistant_content(),
                    build_followup_user_prompt(round_no, batch_size, &round.feedback),
                ));
            }
            let mut messages =
                build_feedback_window_messages(&system, &opening, &completed_window, window_rounds);
            if resume_run_id.is_some() {
                let (persisted_attempts, persisted_accepted) =
                    store.count_mining_attempts(run.id)?;
                run.total_generated = persisted_attempts;
                run.total_accepted = persisted_accepted;
                let (persisted_prompt_tokens, persisted_completion_tokens) =
                    store.sum_mining_message_tokens(run.id)?;
                if max_persisted_seq > 0 {
                    usage.prompt_tokens = persisted_prompt_tokens;
                    usage.completion_tokens = persisted_completion_tokens;
                } else {
                    usage.prompt_tokens = usage.prompt_tokens.max(persisted_prompt_tokens);
                    usage.completion_tokens =
                        usage.completion_tokens.max(persisted_completion_tokens);
                }
            }
            let mut consecutive_parse_errors = if resume_run_id.is_some() {
                if self.reset_parse_errors_on_resume && pending_assistant_by_round.is_empty() {
                    0
                } else {
                    store.count_trailing_parse_error_rounds(run.id, run.rounds_completed)?
                }
            } else {
                0
            };
            loop {
                let next_round = run.rounds_completed + 1;
                let has_pending_round = pending_assistant_by_round.contains_key(&next_round);
                if !has_pending_round && consecutive_parse_errors >= MAX_CONSECUTIVE_PARSE_ERRORS {
                    return Err(LlmError::Parse(
                        "max consecutive parse errors reached".into(),
                    ));
                }
                let reason = match () {
                    _ if self.stop_flag.load(Ordering::Relaxed) => "stop_requested",
                    _ if self.drain_flag.load(Ordering::Relaxed) => "drain_requested",
                    _ if !has_pending_round
                        && self
                            .config
                            .budget
                            .max_candidates
                            .is_some_and(|limit| run.total_generated >= limit) =>
                    {
                        "max_candidates_reached"
                    }
                    _ if !has_pending_round
                        && run.rounds_completed >= self.config.budget.max_rounds =>
                    {
                        "max_rounds"
                    }
                    _ if !has_pending_round
                        && self
                            .config
                            .budget
                            .max_total_tokens
                            .is_some_and(|limit| usage.total() >= limit) =>
                    {
                        "max_total_tokens"
                    }
                    _ => "",
                };
                if !reason.is_empty() {
                    return Ok(reason);
                }
                session.round_fields = FieldSet::new();
                let round_start = Instant::now();
                let mut round = RoundSummary {
                    round_no: run.rounds_completed + 1,
                    ..Default::default()
                };
                let mut recorded = rounds.remove(&round.round_no).unwrap_or_default();
                let (candidates_with_indices, assistant, offset, existing_user_followup) =
                    if let Some(saved) = pending_assistant_by_round.remove(&round.round_no) {
                        match saved.outcome {
                            PendingAssistantOutcome::ParseError(err_msg) => {
                                consecutive_parse_errors += 1;
                                let line = format!(
                                    "[mining] round {} parse error ({}/{}): {err_msg}",
                                    round.round_no,
                                    consecutive_parse_errors,
                                    MAX_CONSECUTIVE_PARSE_ERRORS
                                );
                                if let Some(log) = self.log {
                                    log(line);
                                } else {
                                    eprintln!("{line}");
                                }
                                round.usage = saved.usage;
                                round.timing.llm_ms = saved.llm_ms;
                                round.timing.total_ms = elapsed_ms(round_start);
                                std::mem::take(&mut session.perf)
                                    .finish(&mut round.timing, session.backend.telemetry());
                                run_timing.add_assign(&round.timing);
                                run.rounds_completed = round.round_no;
                                save_run(store, &run, usage)?;
                                if let Some(callback) = on_round.as_deref_mut() {
                                    callback(&round);
                                }
                                if consecutive_parse_errors >= MAX_CONSECUTIVE_PARSE_ERRORS {
                                    return Err(LlmError::Parse(err_msg));
                                }
                                continue;
                            }
                            PendingAssistantOutcome::Valid(candidates) => {
                                consecutive_parse_errors = 0;
                                let done_indices: HashSet<usize> = recorded
                                    .feedback
                                    .iter()
                                    .map(|item| item.candidate_index)
                                    .collect();
                                let total_saved = candidates.len();
                                let remaining: Vec<(usize, GeneratedCandidate)> = candidates
                                    .into_iter()
                                    .enumerate()
                                    .filter(|(idx, _)| !done_indices.contains(idx))
                                    .collect();
                                round.generated = total_saved;
                                round.accepted = recorded.accepted;
                                round.quality_failed = recorded.quality_failed;
                                round.too_correlated = recorded.too_correlated;
                                round.hash_dup = recorded.hash_dup;
                                round.rejected_syntax = recorded.rejected_syntax;
                                round.usage = saved.usage;
                                round.timing.llm_ms = saved.llm_ms;
                                (remaining, saved.content, 0usize, saved.user_followup)
                            }
                        }
                    } else {
                        let response = match timed(&mut round.timing.llm_ms, || {
                            provider.complete_messages(&messages)
                        }) {
                            Err(_) if self.stop_flag.load(Ordering::Relaxed) => {
                                return Ok("stop_requested");
                            }
                            result => result?,
                        };
                        usage.add_assign(response.usage);
                        let parsed = parse_candidates_response(&response.content);
                        let parse_error = parsed.as_ref().err().map(ToString::to_string);
                        store.record_mining_message(CreateMiningMessageInput {
                            run_id: run.id,
                            round_no: round.round_no,
                            seq: next_seq,
                            role: MiningMessageRole::Assistant,
                            content: &response.content,
                            reasoning_content: response.reasoning_content.as_deref(),
                            parse_error: parse_error.as_deref(),
                            prompt_tokens: Some(response.usage.prompt_tokens),
                            cached_tokens: Some(response.usage.cached_tokens),
                            completion_tokens: Some(response.usage.completion_tokens),
                            llm_ms: Some(round.timing.llm_ms),
                        })?;
                        next_seq += 1;
                        let candidates = match parsed {
                            Ok(candidates) => {
                                consecutive_parse_errors = 0;
                                candidates
                            }
                            Err(error) => {
                                consecutive_parse_errors += 1;
                                let line = format!(
                                    "[mining] round {} parse error ({}/{}): {error}",
                                    round.round_no,
                                    consecutive_parse_errors,
                                    MAX_CONSECUTIVE_PARSE_ERRORS
                                );
                                if let Some(log) = self.log {
                                    log(line);
                                } else {
                                    eprintln!("{line}");
                                }
                                round.usage = response.usage;
                                round.timing.total_ms = elapsed_ms(round_start);
                                std::mem::take(&mut session.perf)
                                    .finish(&mut round.timing, session.backend.telemetry());
                                run_timing.add_assign(&round.timing);
                                run.rounds_completed = round.round_no;
                                save_run(store, &run, usage)?;
                                if let Some(callback) = on_round.as_deref_mut() {
                                    callback(&round);
                                }
                                if consecutive_parse_errors >= MAX_CONSECUTIVE_PARSE_ERRORS {
                                    return Err(error);
                                }
                                continue;
                            }
                        };
                        (round.generated, round.usage) = (candidates.len(), response.usage);
                        let offset = recorded
                            .feedback
                            .last()
                            .map_or(0, |item| item.candidate_index + 1);
                        let assistant = if offset > 0 {
                            recorded.candidates.extend(candidates.iter().cloned());
                            json!({"candidates": recorded.candidates}).to_string()
                        } else if candidates.is_empty() {
                            recorded.assistant_content()
                        } else {
                            response.content
                        };
                        (
                            candidates.into_iter().enumerate().collect::<Vec<_>>(),
                            assistant,
                            offset,
                            None,
                        )
                    };
                let mut snapshot = ConversationSnapshot {
                    opening_prompt: save_opening.then_some(messages[1].content.as_str()),
                    assistant_response: Some(&assistant),
                };
                let mut stopped_mid_round = false;
                let mut staged = Vec::with_capacity(candidates_with_indices.len());
                let market = session
                    .market
                    .parse::<qsuite_core::MarketDomain>()
                    .map_err(|e| LlmError::Config(e.to_string()))?;
                for (index, candidate) in &candidates_with_indices {
                    if self.stop_flag.load(Ordering::Relaxed) {
                        stopped_mid_round = true;
                        break;
                    }
                    let stage = self.precheck(market, &candidate.expr_toml);
                    let failed = stage.is_err();
                    staged.push((*index, candidate, stage));
                    if failed {
                        break;
                    }
                }
                if stopped_mid_round {
                    return Ok("stop_requested");
                }

                let auto_flip = self.config.quality_gate.auto_flip_sign;
                let checked = staged.iter().filter_map(|(_, _, stage)| match stage {
                    Ok(Precheck::Ready(pending)) => Some(&pending.checked),
                    _ => None,
                });
                session.hashes = lookup_history(
                    store,
                    session.mining_arena_id,
                    checked,
                    auto_flip,
                    session.eval.as_ref().map(|e| e.ic_horizon as u32),
                )?;
                for (_, _, stage) in &mut staged {
                    if let Ok(Precheck::Ready(pending)) = stage
                        && let Some(&existing) =
                            session.hashes.get(dedup_key(&pending.checked, auto_flip))
                    {
                        *stage = Ok(Precheck::Rejected(RejectedCandidate::duplicate(
                            existing,
                            &pending.checked.expr_hash,
                            &pending.checked.canonical_hash,
                        )));
                    }
                }
                let admission = Instant::now();
                let wait_ms = elapsed_ms(admission);
                if market == qsuite_core::MarketDomain::Crypto {
                    for (index, candidate, stage) in staged {
                        if self.stop_flag.load(Ordering::Relaxed) {
                            stopped_mid_round = true;
                            break;
                        }
                        let (outcome, item) = self.process_crypto(
                            &mut session,
                            candidate,
                            (run.id, round.round_no, index + offset),
                            stage?,
                            &mut round.timing,
                            &snapshot,
                        )?;
                        snapshot = ConversationSnapshot::default();
                        save_opening = false;
                        match outcome {
                            MiningOutcome::Accepted => {
                                round.accepted += 1;
                                run.total_accepted += 1;
                            }
                            MiningOutcome::QualityFailed => round.quality_failed += 1,
                            MiningOutcome::TooCorrelated => round.too_correlated += 1,
                            MiningOutcome::HashDup => round.hash_dup += 1,
                            _ => round.rejected_syntax += 1,
                        }
                        recorded.feedback.push(item);
                    }
                    session.round_fields = FieldSet::new();
                    session.finalize()?;
                } else {
                    let warmup = staged
                        .iter()
                        .filter_map(|(_, _, stage)| match stage {
                            Ok(Precheck::Ready(pending)) => Some(pending.checked.warmup_days),
                            _ => None,
                        })
                        .max();
                    let mut context_error = if let Some(days) = warmup {
                        let max_accepted_warmup = timed(&mut round.timing.ctx_ms, || {
                            store.max_accepted_expr_warmup_in_arena(session.mining_arena_id)
                        });
                        match max_accepted_warmup {
                            Ok(hist_days) => {
                                let target_warmup = days
                                    .max(hist_days)
                                    .max(session.context.as_ref().map_or(0, |m| m.warmup_days));
                                if session
                                    .context
                                    .as_ref()
                                    .is_some_and(|m| target_warmup > m.warmup_days)
                                {
                                    session.context = None;
                                    session.screen_lib.reset();
                                }
                                timed(&mut round.timing.eval_ms, || {
                                    session.evaluate_candidates(
                                        &mut staged,
                                        offset,
                                        target_warmup,
                                        &self.config.quality_gate,
                                    )
                                })
                                .err()
                            }
                            Err(e) => Some(e.into()),
                        }
                    } else {
                        None
                    };
                    if self.stop_flag.load(Ordering::Relaxed) {
                        session.round_fields = FieldSet::new();
                        session.finalize()?;
                        return Ok("stop_requested");
                    }
                    if let Some(err @ (LlmError::Parse(_) | LlmError::Compute(_))) = context_error {
                        session.round_fields = FieldSet::new();
                        let _ = session.finalize();
                        return Err(err);
                    }
                    if context_error.is_none() {
                        let mut pending: Vec<_> = staged
                            .iter_mut()
                            .filter_map(|(index, _, stage)| match stage {
                                Ok(Precheck::Ready(pending)) => {
                                    Some((*index + offset, pending.as_mut()))
                                }
                                _ => None,
                            })
                            .collect();
                        if self.config.window_probe.enabled {
                            let mut probe_ms = 0;
                            timed(&mut probe_ms, || {
                                self.probe_windows(&mut session, &mut pending)
                            })?;
                            round.timing.eval_ms = round.timing.eval_ms.saturating_add(probe_ms);
                            session.perf.eval.probe_wall_ms =
                                session.perf.eval.probe_wall_ms.saturating_add(probe_ms);
                        }

                        // Re-validate the candidate's own final AST complexity after sign-flip
                        // and window-probe rewrites, BEFORE rebinding to any global stored
                        // equivalent expression (whose historical spelling may be more verbose).
                        for (_, _, stage) in &mut staged {
                            if let Ok(Precheck::Ready(p)) = stage
                                && let Err(failures) =
                                    check_complexity_gate(&p.spec, &self.config.complexity_gate)
                            {
                                *stage = Ok(Precheck::Rejected(RejectedCandidate::too_complex(
                                    &p.checked, failures,
                                )));
                            }
                        }
                        let mut pending: Vec<_> = staged
                            .iter_mut()
                            .filter_map(|(index, _, stage)| match stage {
                                Ok(Precheck::Ready(pending)) => {
                                    Some((*index + offset, pending.as_mut()))
                                }
                                _ => None,
                            })
                            .collect();
                        timed(&mut round.timing.eval_ms, || {
                            session.reevaluate_stored_exprs(
                                store,
                                &mut pending,
                                &self.config.quality_gate,
                            )
                        })?;
                        timed(&mut round.timing.dedup_ms, || {
                            session.prepare_dedup_gate(store, &self.config.dedup_gate, pending)
                        })?;
                    }
                    for (index, candidate, stage) in staged {
                        if self.stop_flag.load(Ordering::Relaxed) {
                            stopped_mid_round = true;
                            break;
                        }
                        let (outcome, item) = self.process(
                            &mut session,
                            candidate,
                            (run.id, round.round_no, index + offset),
                            (stage?, &mut context_error),
                            &mut round.timing,
                            &snapshot,
                        )?;
                        snapshot = ConversationSnapshot::default();
                        save_opening = false;
                        match outcome {
                            MiningOutcome::Accepted => {
                                round.accepted += 1;
                                run.total_accepted += 1;
                            }
                            MiningOutcome::QualityFailed => round.quality_failed += 1,
                            MiningOutcome::TooCorrelated => round.too_correlated += 1,
                            MiningOutcome::HashDup => round.hash_dup += 1,
                            _ => round.rejected_syntax += 1,
                        }
                        recorded.feedback.push(item);
                    }
                    session.round_fields = FieldSet::new();
                    session.finalize()?;
                }
                let _ = wait_ms;
                if stopped_mid_round
                    || (round.generated > 0
                        && recorded.feedback.is_empty()
                        && self.stop_flag.load(Ordering::Relaxed))
                {
                    let (persisted_attempts, persisted_accepted) =
                        store.count_mining_attempts(run.id)?;
                    run.total_generated = persisted_attempts;
                    run.total_accepted = persisted_accepted;
                    return Ok("stop_requested");
                }
                recorded.feedback.sort_by_key(|item| item.candidate_index);
                let followup = match existing_user_followup {
                    Some(existing) => existing,
                    None => {
                        let built = build_followup_user_prompt(
                            round.round_no,
                            batch_size,
                            &recorded.feedback,
                        );
                        record_prompt(round.round_no, next_seq, MiningMessageRole::User, &built)?;
                        next_seq += 1;
                        built
                    }
                };
                completed_window.push_back((round.round_no, assistant, followup));
                while completed_window.len() > window_rounds {
                    completed_window.pop_front();
                }
                messages = build_feedback_window_messages(
                    &system,
                    &opening,
                    &completed_window,
                    window_rounds,
                );
                let (persisted_attempts, persisted_accepted) =
                    store.count_mining_attempts(run.id)?;
                run.total_generated = persisted_attempts;
                run.total_accepted = persisted_accepted;
                run.rounds_completed = round.round_no;
                save_run(store, &run, usage)?;
                round.timing.total_ms = elapsed_ms(round_start);
                std::mem::take(&mut session.perf)
                    .finish(&mut round.timing, session.backend.telemetry());
                run_timing.add_assign(&round.timing);
                if let Some(log) = self.log {
                    log(round.format_log_line());
                }
                if let Some(callback) = on_round.as_deref_mut() {
                    callback(&round);
                }
            }
        })();
        let result = match result {
            Err(_) if self.stop_flag.load(Ordering::Relaxed) => Ok("stop_requested"),
            Err(LlmError::Compute(error))
                if matches!(*error, qsuite_worker_proto::ProtoError::Cancelled)
                    && self.drain_flag.load(Ordering::Acquire) =>
            {
                Ok("drain_requested")
            }
            other => other,
        };
        run.status = match &result {
            Ok("stop_requested" | "drain_requested") => MiningRunStatus::Stopped,
            Ok(_) => MiningRunStatus::Completed,
            Err(_) => MiningRunStatus::Failed,
        };
        // A confirmed response may be followed by an interrupted first bind.
        // Only committed attempts and assistant messages count against the run.
        if run.status != MiningRunStatus::Completed {
            (run.total_generated, run.total_accepted) = store.count_mining_attempts(run.id)?;
            (usage.prompt_tokens, usage.completion_tokens) =
                store.sum_mining_message_tokens(run.id)?;
        }
        let saved = save_run(store, &run, usage);
        let stop_reason = result?.into();
        saved?;
        Ok(MineRunSummary {
            run_id: run.id,
            status: run.status,
            rounds_completed: run.rounds_completed,
            total_generated: run.total_generated,
            total_accepted: run.total_accepted,
            usage,
            stop_reason,
            timing: run_timing,
        })
    }

    fn auditor<'c>(
        &self,
        candidate: &'c GeneratedCandidate,
        position: (i64, usize, usize),
        snapshot: &'c ConversationSnapshot<'c>,
        probe_audit: Option<&'c WindowProbeAudit>,
    ) -> impl Fn(
        MiningOutcome,
        Option<i64>,
        AttemptHashes<'_>,
        Value,
        SanitizedOutcome,
    ) -> Result<AttemptOutcome, LlmError>
    + use<'a, 'c> {
        let store = self.factor_store;
        move |outcome, factor_id, hashes: AttemptHashes<'_>, detail, feedback| {
            let (expr_hash, canonical_hash) = hashes.unzip();
            let name = candidate
                .name
                .as_deref()
                .map(str::trim)
                .filter(|name| !name.is_empty())
                .map(str::to_owned);
            let feedback = RoundFeedbackItem {
                candidate_index: position.2,
                name,
                outcome: feedback,
            };
            let mut diagnostic = json!({
                "detail": detail, "feedback": feedback, "conversation": snapshot,
                "candidate_name": candidate.name,
            });
            if let Some(probe) = &probe_audit {
                diagnostic["window_probe"] = json!(probe);
            }
            store.record_mining_attempt(CreateMiningAttemptInput {
                run_id: position.0,
                round_no: position.1,
                candidate_index: position.2,
                factor_id,
                expr_hash,
                canonical_hash,
                hypothesis: Some(&candidate.hypothesis),
                raw_expr_toml: &candidate.expr_toml,
                repair_count: 0,
                outcome,
                diagnostic_json: &diagnostic.to_string(),
            })?;
            Ok((outcome, feedback))
        }
    }

    fn precheck(&self, market: qsuite_core::MarketDomain, raw: &str) -> Result<Precheck, LlmError> {
        let excluded =
            crate::firewall::parse_excluded_field_groups(&self.config.llm.exclude_field_groups);
        precheck_candidate_for_market_with_exclusions(
            market,
            raw,
            &self.config.complexity_gate,
            &excluded,
        )
    }

    fn process_crypto(
        &self,
        session: &mut MiningSession,
        candidate: &GeneratedCandidate,
        position: (i64, usize, usize),
        stage: Precheck,
        timing: &mut RoundTiming,
        snapshot: &ConversationSnapshot<'_>,
    ) -> Result<AttemptOutcome, LlmError> {
        use MiningOutcome::*;
        let store = self.factor_store;
        let audit = self.auditor(candidate, position, snapshot, None);
        let audit_rejection = |rejected: RejectedCandidate| {
            audit(
                rejected.outcome,
                rejected.factor_id,
                rejected
                    .expr_hash
                    .as_deref()
                    .zip(rejected.canonical_hash.as_deref()),
                rejected.detail,
                rejected.feedback,
            )
        };
        let PendingCandidate {
            mut spec,
            mut checked,
            mut expr_toml,
            ..
        } = match stage {
            Precheck::Rejected(rejected) => return audit_rejection(rejected),
            Precheck::Ready(pending) => *pending,
        };
        let auto_flip = self.config.quality_gate.auto_flip_sign;
        if let Some(&existing) = session.hashes.get(dedup_key(&checked, auto_flip)) {
            return audit_rejection(RejectedCandidate::duplicate(
                existing,
                &checked.expr_hash,
                &checked.canonical_hash,
            ));
        }
        let (instruments, ts_cfg) = session
            .ts_eval
            .clone()
            .ok_or_else(|| LlmError::Config("missing crypto time-series eval config".into()))?;
        let ts_gate = qsuite_worker_proto::TimeSeriesQualityGateConfig {
            auto_flip_sign: auto_flip,
            max_daily_turnover: self.config.quality_gate.max_two_sided_turnover,
            ..Default::default()
        };
        let mut report = session.eval_crypto_factor(&expr_toml, &instruments, &ts_cfg, timing)?;
        if qsuite_worker_proto::should_flip_time_series_sign(&report, &ts_gate)
            && let Ok(flipped_toml) = qsuite_worker_proto::negate_factor_toml(&expr_toml)
            && let Ok(flipped_spec) = FactorSpec::parse_toml(&flipped_toml)
            && let Ok(flipped_checked) = qsuite_factor::check_factor_for_market(
                &flipped_spec,
                qsuite_core::MarketDomain::Crypto,
            )
        {
            if let Err(failures) =
                check_complexity_gate(&flipped_spec, &self.config.complexity_gate)
            {
                return audit_rejection(RejectedCandidate::too_complex(&flipped_checked, failures));
            }
            let flipped_report =
                session.eval_crypto_factor(&flipped_toml, &instruments, &ts_cfg, timing)?;
            expr_toml = flipped_toml;
            spec = flipped_spec;
            checked = flipped_checked;
            report = flipped_report;
        }
        if let Err(failures) = check_complexity_gate(&spec, &self.config.complexity_gate) {
            return audit_rejection(RejectedCandidate::too_complex(&checked, failures));
        }
        let mut verdict = qsuite_worker_proto::evaluate_time_series_quality_gate(&report, &ts_gate);
        if verdict.passed
            && let Some(stored) = store.stored_equivalent_expr(&checked)?
        {
            expr_toml.clone_from(&stored.expr_toml);
            checked = stored;
            report = session.eval_crypto_factor(&expr_toml, &instruments, &ts_cfg, timing)?;
            verdict = qsuite_worker_proto::evaluate_time_series_quality_gate(&report, &ts_gate);
        }
        let description =
            (!candidate.hypothesis.trim().is_empty()).then_some(candidate.hypothesis.as_str());
        let candidate_name = candidate
            .name
            .as_deref()
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .map(str::to_owned);
        type CryptoTxOutcome = (
            MiningOutcome,
            RoundFeedbackItem,
            (Option<i64>, FactorStatus),
        );
        let (outcome, feedback, persisted_entry) = store.write_tx(
            |tx| -> std::result::Result<CryptoTxOutcome, FactorServiceError> {
                let range = FactorService::resolve_mining_arena_in(
                    tx,
                    &session.mining_arena_id.to_string(),
                )?;
                if range.status != MiningArenaStatus::Active {
                    return Err(FactorServiceError::StudyBoundaryViolation(
                        "mining range is no longer active".into(),
                    ));
                }
                let compiled =
                    qsuite_factor::compile_expr(qsuite_core::MarketDomain::Crypto, &expr_toml)
                        .map_err(FactorServiceError::Factor)?;
                if let Some(found) = FactorService::check_expr_presence_in(
                    tx,
                    qsuite_core::MarketDomain::Crypto,
                    &compiled,
                )? && let Ok(existing) = FactorService::get_factor_in_arena_in(
                    tx,
                    session.mining_arena_id,
                    &found.factor_id.to_string(),
                ) && existing.status != FactorStatus::Draft
                {
                    let rejected = RejectedCandidate::duplicate(
                        (Some(existing.id), existing.status),
                        &compiled.expr_hash,
                        &compiled.canonical_hash,
                    );
                    let feedback = RoundFeedbackItem {
                        candidate_index: position.2,
                        name: candidate_name.clone(),
                        outcome: rejected.feedback,
                    };
                    let diagnostic = json!({
                        "detail": rejected.detail,
                        "feedback": feedback,
                        "conversation": snapshot,
                        "candidate_name": candidate.name,
                    });
                    FactorService::record_mining_attempt_in(
                        tx,
                        CreateMiningAttemptInput {
                            run_id: position.0,
                            round_no: position.1,
                            candidate_index: position.2,
                            factor_id: Some(existing.id),
                            expr_hash: Some(&compiled.expr_hash),
                            canonical_hash: Some(&compiled.canonical_hash),
                            hypothesis: Some(&candidate.hypothesis),
                            raw_expr_toml: &candidate.expr_toml,
                            repair_count: 0,
                            outcome: rejected.outcome,
                            diagnostic_json: &diagnostic.to_string(),
                        },
                    )?;
                    return Ok((
                        rejected.outcome,
                        feedback,
                        (Some(existing.id), existing.status),
                    ));
                }
                if verdict.passed {
                    let saved = FactorService::save_mined_factor_in(
                        tx,
                        qsuite_factor_service::SaveMinedFactorCmd {
                            arena_id: session.mining_arena_id,
                            job_id: self.job.as_ref().map(|job| job.id),
                            factor: CreateFactorCmd {
                                market: qsuite_core::MarketDomain::Crypto,
                                name: None,
                                description,
                                definition: FactorDefinition::Expr {
                                    checked: &compiled,
                                    parents: &[],
                                },
                                origin: FactorCreateOrigin::Mined {
                                    source: MinedFactorSource::Llm,
                                    source_model: Some(&self.config.llm.model),
                                    arena_id: session.mining_arena_id,
                                },
                                on_duplicate: DuplicatePolicy::ReuseOriented,
                            },
                            eval: qsuite_factor_service::EvalReportPayload::TimeSeries(&report),
                            fingerprint: None,
                            status: MiningArenaFactorStatus::Accepted,
                            status_note: None,
                        },
                    )?;
                    let proposed_name =
                        candidate.name.as_deref().filter(|_| !saved.reused_existing);
                    let accepted = MiningArenaService::finalize_factor_status_in(
                        tx,
                        session.mining_arena_id,
                        saved.factor.id,
                        MiningArenaFactorStatus::Accepted,
                        None,
                        proposed_name,
                    )?;
                    let feedback = RoundFeedbackItem {
                        candidate_index: position.2,
                        name: candidate_name.clone(),
                        outcome: SanitizedOutcome::Accepted,
                    };
                    let detail = json!({
                        "net_sharpe": report.metrics.net_sharpe,
                        "profit_factor": report.metrics.profit_factor,
                        "valid_coverage_ratio": report.metrics.valid_coverage_ratio,
                    });
                    let diagnostic = json!({
                        "detail": detail,
                        "feedback": feedback,
                        "conversation": snapshot,
                        "candidate_name": candidate.name,
                    });
                    FactorService::record_mining_attempt_in(
                        tx,
                        CreateMiningAttemptInput {
                            run_id: position.0,
                            round_no: position.1,
                            candidate_index: position.2,
                            factor_id: Some(accepted.id),
                            expr_hash: Some(&compiled.expr_hash),
                            canonical_hash: Some(&compiled.canonical_hash),
                            hypothesis: Some(&candidate.hypothesis),
                            raw_expr_toml: &candidate.expr_toml,
                            repair_count: 0,
                            outcome: Accepted,
                            diagnostic_json: &diagnostic.to_string(),
                        },
                    )?;
                    Ok((
                        Accepted,
                        feedback,
                        (Some(accepted.id), FactorStatus::Accepted),
                    ))
                } else {
                    let feedback_outcome =
                        SanitizedOutcome::from_time_series_quality_verdict(&report, &verdict);
                    let detail = json!({
                        "ts_failures": verdict.failures,
                        "valid_coverage_ratio": report.metrics.valid_coverage_ratio,
                        "active_exposure_ratio": report.metrics.active_exposure_ratio,
                        "net_sharpe": report.metrics.net_sharpe,
                    });
                    let feedback = RoundFeedbackItem {
                        candidate_index: position.2,
                        name: candidate_name.clone(),
                        outcome: feedback_outcome,
                    };
                    let diagnostic = json!({
                        "detail": detail,
                        "feedback": feedback,
                        "conversation": snapshot,
                        "candidate_name": candidate.name,
                    });
                    let summary_json = detail.to_string();
                    FactorService::save_rejected_candidate_in(
                        tx,
                        qsuite_factor_service::SaveArenaRejectionCmd {
                            arena_id: session.mining_arena_id,
                            job_id: self.job.as_ref().map(|job| job.id),
                            checked: &compiled,
                            origin: qsuite_factor_service::ArenaRejectionOrigin::Llm,
                            source_model: Some(&self.config.llm.model),
                            hypothesis: Some(&candidate.hypothesis),
                            reason: qsuite_factor_service::ArenaRejectReason::QualityFailed,
                            summary_json: &summary_json,
                        },
                    )?;
                    FactorService::record_mining_attempt_in(
                        tx,
                        CreateMiningAttemptInput {
                            run_id: position.0,
                            round_no: position.1,
                            candidate_index: position.2,
                            factor_id: None,
                            expr_hash: Some(&compiled.expr_hash),
                            canonical_hash: Some(&compiled.canonical_hash),
                            hypothesis: Some(&candidate.hypothesis),
                            raw_expr_toml: &candidate.expr_toml,
                            repair_count: 0,
                            outcome: QualityFailed,
                            diagnostic_json: &diagnostic.to_string(),
                        },
                    )?;
                    Ok((QualityFailed, feedback, (None, FactorStatus::Rejected)))
                }
            },
        )?;
        session
            .hashes
            .insert(dedup_key(&checked, auto_flip).to_owned(), persisted_entry);
        Ok((outcome, feedback))
    }

    fn process(
        &self,
        session: &mut MiningSession,
        candidate: &GeneratedCandidate,
        position: (i64, usize, usize),
        (stage, context_error): (Precheck, &mut Option<LlmError>),
        timing: &mut RoundTiming,
        snapshot: &ConversationSnapshot<'_>,
    ) -> Result<AttemptOutcome, LlmError> {
        use MiningOutcome::*;
        let store = self.factor_store;
        let mut stage = stage;
        let probe_audit = match &mut stage {
            Precheck::Ready(pending) => pending.probe_audit.take(),
            Precheck::Rejected(_) => None,
        };
        let audit = self.auditor(candidate, position, snapshot, probe_audit.as_ref());
        let audit_rejection = |rejected: RejectedCandidate| {
            audit(
                rejected.outcome,
                rejected.factor_id,
                rejected
                    .expr_hash
                    .as_deref()
                    .zip(rejected.canonical_hash.as_deref()),
                rejected.detail,
                rejected.feedback,
            )
        };
        let PendingCandidate {
            spec,
            checked,
            expr_toml,
            rebound_to_stored_expr,
            probe_style_failures,
            task_restricted_probe,
            evaluation,
            mut conflicts,
            earlier,
            ..
        } = match stage {
            Precheck::Rejected(rejected) => return audit_rejection(rejected),
            Precheck::Ready(pending) => *pending,
        };
        let key = dedup_key(&checked, self.config.quality_gate.auto_flip_sign);
        if let Some(&existing) = session.hashes.get(key) {
            return audit_rejection(RejectedCandidate::duplicate(
                existing,
                &checked.expr_hash,
                &checked.canonical_hash,
            ));
        }
        if let Some(error) = context_error.take() {
            return Err(error);
        }
        if !rebound_to_stored_expr
            && let Err(failures) = check_complexity_gate(&spec, &self.config.complexity_gate)
        {
            return audit_rejection(RejectedCandidate::too_complex(&checked, failures));
        }
        let QualityEvaluation {
            report,
            verdict,
            style_failures,
            fingerprint,
            universe_avg,
            health,
        } = evaluation.expect("evaluated candidate")?;
        let dedup_gate = &self.config.dedup_gate;
        let description =
            (!candidate.hypothesis.trim().is_empty()).then_some(candidate.hypothesis.as_str());
        // A stricter task must not blacklist the expression for other LLM or GP jobs.
        let task_only_rejection = task_restricted_probe
            || is_task_only_rejection(
                &style_failures,
                &verdict,
                &report,
                universe_avg,
                session.arena_gate.as_ref(),
            );
        let reserve = if !style_failures.is_empty() || task_only_rejection {
            false
        } else {
            match &conflict_preview(&conflicts) {
                Some((_, corr)) => should_persist_correlated_reserve(*corr, &health),
                None => should_persist_rejected_quality(
                    &report,
                    universe_avg,
                    &health,
                    &self.config.quality_gate,
                ),
            }
        };
        let prepared_fp_sha = match &fingerprint {
            Some(raw) => {
                if !raw.is_zlib() {
                    return Err(LlmError::Config(
                        "fingerprint wire encoding must be zlib".into(),
                    ));
                }
                Some(timed(&mut timing.dedup_ms, || {
                    store.prepare_verified_zlib_blob(&raw.blob, &raw.wire.blob_sha256)
                })?)
            }
            None => None,
        };
        let candidate_name = candidate
            .name
            .as_deref()
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .map(str::to_owned);
        enum AtomicProcessOutcome {
            GenerationMismatch,
            Duplicate(MiningOutcome, RoundFeedbackItem),
            Committed {
                outcome: MiningOutcome,
                factor_id: Option<i64>,
                accepted: Option<Box<FactorRecord>>,
                conflict: Option<(i64, f64)>,
                replaced_expr: bool,
                committed_gen: i64,
                feedback: RoundFeedbackItem,
            },
        }
        let mut attempt_no = 0usize;
        let mut checked_external_delta = BTreeSet::<i64>::new();
        let tx_outcome = loop {
            let dedup_start = Instant::now();
            if let Some(raw_fp) = &fingerprint {
                let live_gen = store.arena_accepted_generation(session.mining_arena_id)?;
                let mut synced_this_iter = false;
                if live_gen != session.seen_generation {
                    synced_this_iter = true;
                    let prev_ids: BTreeMap<i64, String> = session
                        .accepted_meta
                        .iter()
                        .map(|(&id, (sha, _))| (id, sha.clone()))
                        .collect();
                    let prev_direct = session.direct_exact_accepted.clone();
                    session.sync_history_meta_and_backfill(store)?;
                    conflicts.retain(|(id, _)| session.has_accepted(*id));
                    session.round_external_delta.retain(|id| {
                        session.accepted_meta.contains_key(id)
                            || session.direct_exact_accepted.contains(id)
                    });
                    for (id, (sha, _)) in &session.accepted_meta {
                        if prev_ids.get(id).map(String::as_str) != Some(sha.as_str())
                            && !session.round_accepted.values().any(|(_, rid)| rid == id)
                        {
                            session.round_external_delta.insert(*id);
                        }
                    }
                    for &id in &session.direct_exact_accepted {
                        if !prev_direct.contains(&id)
                            && !prev_ids.contains_key(&id)
                            && !session.round_accepted.values().any(|(_, rid)| *rid == id)
                        {
                            session.round_external_delta.insert(id);
                        }
                    }
                }
                let unchecked_delta: Vec<i64> = session
                    .round_external_delta
                    .iter()
                    .copied()
                    .filter(|id| {
                        session.has_accepted(*id)
                            && !checked_external_delta.contains(id)
                            && !session.round_accepted.values().any(|(_, rid)| rid == id)
                    })
                    .collect();
                if synced_this_iter || !unchecked_delta.is_empty() {
                    // Re-check canonical hash dup if another writer inserted the exact factor
                    // (including when an earlier candidate in this round already advanced
                    // `session.seen_generation`).
                    let rechecked_hashes = lookup_history(
                        store,
                        session.mining_arena_id,
                        std::iter::once(&checked),
                        self.config.quality_gate.auto_flip_sign,
                        session.eval.as_ref().map(|e| e.ic_horizon as u32),
                    )?;
                    if let Some(&existing) = rechecked_hashes.get(key) {
                        session.hashes.extend(rechecked_hashes);
                        let rejected = RejectedCandidate::duplicate(
                            existing,
                            &checked.expr_hash,
                            &checked.canonical_hash,
                        );
                        let feedback = RoundFeedbackItem {
                            candidate_index: position.2,
                            name: candidate_name.clone(),
                            outcome: rejected.feedback,
                        };
                        let mut diagnostic = json!({
                            "detail": rejected.detail,
                            "feedback": feedback,
                            "conversation": snapshot,
                            "candidate_name": candidate.name,
                        });
                        if let Some(probe) = &probe_audit {
                            diagnostic["window_probe"] = json!(probe);
                        }
                        store.write_tx(|tx| {
                            FactorService::record_mining_attempt_in(
                                tx,
                                CreateMiningAttemptInput {
                                    run_id: position.0,
                                    round_no: position.1,
                                    candidate_index: position.2,
                                    factor_id: None,
                                    expr_hash: Some(&checked.expr_hash),
                                    canonical_hash: Some(&checked.canonical_hash),
                                    hypothesis: Some(&candidate.hypothesis),
                                    raw_expr_toml: &candidate.expr_toml,
                                    repair_count: 0,
                                    outcome: rejected.outcome,
                                    diagnostic_json: &diagnostic.to_string(),
                                },
                            )
                        })?;
                        break AtomicProcessOutcome::Duplicate(rejected.outcome, feedback);
                    }
                }
                if !unchecked_delta.is_empty() {
                    let spec = DedupCandidateSpec {
                        candidate_pos: position.2,
                        expr_toml: expr_toml.clone(),
                        expr_hash: checked.expr_hash.clone(),
                        historical_suspect_ids: vec![],
                    };
                    let new_hits =
                        session.recheck_delta(store, dedup_gate, spec, raw_fp, &unchecked_delta)?;
                    conflicts.extend(new_hits);
                    checked_external_delta.extend(unchecked_delta);
                }
            }
            conflicts.retain(|(id, _)| session.has_accepted(*id));
            let mut active_conflicts = conflicts.clone();
            if dedup_gate.allow_replace || active_conflicts.is_empty() {
                for &pos in &earlier {
                    if let Some((_, id)) = session.round_accepted.get(&pos)
                        && session.has_accepted(*id)
                    {
                        session.perf.dedup.coarse_hits += 1;
                        let corr = *session.corrs.get(&(pos, position.2)).ok_or_else(|| {
                            LlmError::Parse("missing intra-round correlation".into())
                        })?;
                        if corr >= dedup_gate.max_abs_rank_corr {
                            active_conflicts.push((*id, corr));
                            if !dedup_gate.allow_replace {
                                session.perf.dedup.early_exits += 1;
                                break;
                            }
                        }
                    }
                }
            }
            let conflict = conflict_preview(&active_conflicts);
            timing.dedup_ms += elapsed_ms(dedup_start);
            let replace = if let Some((old, _)) = conflict.filter(|_| dedup_gate.allow_replace) {
                let &(fitness, turnover) = session
                    .portfolios
                    .get(&old)
                    .ok_or_else(|| LlmError::Parse("missing replacement metrics".into()))?;
                should_replace_existing(&report, fitness, turnover, dedup_gate)
            } else {
                false
            };
            let accept_now = fingerprint.is_some() && (conflict.is_none() || replace);
            let reserve_now = match &conflict {
                Some((_, corr)) => should_persist_correlated_reserve(*corr, &health),
                None => reserve,
            };
            let persist = accept_now
                || (reserve_now
                    && !matches!(
                        store
                            .check_candidates_for_horizon(
                                session.mining_arena_id,
                                &[&checked],
                                false,
                                session.eval.as_ref().map(|e| e.ic_horizon as u32),
                            )?
                            .into_iter()
                            .next()
                            .flatten(),
                        Some(qsuite_factor_service::ArenaCandidateMatch::InArena { .. })
                    ));
            let old_expr = if !accept_now && let Some((old, _)) = conflict {
                let map =
                    store.load_factor_exprs_by_ids_in_arena(session.mining_arena_id, &[old])?;
                map.get(&old).cloned().unwrap_or_default()
            } else {
                String::new()
            };
            let expected_gen = session.seen_generation;
            let check_gen = fingerprint.is_some();
            let raw_fp_ref = fingerprint.as_ref().filter(|_| accept_now);
            let fp_sha_ref = prepared_fp_sha.as_deref().filter(|_| accept_now);
            let tx_res = store.write_tx(
                |tx| -> std::result::Result<AtomicProcessOutcome, FactorServiceError> {
                    if check_gen {
                        let range = FactorService::resolve_mining_arena_in(
                            tx,
                            &session.mining_arena_id.to_string(),
                        )?;
                        if range.status != MiningArenaStatus::Active {
                            return Err(FactorServiceError::StudyBoundaryViolation(
                                "mining range is no longer active".into(),
                            ));
                        }
                        let tx_gen = FactorService::arena_accepted_generation_in(
                            tx,
                            session.mining_arena_id,
                        )?;
                        if tx_gen != expected_gen {
                            return Ok(AtomicProcessOutcome::GenerationMismatch);
                        }
                        if let Some((old, _)) = conflict
                            && !FactorService::is_factor_accepted_in_arena_for_horizon(
                                tx,
                                session.mining_arena_id,
                                old,
                                session.eval.as_ref().map(|e| e.ic_horizon as u32),
                            )?
                        {
                            return Ok(AtomicProcessOutcome::GenerationMismatch);
                        }
                    }
                    let (factor_id, proposed_name) = if persist {
                        let market = session
                            .market
                            .parse::<qsuite_core::MarketDomain>()
                            .map_err(|e| FactorServiceError::InvalidInput(e.to_string()))?;
                        let compiled = qsuite_factor::compile_expr(market, &expr_toml)
                            .map_err(FactorServiceError::Factor)?;
                        if let Some(found) =
                            FactorService::check_expr_presence_in(tx, market, &compiled)?
                            && let Some(existing) =
                                FactorService::get_factor_in_arena_for_horizon_in(
                                    tx,
                                    session.mining_arena_id,
                                    found.factor_id,
                                    session.eval.as_ref().map(|e| e.ic_horizon as u32),
                                )?
                            && existing.status != FactorStatus::Draft
                        {
                            let rejected = RejectedCandidate::duplicate(
                                (Some(existing.id), existing.status),
                                &compiled.expr_hash,
                                &compiled.canonical_hash,
                            );
                            let feedback = RoundFeedbackItem {
                                candidate_index: position.2,
                                name: candidate_name.clone(),
                                outcome: rejected.feedback,
                            };
                            let mut diagnostic = json!({
                                "detail": rejected.detail,
                                "feedback": feedback,
                                "conversation": snapshot,
                                "candidate_name": candidate.name,
                            });
                            if let Some(probe) = &probe_audit {
                                diagnostic["window_probe"] = json!(probe);
                            }
                            FactorService::record_mining_attempt_in(
                                tx,
                                CreateMiningAttemptInput {
                                    run_id: position.0,
                                    round_no: position.1,
                                    candidate_index: position.2,
                                    factor_id: None,
                                    expr_hash: Some(&compiled.expr_hash),
                                    canonical_hash: Some(&compiled.canonical_hash),
                                    hypothesis: Some(&candidate.hypothesis),
                                    raw_expr_toml: &candidate.expr_toml,
                                    repair_count: 0,
                                    outcome: rejected.outcome,
                                    diagnostic_json: &diagnostic.to_string(),
                                },
                            )?;
                            return Ok(AtomicProcessOutcome::Duplicate(rejected.outcome, feedback));
                        }
                        let neutralize_s = raw_fp_ref.map(|fp| fp.wire.neutralize.to_string());
                        let prepared_fp = match (raw_fp_ref, fp_sha_ref, neutralize_s.as_deref()) {
                            (Some(raw_fp), Some(fp_sha), Some(neut)) => {
                                Some(PreparedRawFingerprint {
                                    factor_id: 0,
                                    fp_config_hash: &raw_fp.wire.fp_config_hash,
                                    data_latest_date: &raw_fp.wire.data_latest_date,
                                    start_date: &raw_fp.wire.start_date,
                                    end_date: &raw_fp.wire.end_date,
                                    universe: &raw_fp.wire.universe,
                                    neutralize: neut,
                                    sample_days: raw_fp.wire.sample_days,
                                    security_count: raw_fp.wire.security_count,
                                    coverage_ratio: raw_fp.wire.coverage_ratio,
                                    blob_sha256: fp_sha,
                                })
                            }
                            _ => None,
                        };
                        let will_accept = raw_fp_ref.is_some() && fp_sha_ref.is_some();
                        let saved = FactorService::save_mined_factor_with_horizon_check_in(
                            tx,
                            qsuite_factor_service::SaveMinedFactorCmd {
                                arena_id: session.mining_arena_id,
                                job_id: self.job.as_ref().map(|job| job.id),
                                factor: CreateFactorCmd {
                                    market,
                                    name: None,
                                    description,
                                    definition: FactorDefinition::Expr {
                                        checked: &compiled,
                                        parents: &[],
                                    },
                                    origin: FactorCreateOrigin::Mined {
                                        source: MinedFactorSource::Llm,
                                        source_model: Some(&self.config.llm.model),
                                        arena_id: session.mining_arena_id,
                                    },
                                    on_duplicate: if will_accept {
                                        DuplicatePolicy::ReuseOriented
                                    } else {
                                        DuplicatePolicy::ReuseOrientedKeepWatermark
                                    },
                                },
                                eval: qsuite_factor_service::EvalReportPayload::CrossSectional(
                                    &report,
                                ),
                                fingerprint: prepared_fp.as_ref(),
                                status: if will_accept {
                                    MiningArenaFactorStatus::Accepted
                                } else {
                                    MiningArenaFactorStatus::Rejected
                                },
                                status_note: None,
                            },
                            session.enforce_arena_ic_horizon,
                        )?;
                        let name = candidate.name.as_deref().filter(|_| !saved.reused_existing);
                        (Some(saved.factor.id), name)
                    } else {
                        (None, None)
                    };
                    let run_ic_horizon = session.eval.as_ref().map(|e| e.ic_horizon as u32);
                    let mut replaced_expr = false;
                    let (outcome, detail, feedback_outcome, accepted) =
                        if raw_fp_ref.is_some() && fp_sha_ref.is_some() {
                            let id = factor_id.expect("accepted factor persisted");
                            let can_update_member = session.enforce_arena_ic_horizon
                                || FactorService::get_factor_in_arena_for_horizon_in(
                                    tx,
                                    session.mining_arena_id,
                                    id,
                                    run_ic_horizon,
                                )?
                                .is_some();
                            let accepted = if can_update_member {
                                Some(Box::new(MiningArenaService::finalize_factor_status_in(
                                    tx,
                                    session.mining_arena_id,
                                    id,
                                    MiningArenaFactorStatus::Accepted,
                                    None,
                                    proposed_name,
                                )?))
                            } else {
                                None
                            };
                            if can_update_member
                                && let Some((old, _)) = conflict
                                && (session.enforce_arena_ic_horizon
                                    || FactorService::is_factor_accepted_in_arena_for_horizon(
                                        tx,
                                        session.mining_arena_id,
                                        old,
                                        run_ic_horizon,
                                    )?)
                            {
                                MiningArenaService::update_factor_status_in(
                                    tx,
                                    session.mining_arena_id,
                                    old,
                                    MiningArenaFactorStatus::Rejected,
                                    Some(&format!("replaced by #{id}")),
                                    None,
                                )?;
                                replaced_expr = true;
                            }
                            let evicted = replaced_expr
                                .then(|| conflict.map(|(old, _)| old))
                                .flatten();
                            let detail = json!({"replaced": evicted});
                            (Accepted, detail, SanitizedOutcome::Accepted, accepted)
                        } else if let Some((old, corr)) = conflict {
                            if let Some(id) = factor_id
                                && (session.enforce_arena_ic_horizon
                                    || FactorService::get_factor_in_arena_for_horizon_in(
                                        tx,
                                        session.mining_arena_id,
                                        id,
                                        run_ic_horizon,
                                    )?
                                    .is_some())
                            {
                                MiningArenaService::finalize_factor_status_in(
                                    tx,
                                    session.mining_arena_id,
                                    id,
                                    MiningArenaFactorStatus::Rejected,
                                    Some(&format!("dup of #{old} (corr={corr:.3})")),
                                    proposed_name,
                                )?;
                            }
                            let feedback =
                                SanitizedOutcome::from_correlated_conflict(old_expr.clone(), corr);
                            (
                                TooCorrelated,
                                json!({"conflict_id": old, "corr": corr}),
                                feedback,
                                None,
                            )
                        } else {
                            if let Some(id) = factor_id
                                && (session.enforce_arena_ic_horizon
                                    || FactorService::get_factor_in_arena_for_horizon_in(
                                        tx,
                                        session.mining_arena_id,
                                        id,
                                        run_ic_horizon,
                                    )?
                                    .is_some())
                            {
                                MiningArenaService::finalize_factor_status_in(
                                    tx,
                                    session.mining_arena_id,
                                    id,
                                    MiningArenaFactorStatus::Rejected,
                                    None,
                                    proposed_name,
                                )?;
                            }
                            let mut detail = json!({
                                "failures": verdict.failures,
                                "coverage_ratio": verdict.coverage_ratio,
                                "positive_month_ratio": verdict.positive_month_ratio,
                                "max_single_month_pnl_share": verdict.max_single_month_pnl_share,
                            });
                            if !style_failures.is_empty() {
                                detail["style_failures"] = json!(style_failures);
                                if let Some(research) = report.research.as_ref() {
                                    detail["corr_vol"] = json!(research.corr_vol);
                                    detail["corr_size"] = json!(research.corr_size);
                                }
                            }
                            (
                                QualityFailed,
                                detail,
                                SanitizedOutcome::from_quality_and_style_verdict(
                                    &verdict,
                                    &style_failures,
                                ),
                                None,
                            )
                        };
                    let feedback = RoundFeedbackItem {
                        candidate_index: position.2,
                        name: candidate_name.clone(),
                        outcome: feedback_outcome,
                    };
                    let mut diagnostic = json!({
                        "detail": detail,
                        "feedback": feedback,
                        "conversation": snapshot,
                        "candidate_name": candidate.name,
                    });
                    if let Some(probe) = &probe_audit {
                        diagnostic["window_probe"] = json!(probe);
                    }
                    if !probe_style_failures.is_empty() {
                        diagnostic["window_probe"] =
                            json!({"style_failures": probe_style_failures});
                    }
                    if !task_only_rejection
                        && factor_id.is_none()
                        && let Ok(market) = session.market.parse::<qsuite_core::MarketDomain>()
                        && let Ok(compiled) = qsuite_factor::compile_expr(market, &expr_toml)
                    {
                        let reason = if matches!(outcome, TooCorrelated) {
                            qsuite_factor_service::ArenaRejectReason::TooCorrelated
                        } else {
                            qsuite_factor_service::ArenaRejectReason::QualityFailed
                        };
                        let summary_json = detail.to_string();
                        FactorService::save_rejected_candidate_for_horizon_in(
                            tx,
                            qsuite_factor_service::SaveArenaRejectionCmd {
                                arena_id: session.mining_arena_id,
                                job_id: self.job.as_ref().map(|job| job.id),
                                checked: &compiled,
                                origin: qsuite_factor_service::ArenaRejectionOrigin::Llm,
                                source_model: Some(&self.config.llm.model),
                                hypothesis: Some(&candidate.hypothesis),
                                reason,
                                summary_json: &summary_json,
                            },
                            session.eval.as_ref().map(|e| e.ic_horizon as u32),
                        )?;
                    }
                    FactorService::record_mining_attempt_in(
                        tx,
                        CreateMiningAttemptInput {
                            run_id: position.0,
                            round_no: position.1,
                            candidate_index: position.2,
                            factor_id,
                            expr_hash: Some(&checked.expr_hash),
                            canonical_hash: Some(&checked.canonical_hash),
                            hypothesis: Some(&candidate.hypothesis),
                            raw_expr_toml: &candidate.expr_toml,
                            repair_count: 0,
                            outcome,
                            diagnostic_json: &diagnostic.to_string(),
                        },
                    )?;
                    let committed_gen =
                        FactorService::arena_accepted_generation_in(tx, session.mining_arena_id)?;
                    Ok(AtomicProcessOutcome::Committed {
                        outcome,
                        factor_id,
                        accepted,
                        conflict,
                        replaced_expr,
                        committed_gen,
                        feedback,
                    })
                },
            )?;
            match tx_res {
                AtomicProcessOutcome::GenerationMismatch => {
                    attempt_no += 1;
                    if attempt_no >= MAX_GENERATION_RETRIES {
                        return Err(LlmError::Parse(
                            "concurrent study generation conflict exceeded retry limit".into(),
                        ));
                    }
                    if self.stop_flag.load(Ordering::Acquire) {
                        return Err(LlmError::Parse("cancelled".into()));
                    }
                    std::thread::sleep(Duration::from_millis((attempt_no as u64 * 10).min(50)));
                }
                other => break other,
            }
        };
        match tx_outcome {
            AtomicProcessOutcome::GenerationMismatch => unreachable!(),
            AtomicProcessOutcome::Duplicate(outcome, feedback) => Ok((outcome, feedback)),
            AtomicProcessOutcome::Committed {
                outcome,
                factor_id,
                accepted,
                conflict,
                replaced_expr,
                committed_gen,
                feedback,
            } => {
                if let (Some(accepted), Some(raw_fp), Some(fp_sha)) =
                    (accepted, fingerprint, prepared_fp_sha)
                {
                    let accepted = *accepted;
                    let id = accepted.id;
                    if replaced_expr && let Some((old, _)) = conflict {
                        session.invalidated.push(old);
                        session.accepted_meta.remove(&old);
                        session.direct_exact_accepted.remove(&old);
                        session.round_external_delta.remove(&old);
                        for (other, status) in session.hashes.values_mut() {
                            if *other == Some(old) {
                                *status = FactorStatus::Rejected;
                            }
                        }
                    }
                    session.seen_generation = committed_gen;
                    let expanded = raw_fp.expanded_len().unwrap_or(0);
                    session.accepted_meta.insert(id, (fp_sha, expanded));
                    session.screen_lib.mark_added_local(id);
                    session
                        .round_accepted
                        .insert(position.2, (checked.expr_hash.clone(), id));
                    session.portfolios.insert(
                        id,
                        (
                            report.portfolio.fitness,
                            report.portfolio.two_sided_turnover,
                        ),
                    );
                }
                let status = if outcome == Accepted {
                    FactorStatus::Accepted
                } else {
                    FactorStatus::Rejected
                };
                session.hashes.insert(key.to_owned(), (factor_id, status));
                Ok((outcome, feedback))
            }
        }
    }
}

fn conflict_preview(conflicts: &[(i64, f64)]) -> Option<(i64, f64)> {
    let mut best = None;
    for &(id, corr) in conflicts {
        if best.is_none_or(|(_, b)| corr > b) {
            best = Some((id, corr));
        }
    }
    best
}

struct ProbeGroup {
    index: usize,
    candidate_index: usize,
    param: PrimaryWindowParam,
    variants: Vec<(i64, Box<PendingCandidate>)>,
}

impl PendingCandidate {
    fn new(spec: FactorSpec, checked: CheckedFactor, expr_toml: String) -> Self {
        Self {
            spec,
            checked,
            expr_toml,
            unflipped_toml: None,
            rebound_to_stored_expr: false,
            raw_rank_ic_mean: None,
            probe_screened_out: false,
            probe_audit: None,
            probe_style_failures: BTreeMap::new(),
            task_restricted_probe: false,
            evaluation: None,
            conflicts: Vec::new(),
            earlier: vec![],
        }
    }

    fn fingerprint(&self) -> Option<&RawCandidateFingerprint> {
        self.evaluation
            .as_ref()?
            .as_ref()
            .ok()?
            .fingerprint
            .as_ref()
    }
    fn probe_sample(&self, window: i64) -> Option<ProbeSample> {
        if self.probe_screened_out {
            return Some(ProbeSample {
                window,
                raw_rank_ic_mean: self.raw_rank_ic_mean.unwrap_or(0.0),
                passed: false,
                fitness: f64::NEG_INFINITY,
                two_sided_turnover: f64::INFINITY,
            });
        }
        let QualityEvaluation {
            report, verdict, ..
        } = self.evaluation.as_ref()?.as_ref().ok()?;
        Some(ProbeSample {
            window,
            raw_rank_ic_mean: self.raw_rank_ic_mean.unwrap_or(0.0),
            passed: verdict.passed,
            fitness: report.portfolio.fitness.unwrap_or(f64::NEG_INFINITY),
            two_sided_turnover: report.portfolio.two_sided_turnover.unwrap_or(f64::INFINITY),
        })
    }
}

impl MineOrchestrator<'_> {
    fn probe_windows(
        &self,
        session: &mut MiningSession,
        pending: &mut [(usize, &mut PendingCandidate)],
    ) -> Result<(), LlmError> {
        let cfg = &self.config.window_probe;
        let quality = &self.config.quality_gate;
        let mut groups: Vec<_> = pending
            .iter()
            .enumerate()
            .filter_map(|(index, (candidate_index, p))| {
                let QualityEvaluation {
                    report, verdict, ..
                } = p.evaluation.as_ref()?.as_ref().ok()?;
                if !should_trigger_window_probe(verdict, report, quality, cfg) {
                    return None;
                }
                let param = find_primary_window_param(&p.spec)?;
                Some(ProbeGroup {
                    param,
                    index,
                    candidate_index: *candidate_index,
                    variants: Vec::new(),
                })
            })
            .collect();
        if groups.is_empty() {
            return Ok(());
        }
        let grid = cfg.normalized_grid();
        let mut seen: HashSet<_> = pending
            .iter()
            .map(|(_, p)| dedup_key(&p.checked, quality.auto_flip_sign).to_owned())
            .collect();
        seen.extend(session.hashes.keys().cloned());
        let market = session
            .market
            .parse::<qsuite_core::MarketDomain>()
            .map_err(|e| LlmError::Config(e.to_string()))?;
        for group in &mut groups {
            let original = &pending[group.index].1;
            let raw = original
                .unflipped_toml
                .as_deref()
                .unwrap_or(&original.expr_toml);
            for &w in &grid {
                if w == group.param.default_value {
                    continue;
                }
                let Ok(toml) = replace_int_param_toml(raw, &group.param.name, w) else {
                    continue;
                };
                let Precheck::Ready(variant) = self.precheck(market, &toml)? else {
                    continue;
                };
                if seen.insert(dedup_key(&variant.checked, quality.auto_flip_sign).to_owned()) {
                    group.variants.push((w, variant));
                }
            }
        }
        let promoted = self.evaluate_probe_batch(session, &mut groups)?;
        for mut group in groups {
            group.variants.retain(|(_, p)| {
                check_complexity_gate(&p.spec, &self.config.complexity_gate).is_ok()
            });
            let original = &mut *pending[group.index].1;
            let from = group.param.default_value;
            let mut samples: Vec<_> = group
                .variants
                .iter()
                .filter_map(|(w, p)| p.probe_sample(*w))
                .collect();
            samples.push(original.probe_sample(from).expect("eligible default"));
            let Some(to) = select_best_probe_window(
                &samples,
                from,
                &self.config.quality_gate,
                &self.config.window_probe,
            ) else {
                // Reserving or blacklisting the original would also block every
                // variant that a less restrictive task could have selected.
                for (window, variant) in group.variants {
                    if let Some(Ok(eval)) = variant.evaluation {
                        original.task_restricted_probe |= is_task_only_rejection(
                            &eval.style_failures,
                            &eval.verdict,
                            &eval.report,
                            eval.universe_avg,
                            session.arena_gate.as_ref(),
                        );
                        if !eval.style_failures.is_empty() {
                            original
                                .probe_style_failures
                                .insert(window, eval.style_failures);
                        }
                    }
                }
                continue;
            };
            let (_, winner) = group
                .variants
                .into_iter()
                .find(|(w, _)| *w == to)
                .expect("selected probe");
            *original = *winner;
            original.probe_audit = Some(WindowProbeAudit {
                param: group.param.name,
                from,
                to,
                tested: samples
                    .iter()
                    .filter(|s| s.window != from)
                    .map(|s| s.window)
                    .collect(),
                passed: samples
                    .iter()
                    .filter(|s| s.passed)
                    .map(|s| s.window)
                    .collect(),
            });
        }
        if let Some(promoted) = promoted {
            session.promote_warmup(self.factor_store, promoted, pending)?;
        }
        Ok(())
    }

    fn evaluate_probe_batch(
        &self,
        session: &mut MiningSession,
        groups: &mut [ProbeGroup],
    ) -> Result<Option<ContextMeta>, LlmError> {
        let quality = &self.config.quality_gate;
        let variants = groups
            .iter()
            .flat_map(|g| g.variants.iter().map(|(_, p)| &p.checked));
        session.hashes.extend(lookup_history(
            self.factor_store,
            session.mining_arena_id,
            variants,
            quality.auto_flip_sign,
            session.eval.as_ref().map(|e| e.ic_horizon as u32),
        )?);
        let mut jobs: Vec<_> = groups
            .iter_mut()
            .enumerate()
            .flat_map(|(index, group)| {
                let candidate_index = group.candidate_index;
                std::mem::take(&mut group.variants)
                    .into_iter()
                    .map(move |(window, pending)| ((index, window), candidate_index, pending))
            })
            .filter(|(_, _, p)| {
                !session
                    .hashes
                    .contains_key(dedup_key(&p.checked, quality.auto_flip_sign))
            })
            .collect();

        let loaded = session.context().warmup_days;
        while let Some(days) = jobs.iter().map(|(_, _, p)| p.checked.warmup_days).max() {
            let warmup = days.max(loaded);
            let first = session.perf.eval.timings.len();
            let mut refs = jobs
                .iter_mut()
                .map(|(_, i, p)| (*i, p.as_mut()))
                .collect::<Vec<_>>();
            let meta = match session.evaluate(&mut refs, quality, warmup, true) {
                Ok(meta) => meta,
                Err(error @ LlmError::Eval(_))
                    if days > loaded && !self.stop_flag.load(Ordering::Relaxed) =>
                {
                    log::warn!("Skipping probe warmup {days}: {error}");
                    jobs.retain(|(_, _, p)| p.checked.warmup_days < days);
                    continue;
                }
                Err(error) => return Err(error),
            };
            for (((index, window), _, pending), timing) in jobs
                .into_iter()
                .zip(&mut session.perf.eval.timings[first..])
            {
                timing.probe_window = Some(window);
                groups[index].variants.push((window, pending));
            }
            return Ok((warmup > loaded).then_some(meta));
        }
        Ok(None)
    }
}
type StagedCandidate<'a> = (usize, &'a GeneratedCandidate, Result<Precheck, LlmError>);
impl MiningSession<'_> {
    fn eval_config(&self) -> Result<&EvalConfig, LlmError> {
        self.eval.as_ref().ok_or_else(|| {
            LlmError::Config(format!(
                "cross-sectional evaluation is not supported for market {:?}",
                self.market
            ))
        })
    }
    fn eval_crypto_factor(
        &mut self,
        expr_toml: &str,
        instruments: &[String],
        eval_config: &qsuite_eval::TimeSeriesEvalConfig,
        timing: &mut RoundTiming,
    ) -> Result<qsuite_eval::TimeSeriesEvalReport, LlmError> {
        let eval_req = qsuite_worker_proto::EvalCryptoFactorRequest {
            spec_toml: expr_toml.to_owned(),
            params: BTreeMap::new(),
            instruments: instruments.to_vec(),
            eval_config: eval_config.clone(),
            include_series: false,
        };
        let req = qsuite_worker_proto::ComputeRequest::EvalCryptoFactor(Box::new(eval_req.clone()));
        let resp = timed(&mut timing.eval_ms, || {
            let mut supply = SupplyGuard::new(self.backend, ComputeKind::EvalCryptoFactor, 1, 1);
            supply.backend().execute(req, self.stop)
        })?;
        match resp {
            qsuite_worker_proto::ComputeResponse::CryptoFactorEvaluated(report) => {
                qsuite_worker_proto::validate_crypto_eval_report(&eval_req, &report)
                    .map_err(|e| LlmError::Parse(e.to_string()))?;
                Ok(*report)
            }
            _ => Err(LlmError::Parse(
                "unexpected compute response for EvalCryptoFactor".into(),
            )),
        }
    }
    fn has_accepted(&self, factor_id: i64) -> bool {
        self.accepted_meta.contains_key(&factor_id)
            || self.direct_exact_accepted.contains(&factor_id)
    }
    fn context(&self) -> &ContextMeta {
        self.context.as_ref().expect("loaded context")
    }
    fn fingerprint_request(
        &self,
        warmup_days: usize,
        items: Vec<(i64, String)>,
    ) -> Result<ComputeFingerprintsBatch, LlmError> {
        Ok(ComputeFingerprintsBatch {
            eval: self.eval_config()?.clone(),
            fp: self.fp.clone(),
            warmup_days,
            items,
        })
    }
    fn sync_history_meta_and_backfill(&mut self, store: &FactorService) -> Result<(), LlmError> {
        let start = Instant::now();
        let meta = self.context().clone();
        let (target_gen, accepted_meta, missing_ids) = loop {
            let generation = store.arena_accepted_generation(self.mining_arena_id)?;
            let mut accepted_meta = BTreeMap::<i64, (String, usize)>::new();
            let mut missing_ids = Vec::<i64>::new();
            let mut after_id = i64::MIN;
            let mut restarted = false;
            loop {
                let page = store.list_accepted_expr_fingerprint_meta_page_in_arena_for_horizon(
                    self.mining_arena_id,
                    &meta.fp_config_hash,
                    meta.expected_dims,
                    after_id,
                    ACCEPTED_SCAN_PAGE,
                    self.eval.as_ref().map(|e| e.ic_horizon as u32),
                )?;
                if page.is_empty() {
                    break;
                }
                for row in page {
                    after_id = row.factor_id;
                    match row.fp {
                        Some(pair) => {
                            accepted_meta.insert(row.factor_id, pair);
                        }
                        None => missing_ids.push(row.factor_id),
                    }
                }
                if store.arena_accepted_generation(self.mining_arena_id)? != generation {
                    restarted = true;
                    break;
                }
            }
            if !restarted {
                break (generation, accepted_meta, missing_ids);
            }
        };
        // Track removed IDs for worker panel cache invalidation.
        for &old_id in self
            .accepted_meta
            .keys()
            .chain(self.direct_exact_accepted.iter())
        {
            if !accepted_meta.contains_key(&old_id)
                && !missing_ids.contains(&old_id)
                && !self.invalidated.contains(&old_id)
            {
                self.invalidated.push(old_id);
            }
        }
        self.perf.dedup.fingerprint_read_ms += elapsed_ms(start);
        let mut accepted_meta = accepted_meta;
        let mut direct_exact_accepted = BTreeSet::new();
        let mut backfill_items = Vec::new();
        if !missing_ids.is_empty() {
            let exprs =
                store.load_factor_exprs_by_ids_in_arena(self.mining_arena_id, &missing_ids)?;
            let missing_items: Vec<(i64, String)> = missing_ids
                .iter()
                .filter_map(|id| exprs.get(id).map(|e| (*id, e.clone())))
                .collect();
            if missing_items.len() != missing_ids.len() {
                return Err(LlmError::Parse(
                    "missing expression TOML for accepted factor backfill".into(),
                ));
            }
            let eval_cfg = self.eval_config()?;
            for (id, raw_toml) in missing_items {
                let fits_current_warmup = FactorSpec::parse_toml(&raw_toml)
                    .and_then(|spec| spec.with_param_overrides(&eval_cfg.param_overrides))
                    .and_then(|eff| qsuite_factor::check_factor(&eff))
                    .is_ok_and(|checked| checked.warmup_days <= meta.warmup_days);
                if fits_current_warmup {
                    backfill_items.push((id, raw_toml));
                } else {
                    direct_exact_accepted.insert(id);
                }
            }
        }
        if !backfill_items.is_empty() {
            let expected: HashSet<i64> = backfill_items.iter().map(|(id, _)| *id).collect();
            let mut seen = HashSet::new();
            let invalid = || LlmError::Parse("invalid fingerprint response".into());
            let total = backfill_items.len();
            let req = self.fingerprint_request(meta.warmup_days, backfill_items)?;
            let mut supply =
                SupplyGuard::new(self.backend, ComputeKind::ComputeFingerprints, total, total);
            let mut stream_err: Option<LlmError> = None;
            let res = supply
                .backend()
                .compute_fingerprints_stream(req, self.stop, &mut |out| {
                    if meta != out.meta {
                        let err = LlmError::Config("fingerprint context changed".into());
                        stream_err = Some(err);
                        return Err(LlmError::Config("fingerprint context changed".into()));
                    }
                    self.perf.engine.merge(out.perf);
                    let mut prepared_rows = Vec::with_capacity(out.fingerprints.len());
                    for (id, wire) in out.fingerprints {
                        if !expected.contains(&id)
                            || !seen.insert(id)
                            || wire.fp_config_hash != meta.fp_config_hash
                            || (wire.security_count, wire.sample_days) != meta.expected_dims
                        {
                            return Err(invalid());
                        }
                        let raw = RawCandidateFingerprint::from_wire(wire, &out.blobs)?;
                        if !raw.is_zlib() {
                            return Err(invalid());
                        }
                        let expanded = raw.expanded_len()?;
                        let sha =
                            store.prepare_verified_zlib_blob(&raw.blob, &raw.wire.blob_sha256)?;
                        prepared_rows.push((id, raw, sha, expanded));
                    }
                    if !prepared_rows.is_empty() {
                        let neuts: Vec<String> = prepared_rows
                            .iter()
                            .map(|(_, raw, _, _)| raw.wire.neutralize.to_string())
                            .collect();
                        store.write_tx(|tx| {
                            let batch: Vec<PreparedRawFingerprint<'_>> = prepared_rows
                                .iter()
                                .zip(&neuts)
                                .map(|((id, raw, sha, _), neut)| PreparedRawFingerprint {
                                    factor_id: *id,
                                    fp_config_hash: &raw.wire.fp_config_hash,
                                    data_latest_date: &raw.wire.data_latest_date,
                                    start_date: &raw.wire.start_date,
                                    end_date: &raw.wire.end_date,
                                    universe: &raw.wire.universe,
                                    neutralize: neut.as_str(),
                                    sample_days: raw.wire.sample_days,
                                    security_count: raw.wire.security_count,
                                    coverage_ratio: raw.wire.coverage_ratio,
                                    blob_sha256: sha,
                                })
                                .collect();
                            FactorService::write_raw_fingerprints_in(tx, &batch)
                        })?;
                    }
                    self.perf.dedup.fingerprints_computed += prepared_rows.len();
                    for (id, _, sha, expanded) in prepared_rows {
                        accepted_meta.insert(id, (sha, expanded));
                    }
                    Ok(())
                });
            drop(supply);
            if let Some(err) = stream_err {
                return Err(err);
            }
            res?;
            if seen.len() != expected.len() {
                return Err(invalid());
            }
        }
        if let Some((_, (_, expanded))) = accepted_meta.iter().next() {
            self.screen_lib.set_sample_fp_bytes(*expanded);
        }
        self.seen_generation = target_gen;
        self.accepted_meta = accepted_meta;
        self.direct_exact_accepted = direct_exact_accepted;
        Ok(())
    }
    fn evaluate(
        &mut self,
        jobs: &mut [(usize, &mut PendingCandidate)],
        quality: &QualityGateConfig,
        warmup_days: usize,
        probe: bool,
    ) -> Result<ContextMeta, LlmError> {
        let items = jobs
            .iter()
            .enumerate()
            .map(|(key_id, (candidate_index, p))| EvalCandidateItem {
                key_id,
                candidate_index: *candidate_index,
                expr_toml: p.expr_toml.clone(),
                unflipped_toml: p.unflipped_toml.clone(),
            })
            .collect();
        let extra_fields = if probe {
            self.round_fields
                .iter()
                .map(|f| f.as_str().to_owned())
                .collect()
        } else {
            vec![]
        };
        let count = jobs.len();
        let eval = self.eval_config()?.clone();
        let mut supply = SupplyGuard::new(self.backend, ComputeKind::EvalCandidates, count, count);
        let out = supply.backend().eval_candidates(
            EvalCandidatesBatch {
                eval,
                fp: self.fp.clone(),
                quality_gate: quality.clone(),
                warmup_days,
                probe,
                extra_fields,
                items,
            },
            self.stop,
        )?;
        drop(supply);
        if out.items.len() != jobs.len()
            || out.batch.timings.len() != jobs.len()
            || out.meta.warmup_days != warmup_days
            || (!probe && self.context.as_ref().is_some_and(|c| c != &out.meta))
        {
            return Err(LlmError::Parse("invalid evaluation batch".into()));
        }
        if self.context.is_none() {
            self.context = Some(out.meta.clone());
            self.screen_lib.reset();
        }
        self.perf.engine.merge(out.perf);
        self.perf.memory = out.memory;
        let batch = out.batch;
        self.perf.eval.peak_reserved_bytes = self
            .perf
            .eval
            .peak_reserved_bytes
            .max(batch.peak_reserved_bytes);
        self.perf.eval.forward_shared_batches += batch.forward_shared_batches;
        self.perf.eval.forward_prepare_ms += batch.forward_prepare_ms;
        self.perf
            .eval
            .record_batch(batch.timings, batch.stats, probe);
        let mut seen = HashSet::new();
        for result in out.items {
            if !seen.insert(result.key_id) {
                return Err(LlmError::Parse("duplicate evaluation key".into()));
            }
            let (_, p) = jobs
                .get_mut(result.key_id)
                .ok_or_else(|| LlmError::Parse("unknown evaluation key".into()))?;
            let expr_matches = (result.expr_toml == p.expr_toml
                && result.unflipped_toml == p.unflipped_toml)
                || (quality.auto_flip_sign
                    && result.unflipped_toml.as_deref() == Some(p.expr_toml.as_str())
                    && qsuite_worker_proto::gate::negate_factor_toml(&p.expr_toml)
                        .is_ok_and(|flipped| flipped == result.expr_toml));
            if !expr_matches {
                return Err(LlmError::Parse(
                    "candidate evaluation response expression mismatch".into(),
                ));
            }
            if p.expr_toml != result.expr_toml {
                p.expr_toml = result.expr_toml;
                p.spec = FactorSpec::parse_toml(&p.expr_toml)?;
                p.checked = check_factor_for_market(&p.spec, p.checked.market)?;
            }
            p.unflipped_toml = result.unflipped_toml;
            p.raw_rank_ic_mean = result.raw_rank_ic_mean;
            p.probe_screened_out = matches!(result.evaluation, Ok(None));
            p.evaluation = match result.evaluation {
                Err(e) => Some(Err(LlmError::Parse(e.message))),
                Ok(None) => None,
                Ok(Some(q)) => {
                    let fingerprint = q
                        .fingerprint
                        .map(|wire| RawCandidateFingerprint::from_wire(wire, &out.blobs))
                        .transpose()?;
                    if q.verdict.passed != fingerprint.is_some() {
                        return Err(LlmError::Parse("inconsistent candidate response".into()));
                    }
                    let expected_eval = self.eval_config()?;
                    let manifest_id = self.backend.manifest_id().ok_or_else(|| {
                        LlmError::Parse(
                            "missing trusted manifest_id for cross-sectional eval verification"
                                .into(),
                        )
                    })?;
                    qsuite_worker_proto::validate_candidate_eval_report(
                        &p.expr_toml,
                        expected_eval,
                        &manifest_id,
                        &q.report,
                    )
                    .map_err(|e| LlmError::Parse(e.to_string()))?;
                    if fingerprint.is_some() {
                        self.cleanup
                            .entry((out.meta.panel_scope.clone(), warmup_days))
                            .or_default()
                            .push(p.checked.expr_hash.clone());
                    }
                    let style_failures =
                        crate::firewall::evaluate_style_gate(&q.report, &self.style_gate);
                    let mut verdict = q.verdict;
                    let mut fingerprint = fingerprint;
                    if !style_failures.is_empty() {
                        verdict.passed = false;
                        fingerprint = None;
                    }
                    Some(Ok(QualityEvaluation {
                        report: q.report,
                        health: q.health,
                        verdict,
                        style_failures,
                        universe_avg: q.universe_avg,
                        fingerprint,
                    }))
                }
            };
        }
        Ok(out.meta)
    }
    fn evaluate_candidates(
        &mut self,
        staged: &mut [StagedCandidate<'_>],
        offset: usize,
        warmup_days: usize,
        quality: &QualityGateConfig,
    ) -> Result<(), LlmError> {
        let mut jobs = staged
            .iter_mut()
            .filter_map(|(i, _, s)| match s {
                Ok(Precheck::Ready(p)) => Some((*i + offset, p.as_mut())),
                _ => None,
            })
            .collect::<Vec<_>>();
        self.round_fields = batch_fields(self.eval_config()?, jobs.iter().map(|(_, p)| &p.spec))?;
        self.evaluate(&mut jobs, quality, warmup_days, false)?;
        Ok(())
    }
    // Resolve identity after sign selection and window probing. A global factor can
    // be algebraically equivalent without owning the candidate's exact program.
    fn reevaluate_stored_exprs(
        &mut self,
        store: &FactorService,
        pending: &mut [(usize, &mut PendingCandidate)],
        quality: &QualityGateConfig,
    ) -> Result<(), LlmError> {
        let mut jobs = Vec::new();
        for (index, p) in pending.iter_mut() {
            if matches!(p.evaluation, Some(Ok(_)))
                && let Some(stored) = store.stored_equivalent_expr(&p.checked)?
            {
                p.spec = stored.spec.clone();
                p.expr_toml.clone_from(&stored.expr_toml);
                p.checked = stored;
                p.unflipped_toml = None;
                p.rebound_to_stored_expr = true;
                jobs.push((*index, &mut **p));
            }
        }
        let Some(days) = jobs.iter().map(|(_, p)| p.checked.warmup_days).max() else {
            return Ok(());
        };
        let loaded = self.context().warmup_days;
        if days > loaded {
            self.context = None;
        }
        let mut fixed = quality.clone();
        fixed.auto_flip_sign = false;
        let meta = self.evaluate(&mut jobs, &fixed, loaded.max(days), false)?;
        if days > loaded {
            self.promote_warmup(store, meta, pending)?;
        }
        Ok(())
    }
    fn promote_warmup(
        &mut self,
        store: &FactorService,
        meta: ContextMeta,
        pending: &mut [(usize, &mut PendingCandidate)],
    ) -> Result<(), LlmError> {
        self.context = Some(meta);
        self.screen_lib.reset();
        self.sync_history_meta_and_backfill(store)?;
        self.round_external_delta.clear();
        let meta = self.context().clone();
        let mut mismatched = vec![];
        for (i, (_, p)) in pending.iter().enumerate() {
            if let Some(fp) = p.fingerprint()
                && (fp.expected_dims() != meta.expected_dims
                    || fp.wire.fp_config_hash != meta.fp_config_hash)
            {
                mismatched.push((i as i64, p.expr_toml.clone()));
            }
        }
        if !mismatched.is_empty() {
            let expected = mismatched.len();
            let mut seen = 0usize;
            let req = self.fingerprint_request(meta.warmup_days, mismatched)?;
            let mut supply = SupplyGuard::new(
                self.backend,
                ComputeKind::RefreshFingerprints,
                expected,
                expected,
            );
            supply
                .backend()
                .refresh_fingerprints_stream(req, self.stop, &mut |out| {
                    if out.meta != meta {
                        return Err(LlmError::Config("refresh context changed".into()));
                    }
                    self.perf.engine.merge(out.perf);
                    for (i, wire) in out.fingerprints {
                        let p = &mut pending
                            .get_mut(i as usize)
                            .ok_or_else(|| LlmError::Parse("invalid refresh position".into()))?
                            .1;
                        self.cleanup
                            .entry((meta.panel_scope.clone(), meta.warmup_days))
                            .or_default()
                            .push(p.checked.expr_hash.clone());
                        if let Some(Ok(q)) = &mut p.evaluation {
                            q.fingerprint =
                                Some(RawCandidateFingerprint::from_wire(wire, &out.blobs)?);
                        }
                        seen += 1;
                    }
                    Ok(())
                })?;
            drop(supply);
            if seen != expected {
                return Err(LlmError::Parse("incomplete fingerprint refresh".into()));
            }
        }
        Ok(())
    }
    fn exact(
        &mut self,
        store: &FactorService,
        gate: &DedupGateConfig,
        candidates: Vec<DedupCandidateSpec>,
        intra_round_pairs: Vec<(usize, usize)>,
    ) -> Result<ExactDedupOutput, LlmError> {
        let needed: Vec<i64> = candidates
            .iter()
            .flat_map(|c| c.historical_suspect_ids.iter().copied())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let expr_map = store.load_factor_exprs_by_ids_in_arena(self.mining_arena_id, &needed)?;
        let historical_factors: Vec<(i64, String)> = needed
            .into_iter()
            .filter_map(|id| expr_map.get(&id).map(|e| (id, e.clone())))
            .collect();
        let total_hist: usize = candidates
            .iter()
            .map(|c| c.historical_suspect_ids.len())
            .sum();
        let units = total_hist.saturating_add(intra_round_pairs.len()).max(1);
        let par = candidates.len().max(1);
        let meta = self.context().clone();
        let eval = self.eval_config()?.clone();
        let mut warmup_days = meta.warmup_days;
        for c in &candidates {
            if let Ok(spec) = FactorSpec::parse_toml(&c.expr_toml)
                && let Ok(eff) = spec.with_param_overrides(&eval.param_overrides)
                && let Ok(checked) = qsuite_factor::check_factor(&eff)
            {
                warmup_days = warmup_days.max(checked.warmup_days);
            }
        }
        for (_, raw_toml) in &historical_factors {
            if let Ok(spec) = FactorSpec::parse_toml(raw_toml)
                && let Ok(eff) = spec.with_param_overrides(&eval.param_overrides)
                && let Ok(checked) = qsuite_factor::check_factor(&eff)
            {
                warmup_days = warmup_days.max(checked.warmup_days);
            }
        }
        let mut supply = SupplyGuard::new(self.backend, ComputeKind::ExactDedup, units, par);
        let mut out = supply.backend().exact_dedup(
            ExactDedupBatch {
                eval,
                fp: self.fp.clone(),
                dedup_gate: gate.clone(),
                panel_scope: meta.panel_scope,
                warmup_days,
                candidates,
                historical_factors,
                intra_round_pairs,
            },
            self.stop,
        )?;
        drop(supply);
        self.perf.engine.merge(std::mem::take(&mut out.perf));
        self.perf.dedup.merge(std::mem::take(&mut out.dedup));
        self.portfolios.append(&mut out.replacement_portfolios);
        Ok(out)
    }
    fn prepare_dedup_gate(
        &mut self,
        store: &FactorService,
        gate: &DedupGateConfig,
        pending: Vec<(usize, &mut PendingCandidate)>,
    ) -> Result<(), LlmError> {
        let mut passing = pending
            .into_iter()
            .filter(|(_, p)| p.fingerprint().is_some())
            .collect::<Vec<_>>();
        if passing.is_empty() {
            return Ok(());
        }
        self.sync_history_meta_and_backfill(store)?;
        self.round_external_delta.clear();
        let meta = self.context().clone();
        self.perf.dedup.quality_passed += passing.len();
        self.perf.dedup.historical_fingerprints = self.accepted_meta.len();
        let start = Instant::now();

        let mut candidate_blobs = Vec::new();
        let mut candidate_wires = Vec::with_capacity(passing.len());
        let mut pos_by_temp_id = Vec::with_capacity(passing.len());
        for (idx, (pos, p)) in passing.iter().enumerate() {
            let raw = p.fingerprint().unwrap();
            let wire = raw.push_into(&mut candidate_blobs)?;
            // Negative IDs isolate candidates from positive historical factor IDs.
            candidate_wires.push(WireCurationRep {
                factor_id: -((idx as i64) + 1),
                fingerprint: wire,
            });
            pos_by_temp_id.push(*pos);
        }
        let plan = self
            .screen_lib
            .plan(&meta.fp_config_hash, &self.accepted_meta, true);
        let hist_pairs = passing.len().saturating_mul(self.accepted_meta.len());
        let intra_pairs_total = passing
            .len()
            .saturating_mul(passing.len().saturating_sub(1))
            / 2;
        let screen_units = hist_pairs.saturating_add(intra_pairs_total);
        let mut merged_hist: Vec<Vec<(i64, f64)>> = vec![Vec::new(); passing.len()];
        let mut merged_intra: Vec<Vec<(usize, f64)>> = vec![Vec::new(); passing.len()];
        let mut comparisons_total = 0usize;
        {
            let provider = MiningShardProvider::new(store, &meta, &plan, &self.screen_lib);
            let req = LogicalScreenRequest {
                domain: format!("mining:{}:{}", self.mining_arena_id, meta.panel_scope),
                snapshot_ref: None,
                fp_config_hash: meta.fp_config_hash.clone(),
                expected_dims: Some(meta.expected_dims),
                threshold: gate.max_abs_rank_corr,
                fp: self.fp.clone(),
                include_intra_candidates: true,
                signed: false,
                shards: plan.logical_shards.clone(),
                candidates: candidate_wires,
                candidate_blobs,
            };
            let mut supply = SupplyGuard::new(
                self.backend,
                ComputeKind::CurateScreen,
                screen_units,
                passing.len(),
            );
            supply
                .backend()
                .execute_screen_stream(req, &provider, self.stop, &mut |chunk| {
                    if chunk.matches.len() != chunk.candidate_range.len()
                        || chunk.candidate_range.end > passing.len()
                    {
                        return Err(qsuite_worker_proto::ProtoError::Invalid(
                            "mining screen response",
                        ));
                    }
                    comparisons_total =
                        comparisons_total.saturating_add(chunk.comparisons as usize);
                    for (local_offset, hits) in chunk.matches.into_iter().enumerate() {
                        let cand_idx = chunk.candidate_range.start + local_offset;
                        for hit in hits {
                            if hit.id > 0 {
                                merged_hist[cand_idx].push((hit.id, hit.approx_abs_corr));
                            } else if hit.id < 0 {
                                let other_idx = ((-hit.id) - 1) as usize;
                                if other_idx < cand_idx {
                                    merged_intra[cand_idx].push((other_idx, hit.approx_abs_corr));
                                }
                            }
                        }
                    }
                    Ok(StreamDecision::Continue)
                })?;
            drop(supply);
        }
        self.screen_lib.commit_plan(&plan);
        self.perf.dedup.history_pairs += comparisons_total;
        self.perf.coarse += start.elapsed();

        let mut candidates = Vec::with_capacity(passing.len());
        let mut pairs = Vec::new();
        for (cand_idx, (pos, p)) in passing.iter_mut().enumerate() {
            let hist_hits = &mut merged_hist[cand_idx];
            hist_hits.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
            hist_hits.dedup_by_key(|h| h.0);
            let intra_hits = &mut merged_intra[cand_idx];
            intra_hits.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
            intra_hits.dedup_by_key(|h| h.0);

            let mut suspect_ids: Vec<i64> = hist_hits.iter().map(|&(id, _)| id).collect();
            for &id in &self.direct_exact_accepted {
                if !suspect_ids.contains(&id) {
                    suspect_ids.push(id);
                }
            }
            self.perf.dedup.coarse_hits += suspect_ids.len();
            p.earlier = intra_hits
                .iter()
                .map(|&(other_idx, _)| pos_by_temp_id[other_idx])
                .collect();
            pairs.extend(p.earlier.iter().map(|&i| (i, *pos)));
            candidates.push(DedupCandidateSpec {
                candidate_pos: *pos,
                expr_hash: p.checked.expr_hash.clone(),
                expr_toml: p.expr_toml.clone(),
                historical_suspect_ids: suspect_ids,
            });
        }
        let mut out = self.exact(store, gate, candidates, pairs)?;
        self.cleanup
            .entry((meta.panel_scope, meta.warmup_days))
            .or_default()
            .extend(passing.iter().map(|(_, p)| p.checked.expr_hash.clone()));
        self.corrs = out
            .intra_round_corrs
            .into_iter()
            .map(|(a, b, c)| ((a, b), c))
            .collect();
        for (pos, p) in passing {
            p.conflicts = out
                .historical_conflicts_by_pos
                .remove(&pos)
                .ok_or_else(|| LlmError::Parse("missing dedup position".into()))?;
        }
        Ok(())
    }
    fn recheck_delta(
        &mut self,
        store: &FactorService,
        gate: &DedupGateConfig,
        mut candidate: DedupCandidateSpec,
        raw_fp: &RawCandidateFingerprint,
        delta_ids: &[i64],
    ) -> Result<Vec<(i64, f64)>, LlmError> {
        let meta = self.context().clone();
        // Partition delta factors by fingerprint availability and exact `(security_count, sample_days)`
        // compatibility so cross-warmup index constituent width differences route directly to
        // `ExactDedup` without aborting `CurateScreen`.
        let fp_rows = store.list_fingerprints(&meta.fp_config_hash, delta_ids)?;
        let fp_by_id: HashMap<i64, (usize, usize)> = fp_rows
            .into_iter()
            .map(|r| (r.factor_id, (r.security_count, r.sample_days)))
            .collect();
        let mut screenable_ids = Vec::with_capacity(delta_ids.len());
        let mut direct_exact_ids = Vec::new();
        for &id in delta_ids {
            if fp_by_id.get(&id).copied() == Some(meta.expected_dims) {
                screenable_ids.push(id);
            } else {
                direct_exact_ids.push(id);
            }
        }
        let mut hits = Vec::<(i64, f64)>::new();
        if !screenable_ids.is_empty() {
            let mut candidate_blobs = Vec::new();
            let wire = raw_fp.push_into(&mut candidate_blobs)?;
            let candidate_wires = vec![WireCurationRep {
                factor_id: -1,
                fingerprint: wire,
            }];
            let provider = RecheckShardProvider::new(store, &meta, &screenable_ids);
            let req = LogicalScreenRequest {
                domain: format!("mining-recheck:{}", self.mining_arena_id),
                snapshot_ref: None,
                fp_config_hash: meta.fp_config_hash.clone(),
                expected_dims: Some(meta.expected_dims),
                threshold: gate.max_abs_rank_corr,
                fp: self.fp.clone(),
                include_intra_candidates: false,
                signed: false,
                shards: vec![qsuite_worker_proto::LogicalScreenShard {
                    shard_id: 0,
                    total_shards: 1,
                    probe_base_revision: None,
                    target_revision: 0,
                    representative_count: screenable_ids.len(),
                    estimated_bytes: 0,
                }],
                candidates: candidate_wires,
                candidate_blobs,
            };
            let mut supply = SupplyGuard::new(
                self.backend,
                ComputeKind::CurateScreen,
                screenable_ids.len(),
                1,
            );
            supply
                .backend()
                .execute_screen_stream(req, &provider, self.stop, &mut |chunk| {
                    if let Some(row) = chunk.matches.into_iter().next() {
                        for hit in row {
                            if hit.id > 0 {
                                hits.push((hit.id, hit.approx_abs_corr));
                            }
                        }
                    }
                    Ok(StreamDecision::Continue)
                })?;
            drop(supply);
        }
        hits.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
        hits.dedup_by_key(|h| h.0);
        let mut suspect_ids: Vec<i64> = hits.into_iter().map(|(id, _)| id).collect();
        for id in direct_exact_ids {
            if !suspect_ids.contains(&id) {
                suspect_ids.push(id);
            }
        }
        if suspect_ids.is_empty() {
            return Ok(vec![]);
        }
        self.perf.dedup.coarse_hits += suspect_ids.len();
        candidate.historical_suspect_ids = suspect_ids;
        let pos = candidate.candidate_pos;
        self.exact(store, gate, vec![candidate], vec![])?
            .historical_conflicts_by_pos
            .remove(&pos)
            .ok_or_else(|| LlmError::Parse("missing delta result".into()))
    }
    fn finalize(&mut self) -> Result<(), LlmError> {
        if let Some(meta) = &self.context {
            let mut req = FinalizeRoundBatch {
                panel_scope: meta.panel_scope.clone(),
                warmup_days: meta.warmup_days,
                invalidated_factor_ids: std::mem::take(&mut self.invalidated),
                ..Default::default()
            };
            for (_, (hash, id)) in self.round_accepted.drain() {
                if !req.invalidated_factor_ids.contains(&id) {
                    req.accepted_promotions.push((hash, id));
                }
            }
            req.accepted_promotions.sort_by_key(|p| p.1);
            req.clear_stash_hashes = self
                .cleanup
                .remove(&(meta.panel_scope.clone(), meta.warmup_days))
                .unwrap_or_default();
            req.clear_stash_hashes
                .extend(req.accepted_promotions.iter().map(|p| p.0.clone()));
            self.backend.finalize_round(req, self.stop)?;
            for ((panel_scope, warmup_days), clear_stash_hashes) in self.cleanup.drain() {
                self.backend.finalize_round(
                    FinalizeRoundBatch {
                        panel_scope,
                        warmup_days,
                        clear_stash_hashes,
                        ..Default::default()
                    },
                    self.stop,
                )?;
            }
        }
        self.portfolios.clear();
        self.corrs.clear();
        Ok(())
    }
}

fn save_run(
    store: &FactorService,
    run: &MiningRunRecord,
    usage: TokenUsage,
) -> Result<(), LlmError> {
    store
        .update_mining_run(UpdateMiningRunInput {
            run_id: run.id,
            status: run.status,
            rounds_completed: run.rounds_completed,
            total_generated: run.total_generated,
            total_accepted: run.total_accepted,
            prompt_tokens: usage.prompt_tokens,
            completion_tokens: usage.completion_tokens,
        })
        .map(|_| ())
        .map_err(Into::into)
}

#[cfg(test)]
mod probe_tests {
    use super::*;
    #[test]
    fn screened_windows_still_support_neighbors_but_cannot_win() {
        let source = "[steps]\noutput='ts_mean(close, 20)'";
        let spec = FactorSpec::parse_toml(source).unwrap();
        let checked = qsuite_factor::check_factor(&spec).unwrap();
        let mut pending = PendingCandidate::new(spec, checked, source.into());
        assert!(pending.probe_sample(20).is_none());
        pending.raw_rank_ic_mean = Some(-0.03);
        pending.probe_screened_out = true;
        let sample = pending.probe_sample(20).unwrap();
        assert!(!sample.passed);
        assert_eq!(sample.raw_rank_ic_mean.to_bits(), (-0.03_f64).to_bits());
        let winner = ProbeSample {
            window: 60,
            raw_rank_ic_mean: -0.02,
            passed: true,
            fitness: 1.,
            two_sided_turnover: 0.2,
        };
        let select = |samples: &[ProbeSample]| {
            select_best_probe_window(
                samples,
                5,
                &QualityGateConfig::default(),
                &WindowProbeConfig::default(),
            )
        };
        assert_eq!(select(std::slice::from_ref(&winner)), None);
        assert_eq!(select(&[sample, winner]), Some(60));
        pending.probe_screened_out = false;
        pending.evaluation = Some(Err(LlmError::Parse("bad variant".into())));
        assert!(pending.probe_sample(20).is_none());
    }
}

#[cfg(test)]
mod telemetry_tests {
    use super::*;

    #[test]
    fn round_perf_omits_host_rss_and_keeps_worker_telemetry() {
        let mut perf = RoundPerf::default();
        perf.engine.fields_loaded = vec!["close".into()];
        let mut timing = RoundTiming::default();
        let cache = DedupPanelCache::new(16 * 1024 * 1024);
        let engine = DataEngine::new(qsuite_store::DataStore::new("unused"));
        perf.finish(&mut timing, qsuite_worker_proto::telemetry(&engine, &cache));
        assert!(timing.memory.is_none());
        assert_eq!(timing.data_engine.as_ref().unwrap().field_cache_mb, 0);
        assert_eq!(
            timing
                .dedup_breakdown
                .as_ref()
                .unwrap()
                .dedup_panel_cache_mb,
            0
        );
    }

    #[test]
    fn aggregate_sums_before_rounding_and_breaks_ties_by_name_and_index() {
        let candidates = (0..4)
            .rev()
            .map(|candidate_index| {
                let mut initial = FactorEvalRunTiming::default();
                initial.expr_eval.total_us = 500;
                initial.simulate.total_us = 600;
                initial.simulate.weights_and_neutralize_us = 250;
                initial.simulate.ic_us = 350;
                initial.expr_eval.op_timings = ["f", "b", "c", "d", "e", "a"]
                    .map(|op| qsuite_eval::OpTimingSummary {
                        op: op.into(),
                        calls: 1,
                        duration_us: if op == "f" { 500 } else { 250 },
                    })
                    .into();
                let mut flipped = FactorEvalRunTiming::default();
                flipped.simulate.total_us = 500;
                flipped.simulate.portfolio_exec_us = 250;
                flipped.simulate.quantiles_us = 250;
                CandidateTiming {
                    candidate_index,
                    initial,
                    flipped: Some(flipped),
                    total_ms: 5,
                    ..Default::default()
                }
            })
            .collect();
        let perf = EvalBreakdownPerf::aggregate(
            candidates,
            BatchPoolStats {
                active_workers: 4,
                ..Default::default()
            },
        );
        assert_eq!(
            (
                perf.workers,
                perf.sign_flips,
                perf.expr_eval_cpu_ms,
                perf.simulate_cpu_ms
            ),
            (4, 4, 2, 4)
        );
        assert_eq!(
            perf.top_ops
                .iter()
                .map(|op| op.op.as_str())
                .collect::<Vec<_>>(),
            ["f", "a", "b", "c", "d"]
        );
        assert_eq!((perf.top_ops[0].calls, perf.top_ops[0].cpu_ms), (4, 2));
        assert_eq!(perf.weights_and_neutralize_cpu_ms, 1);
        assert_eq!(perf.ic_cpu_ms, 1);
        assert_eq!(perf.portfolio_exec_cpu_ms, 1);
        assert_eq!(perf.quantiles_cpu_ms, 1);
        assert_eq!(
            perf.slowest_candidates
                .iter()
                .map(|c| (c.candidate_index, c.probe_window, c.sim_ms))
                .collect::<Vec<_>>(),
            [(0, None, 1), (1, None, 1), (2, None, 1)]
        );
    }

    #[test]
    fn eval_perf_acc_merges_probe_variants_and_dedups_loaded_fields() {
        let make = |candidate_index, probe_window, op: &str, expr_us, total_ms| {
            let mut initial = FactorEvalRunTiming::default();
            initial.expr_eval.total_us = expr_us;
            initial.expr_eval.op_timings = vec![qsuite_eval::OpTimingSummary {
                op: op.into(),
                calls: 1,
                duration_us: expr_us,
            }];
            CandidateTiming {
                candidate_index,
                probe_window,
                initial,
                total_ms,
                ..Default::default()
            }
        };
        let mut perf = RoundPerf::default();
        perf.engine.fields_loaded = vec!["vwap".into(), "close".into(), "vwap".into()];
        perf.eval.record_batch(
            vec![make(1, None, "TsMean", 600, 4)],
            BatchPoolStats {
                active_workers: 2,
                worker_busy_sum_ms: 4,
                queue_wait_sum_ms: 3,
                queue_wait_max_ms: 3,
                tail_idle_ms: 1,
                ..Default::default()
            },
            false,
        );
        perf.eval.record_batch(
            vec![
                make(1, Some(20), "TsMean", 700, 6),
                make(1, Some(60), "TsMean", 1_900, 12),
            ],
            BatchPoolStats {
                active_workers: 4,
                worker_busy_sum_ms: 18,
                queue_wait_sum_ms: 12,
                queue_wait_max_ms: 8,
                tail_idle_ms: 6,
                ..Default::default()
            },
            true,
        );
        let mut timing = RoundTiming::default();
        let cache = DedupPanelCache::new(16 * 1024 * 1024);
        perf.eval.probe_wall_ms = 9;
        let engine = DataEngine::new(qsuite_store::DataStore::new("unused"));
        perf.finish(&mut timing, qsuite_worker_proto::telemetry(&engine, &cache));

        assert_eq!(
            timing.data_engine.as_ref().unwrap().fields_loaded,
            ["close", "vwap"]
        );
        let eval = timing.eval_breakdown.as_ref().unwrap();
        assert_eq!(eval.workers, 4);
        assert_eq!(eval.probe_wall_ms, 9);
        assert_eq!(eval.evaluated_candidates, 1);
        assert_eq!(eval.probe_variants, 2);
        assert_eq!(eval.worker_busy_sum_ms, 22);
        assert_eq!(eval.probe_busy_sum_ms, 18);
        assert_eq!(eval.queue_wait_sum_ms, 15);
        assert_eq!(eval.queue_wait_max_ms, 8);
        assert_eq!(eval.tail_idle_ms, 7);
        assert_eq!(eval.expr_eval_cpu_ms, 3);
        assert_eq!(
            eval.top_ops,
            vec![OpPerf {
                op: "TsMean".into(),
                calls: 3,
                cpu_ms: 3,
            }]
        );
        assert_eq!(eval.slowest_candidates[0].probe_window, Some(60));
        assert_eq!(eval.slowest_candidates[2].probe_window, None);
        let serialized = json!(eval.slowest_candidates);
        assert_eq!(serialized[0]["probe_window"], json!(60));
        assert!(serialized[2].get("probe_window").is_none());
    }
}

#[test]
fn screen_library_handles_determinism_deltas_and_sha_replacement() {
    let mut lib = MiningScreenLibrary::new(1);
    let mut m1 = BTreeMap::new();
    m1.insert(1, ("sha_a".into(), 1024));
    m1.insert(2, ("sha_b".into(), 1024));
    let p1 = lib.plan("fp", &m1, true);
    assert_eq!(p1.logical_shards.len(), 1);
    let rev1 = p1.logical_shards[0].target_revision;
    assert_eq!(p1.logical_shards[0].probe_base_revision, Some(rev1));
    lib.commit_plan(&p1);

    // Same members with zero changes yields empty delta and exact warm revision.
    let p_warm = lib.plan("fp", &m1, true);
    assert_eq!(p_warm.logical_shards[0].target_revision, rev1);
    assert_eq!(p_warm.logical_shards[0].probe_base_revision, Some(rev1));
    let d_warm = p_warm.deltas[0].as_ref().unwrap();
    assert!(d_warm.added_ids.is_empty() && d_warm.removed_ids.is_empty());

    // Changing blob_sha256 for factor 1 treats it as remove + add with a new revision.
    let mut m2 = BTreeMap::new();
    m2.insert(1, ("sha_a_v2".into(), 1024));
    m2.insert(3, ("sha_c".into(), 1024));
    let p2 = lib.plan("fp", &m2, true);
    let rev2 = p2.logical_shards[0].target_revision;
    assert_ne!(rev2, rev1);
    assert_eq!(p2.logical_shards[0].probe_base_revision, Some(rev1));
    let d2 = p2.deltas[0].as_ref().unwrap();
    assert_eq!(d2.added_ids, vec![1, 3]);
    assert_eq!(d2.removed_ids, vec![1, 2]);
    lib.commit_plan(&p2);

    let m2_sha: BTreeMap<i64, String> = m2.into_iter().map(|(k, (s, _))| (k, s)).collect();
    let hist_delta = lib.shard_delta_for(0, rev1, &m2_sha).unwrap();
    assert_eq!(hist_delta.added_ids, vec![1, 3]);
    assert_eq!(hist_delta.removed_ids, vec![1, 2]);
}
