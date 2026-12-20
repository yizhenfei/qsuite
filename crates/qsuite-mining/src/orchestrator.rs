use crate::index::StudyIndex;
use crate::*;
use qsuite_data_engine::DataEngine;
#[cfg(test)]
use qsuite_eval::FactorEvalRunTiming;
use qsuite_eval::{
    BatchPoolStats, ComputePool, DedupPanelCache, EvalConfig, FactorEvalReport, FactorFingerprint,
    FingerprintConfig, PreparedFingerprint, default_compute_threads, screen_prepared,
    screen_prepared_batch,
};
use qsuite_factor::{CheckedFactor, FactorSpec, FieldSet, check_factor};
use qsuite_factor_store::*;
use qsuite_worker_proto::{
    CandidateTiming, ComputeFingerprintsBatch, ContextMeta, DedupCandidateSpec,
    EphemeralPanelStash, EvalCandidateItem, EvalCandidatesBatch, ExactDedupBatch, ExactDedupOutput,
    FinalizeRoundBatch, KernelSession, PortfolioPair, WorkerTelemetry,
};
pub use qsuite_worker_proto::{
    DataEnginePerf, DedupBreakdownPerf, EvalBreakdownPerf, OpPerf, SlowCandidatePerf,
};
use serde_json::{Value, json};
use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

const MAX_CONSECUTIVE_PARSE_ERRORS: usize = 3;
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
    pub repair_ms: u64,
    pub ctx_ms: u64,
    pub eval_ms: u64,
    pub dedup_ms: u64,
    pub repairs: usize,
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
        self.repair_ms = self.repair_ms.saturating_add(other.repair_ms);
        self.ctx_ms = self.ctx_ms.saturating_add(other.ctx_ms);
        self.eval_ms = self.eval_ms.saturating_add(other.eval_ms);
        self.dedup_ms = self.dedup_ms.saturating_add(other.dedup_ms);
        self.repairs = self.repairs.saturating_add(other.repairs);
    }
}

#[cfg(any(target_os = "linux", test))]
fn parse_proc_status_memory(text: &str) -> Option<MemoryPerf> {
    let mib = |key: &str| {
        let mut parts = text
            .lines()
            .find_map(|line| line.strip_prefix(key))?
            .split_whitespace();
        let kb = parts.next()?.parse::<u64>().ok()?;
        (parts.next() == Some("kB")).then_some(kb / 1024)
    };
    Some(MemoryPerf {
        field_cache_mb: None,
        rss_mb: mib("VmRSS:")?,
        hwm_mb: mib("VmHWM:"),
        dedup_panel_cache_mb: None,
        dedup_panel_cache_entries: None,
    })
}

#[cfg(target_os = "linux")]
fn sample_process_memory() -> Option<MemoryPerf> {
    parse_proc_status_memory(&std::fs::read_to_string("/proc/self/status").ok()?)
}

#[cfg(not(target_os = "linux"))]
fn sample_process_memory() -> Option<MemoryPerf> {
    None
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

pub struct MineOrchestrator<'a> {
    study_id: Option<i64>,
    engine: RefCell<DataEngine>,
    backend: RefCell<Option<Box<dyn ComputeBackend + 'a>>>,
    index: Arc<FingerprintIndex>,
    factor_store: &'a FactorStore,
    config: MineConfig,
    raw_config_toml: String,
    stop_flag: Arc<AtomicBool>,
    drain_flag: Arc<AtomicBool>,
    max_eval_concurrency: usize,
    memory_budget: Option<&'a MiningMemory>,
    pool: Option<&'a ComputePool>,
    panel_cache: Option<&'a DedupPanelCache>,
    log: Option<&'a dyn Fn(String)>,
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
        timing.memory = sample_process_memory().map(|mut mem| {
            mem.field_cache_mb = Some(field_cache_mb);
            mem.dedup_panel_cache_mb = Some(cache_mb);
            mem.dedup_panel_cache_entries = Some(cache_entries);
            mem
        });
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
    store: &FactorStore,
    study_id: i64,
    candidates: impl Iterator<Item = &'a CheckedFactor>,
    auto_flip: bool,
) -> Result<HistoryMatches, LlmError> {
    let candidates: Vec<_> = candidates.collect();
    let hashes: Vec<_> = candidates
        .iter()
        .map(|c| c.canonical_hash.as_str())
        .collect();
    let history = store.lookup_canonical_history_in_study(study_id, &hashes)?;
    let mut matches = HistoryMatches::new();
    for checked in candidates {
        let Some(entries) = history.get(&checked.canonical_hash) else {
            continue;
        };
        if let Some(entry) = entries.iter().find(|entry| {
            auto_flip
                || entry.expr_hash.as_deref() == Some(checked.expr_hash.as_str())
                || FactorSpec::parse_toml(&entry.expr_toml)
                    .ok()
                    .and_then(|spec| check_factor(&spec).ok())
                    .is_some_and(|c| c.oriented_canonical_hash == checked.oriented_canonical_hash)
        }) {
            matches.insert(
                dedup_key(checked, auto_flip).to_owned(),
                (entry.factor_id, entry.status),
            );
        }
    }
    Ok(matches)
}

struct MiningSession<'a> {
    study_id: i64,
    segment_seq: i32,
    perf: RoundPerf,
    backend: &'a mut dyn ComputeBackend,
    stop: &'a AtomicBool,
    index: Arc<Mutex<StudyIndex>>,
    seen_epoch: u64,
    portfolios: BTreeMap<i64, PortfolioPair>,
    corrs: HashMap<(usize, usize), f64>,
    invalidated: Vec<i64>,
    cleanup: HashMap<(String, usize), Vec<String>>,
    eval: EvalConfig,
    fp: FingerprintConfig,
    context: Option<ContextMeta>,
    fingerprints: Vec<(i64, Arc<PreparedFingerprint>)>,
    round_accepted: HashMap<usize, (String, i64)>,
    round_fields: FieldSet,
    accepted: Vec<FactorRecord>,
    hashes: HistoryMatches,
}

enum Precheck {
    Rejected(RejectedCandidate),
    Ready(Box<PendingCandidate>),
}

type AttemptHashes<'a> = Option<(&'a str, &'a str)>;

type AttemptOutcome = (MiningOutcome, RoundFeedbackItem);

struct RejectedCandidate {
    outcome: MiningOutcome,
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
}

struct QualityEvaluation {
    report: FactorEvalReport,
    verdict: QualityVerdict,
    health: qsuite_eval::SignalHealthSummary,
    universe_avg: f64,
    fingerprint: Option<FactorFingerprint>,
}

struct PendingCandidate {
    spec: FactorSpec,
    checked: CheckedFactor,
    expr_toml: String,
    unflipped_toml: Option<String>,
    raw_rank_ic_mean: Option<f64>,
    probe_screened_out: bool,
    probe_audit: Option<WindowProbeAudit>,
    evaluation: Option<Result<QualityEvaluation, LlmError>>,
    conflicts: Vec<(i64, f64)>,
    earlier: Vec<usize>,
}

#[derive(Default)]
struct RecordedRound {
    candidates: Vec<GeneratedCandidate>,
    feedback: Vec<RoundFeedbackItem>,
    assistant_response: Option<String>,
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
    study_id: i64,
    store: &FactorStore,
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
                    .get_factor_in_study(Some(study_id), &id.to_string())?
                    .status
                    .to_string(),
                None => "unknown".into(),
            },
        },
        MiningOutcome::TooCorrelated => SanitizedOutcome::from_correlated_conflict(
            match detail["conflict_id"].as_i64() {
                Some(id) => {
                    store
                        .get_factor_in_study(Some(study_id), &id.to_string())?
                        .expr_toml
                }
                None => String::new(),
            },
            detail["corr"].as_f64().unwrap_or_default(),
        ),
        MiningOutcome::QualityFailed => {
            serde_json::from_value(json!({"kind": "quality_failed", "details": {
                "coverage": feedback["coverage_bucket"].as_str().unwrap_or("low"),
                "stability": feedback["stability_bucket"].as_str().unwrap_or("low"),
                "failed_checks": detail["failures"].as_array().cloned().unwrap_or_default(),
            }}))
            .map_err(|error| LlmError::Parse(error.to_string()))?
        }
    };
    Ok(outcome)
}

impl<'a> MineOrchestrator<'a> {
    pub fn new(
        engine: impl Into<DataEngine>,
        factor_store: &'a FactorStore,
        config: MineConfig,
        raw_config_toml: String,
        stop_flag: Arc<AtomicBool>,
    ) -> Self {
        Self {
            study_id: None,
            engine: RefCell::new(engine.into()),
            backend: RefCell::new(None),
            index: Arc::new(FingerprintIndex::default()),
            factor_store,
            config,
            raw_config_toml,
            stop_flag,
            drain_flag: Arc::new(AtomicBool::new(false)),
            max_eval_concurrency: default_compute_threads(),
            memory_budget: None,
            pool: None,
            panel_cache: None,
            log: None,
        }
    }

    pub fn with_compute_backend(mut self, backend: impl ComputeBackend + 'a) -> Self {
        self.backend = RefCell::new(Some(Box::new(backend)));
        self
    }
    pub fn with_shared_fingerprint_index(self, index: &Arc<FingerprintIndex>) -> Self {
        self.with_fingerprint_index(index.clone())
    }
    pub fn with_fingerprint_index(mut self, index: Arc<FingerprintIndex>) -> Self {
        self.index = index;
        self
    }
    pub fn with_study_id(self, study_id: i64) -> Self {
        self.with_optional_study_id(Some(study_id))
    }

    pub fn with_optional_study_id(mut self, study_id: Option<i64>) -> Self {
        self.study_id = study_id;
        self
    }

    pub fn with_dedup_panel_cache(mut self, cache: &'a DedupPanelCache) -> Self {
        self.panel_cache = Some(cache);
        self
    }

    pub fn with_memory_budget(mut self, memory: &'a MiningMemory) -> Self {
        self.memory_budget = Some(memory);
        self
    }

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

    pub fn with_max_eval_concurrency(mut self, n: usize) -> Self {
        self.max_eval_concurrency = n.max(1);
        self
    }
}

impl<'a> MineOrchestrator<'a> {
    fn audit_config_toml(&self) -> String {
        let Ok(mut raw) = self.raw_config_toml.parse::<toml::Table>() else {
            return self.raw_config_toml.clone();
        };
        if raw
            .get_mut("llm")
            .and_then(toml::Value::as_table_mut)
            .and_then(|llm| llm.remove("api_key"))
            .is_some()
        {
            return toml::to_string(&raw).expect("serializable TOML table");
        }
        self.raw_config_toml.clone()
    }

    fn accepted(&self, study_id: i64) -> Result<Vec<FactorRecord>, LlmError> {
        Ok(self
            .factor_store
            .list_accepted_expressions_in_study(study_id)?)
    }
    fn crowded_list(&self, study_id: i64) -> Result<Vec<SanitizedCrowdedEntry>, LlmError> {
        Ok(self
            .factor_store
            .list_crowded_accepted_factors_in_study(
                study_id,
                self.config.llm.crowded_library_limit,
            )?
            .into_iter()
            .map(|entry| SanitizedCrowdedEntry {
                expr_preview: entry.expr_toml,
                blocked_count: entry.blocked_count,
            })
            .collect())
    }

    fn avoid_list(&self, study_id: i64) -> Result<Vec<SanitizedAvoidEntry>, LlmError> {
        Ok(self
            .factor_store
            .list_frequent_rejected_factors_in_study(
                study_id,
                self.config.llm.rejected_avoid_limit,
            )?
            .into_iter()
            .map(|entry| SanitizedAvoidEntry {
                expr_preview: entry.expr_toml,
                reason: entry.reason,
                repeat_count: entry.dup_count,
            })
            .collect())
    }

    fn opening_prompt(&self, study_id: i64, accepted: &[FactorRecord]) -> Result<String, LlmError> {
        let llm = &self.config.llm;
        let coverage = LibraryCoverageStats::build_for_universe(
            accepted,
            llm.exclude_market_specific_fields,
            &self.config.eval.universe,
        );
        Ok(build_opening_user_prompt(
            llm.batch_size,
            llm.extra_prompt.as_deref(),
            &coverage,
            &self.crowded_list(study_id)?,
            &self.avoid_list(study_id)?,
        ))
    }

    pub fn build_dry_run_prompt(&self) -> Result<(String, String), LlmError> {
        let study = self
            .factor_store
            .resolve_study(self.study_id.map(|id| id.to_string()).as_deref())?;
        Ok((
            build_system_prompt(
                &self.config.llm,
                &self.config.complexity_gate,
                &self.config.window_probe,
                &self.config.eval.universe,
            ),
            self.opening_prompt(study.id, &self.accepted(study.id)?)?,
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
        let previous = existing.as_ref().map(|run| run.study_id);
        if self
            .study_id
            .zip(previous)
            .is_some_and(|(selected, original)| selected != original)
        {
            return Err(LlmError::Config(
                "resume_run_id belongs to a different study".into(),
            ));
        }
        let target = self.study_id.or(previous).map(|id| id.to_string());
        let study = store.resolve_study(target.as_deref())?;
        if !study.is_phase_active(PhaseKind::FactorMining) {
            return Err(FactorStoreError::StudyBoundaryViolation(format!(
                "factor_mining is not active in study {:?}",
                study.name
            ))
            .into());
        }
        if let Some(seg_end) = &study
            .current_segment()
            .expect("validated current segment")
            .end_date
            && !self
                .config
                .eval
                .end_date
                .as_deref()
                .is_some_and(|end| end <= seg_end.as_str())
        {
            return Err(FactorStoreError::StudyBoundaryViolation(format!(
                "eval.end_date exceeds active segment end_date {seg_end}"
            ))
            .into());
        }
        self.config.validate()?;
        let mut backend = self.backend.borrow_mut();
        let mut data = self.engine.borrow_mut();
        let stash = EphemeralPanelStash::default();
        let config_hash = self.config.config_hash();
        let mut run = match existing {
            Some(run) => run,
            None => store.create_mining_run_in_study(
                study.id,
                CreateMiningRunInput {
                    model: &self.config.llm.model,
                    endpoint: &self.config.llm.endpoint,
                    config_hash: &config_hash,
                    config_toml: &self.audit_config_toml(),
                },
            )?,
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
            let local_pool;
            let local_cache;
            let curation;
            let mut local;
            let compute: &mut dyn ComputeBackend = match &mut *backend {
                Some(b) => b.as_mut(),
                None => {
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
                        data: &mut data,
                        pool,
                        broker: None,
                        panel_cache,
                        stash: &stash,
                        curation: &curation,
                        memory: self.memory_budget,
                    };
                    &mut local
                }
            };
            let mut session = MiningSession {
                study_id: study.id,
                segment_seq: study.current_segment_seq,
                perf: RoundPerf::default(),
                backend: compute,
                stop: &self.stop_flag,
                index: self.index.study(study.id),
                seen_epoch: 0,
                portfolios: Default::default(),
                corrs: Default::default(),
                cleanup: Default::default(),
                invalidated: vec![],
                eval: self.config.eval.to_eval_config()?,
                fp: FingerprintConfig {
                    sample_days: dedup_gate.sample_days,
                    coarse_margin: dedup_gate.coarse_margin,
                    low_coverage_fallback: dedup_gate.low_coverage_fallback,
                },
                context: None,
                fingerprints: Vec::new(),
                accepted: self.accepted(study.id)?,
                round_accepted: HashMap::new(),
                round_fields: FieldSet::new(),
                hashes: HashMap::new(),
            };
            let llm = &self.config.llm;
            let mut rounds: BTreeMap<_, RecordedRound> = BTreeMap::new();
            let mut persisted_opening = None;
            if resume_run_id.is_some() {
                for attempt in store.list_mining_attempts(run.id)? {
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
                            outcome: legacy_feedback(study.id, store, &attempt, &diagnostic)?,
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
                None => self.opening_prompt(study.id, &session.accepted)?,
            };
            let batch_size = llm.batch_size;
            let system = build_system_prompt(
                llm,
                &self.config.complexity_gate,
                &self.config.window_probe,
                &self.config.eval.universe,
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
            let persisted_messages = if resume_run_id.is_some() {
                store.list_mining_messages(run.id)?
            } else {
                Vec::new()
            };
            let mut pending_assistant_by_round: HashMap<usize, (String, Vec<GeneratedCandidate>)> =
                HashMap::new();
            if resume_run_id.is_some() {
                let mut has_user_followup: HashSet<usize> = HashSet::new();
                for msg in &persisted_messages {
                    if msg.round_no > 0 && msg.role == MiningMessageRole::User {
                        has_user_followup.insert(msg.round_no);
                    }
                }
                for msg in &persisted_messages {
                    if msg.round_no > run.rounds_completed
                        && msg.role == MiningMessageRole::Assistant
                        && msg.parse_error.is_none()
                        && !has_user_followup.contains(&msg.round_no)
                        && let Ok(parsed_candidates) = parse_candidates_response(&msg.content)
                    {
                        pending_assistant_by_round
                            .insert(msg.round_no, (msg.content.clone(), parsed_candidates));
                    }
                }
            }
            let mut next_seq = if resume_run_id.is_some() {
                persisted_messages
                    .last()
                    .map_or(1, |message| message.seq + 1)
            } else {
                record_prompt(0, 1, MiningMessageRole::System, &system)?;
                record_prompt(0, 2, MiningMessageRole::User, &opening)?;
                3
            };
            let mut messages = vec![ChatMessage::system(system), ChatMessage::user(opening)];
            for round_no in 1..=run.rounds_completed {
                let Some(round) = rounds.remove(&round_no) else {
                    continue;
                };
                messages.push(ChatMessage::assistant(round.assistant_content()));
                messages.push(ChatMessage::user(build_followup_user_prompt(
                    round_no,
                    batch_size,
                    &round.feedback,
                )));
            }
            let mut consecutive_parse_errors = 0usize;
            loop {
                let reason = match () {
                    _ if self.stop_flag.load(Ordering::Relaxed) => "stop_requested",
                    _ if self.drain_flag.load(Ordering::Relaxed) => "drain_requested",
                    _ if run.rounds_completed >= self.config.budget.max_rounds => "max_rounds",
                    _ if self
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
                let (candidates_with_indices, assistant, offset) =
                    if let Some((saved_content, saved_candidates)) =
                        pending_assistant_by_round.remove(&round.round_no)
                    {
                        let done_indices: HashSet<usize> = recorded
                            .feedback
                            .iter()
                            .map(|item| item.candidate_index)
                            .collect();
                        let remaining: Vec<(usize, GeneratedCandidate)> = saved_candidates
                            .into_iter()
                            .enumerate()
                            .filter(|(idx, _)| !done_indices.contains(idx))
                            .collect();
                        round.generated = remaining.len();
                        (remaining, saved_content, 0usize)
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
                                    "[qworker] round {} parse error ({}/{}): {error}",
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
                                if consecutive_parse_errors >= MAX_CONSECUTIVE_PARSE_ERRORS {
                                    if let Some(callback) = on_round.as_deref_mut() {
                                        callback(&round);
                                    }
                                    return Err(error);
                                }
                                run.rounds_completed = round.round_no;
                                save_run(store, &run, usage)?;
                                if let Some(callback) = on_round.as_deref_mut() {
                                    callback(&round);
                                }
                                continue;
                            }
                        };
                        (round.generated, round.usage) = (candidates.len(), response.usage);
                        run.total_generated += round.generated;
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
                        )
                    };
                let mut snapshot = ConversationSnapshot {
                    opening_prompt: save_opening.then_some(messages[1].content.as_str()),
                    assistant_response: Some(&assistant),
                };
                let mut stopped_mid_round = false;
                let mut staged = Vec::with_capacity(candidates_with_indices.len());
                for (index, candidate) in &candidates_with_indices {
                    if self.stop_flag.load(Ordering::Relaxed) {
                        stopped_mid_round = true;
                        break;
                    }
                    let stage = self.precheck(&candidate.expr_toml);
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
                session.hashes = lookup_history(store, session.study_id, checked, auto_flip)?;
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
                let warmup = staged
                    .iter()
                    .filter_map(|(_, _, stage)| match stage {
                        Ok(Precheck::Ready(pending)) => Some(pending.checked.warmup_days),
                        _ => None,
                    })
                    .max();
                let admission = Instant::now();
                let permit = if let (Some(_), Some(budget)) = (warmup, self.memory_budget) {
                    let Some(permit) = budget.acquire(&self.stop_flag) else {
                        return Ok("stop_requested");
                    };
                    Some(permit)
                } else {
                    None
                };
                let wait_ms = elapsed_ms(admission);
                let mut context_error = warmup.and_then(|days| {
                    timed(&mut round.timing.ctx_ms, || session.prepare(store, days)).err()
                });
                if warmup.is_some() && context_error.is_none() {
                    context_error = timed(&mut round.timing.eval_ms, || {
                        session.evaluate_candidates(&mut staged, offset, &self.config.quality_gate)
                    })
                    .err();
                }
                if self.stop_flag.load(Ordering::Relaxed) {
                    session.round_fields = FieldSet::new();
                    session.finalize()?;
                    drop(permit);
                    return Ok("stop_requested");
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
                if let Some(budget) = self.memory_budget {
                    let mut stats = budget.snapshot();
                    stats.wait_ms = wait_ms;

                    round.timing.memory_control = Some(stats);
                }
                drop(permit);
                if stopped_mid_round
                    || (round.generated > 0
                        && recorded.feedback.is_empty()
                        && self.stop_flag.load(Ordering::Relaxed))
                {
                    return Ok("stop_requested");
                }
                recorded.feedback.sort_by_key(|item| item.candidate_index);
                messages.push(ChatMessage::assistant(assistant));
                let followup =
                    build_followup_user_prompt(round.round_no, batch_size, &recorded.feedback);
                record_prompt(round.round_no, next_seq, MiningMessageRole::User, &followup)?;
                next_seq += 1;
                messages.push(ChatMessage::user(followup));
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
            other => other,
        };
        run.status = match &result {
            Ok("stop_requested" | "drain_requested") => MiningRunStatus::Stopped,
            Ok(_) => MiningRunStatus::Completed,
            Err(_) => MiningRunStatus::Failed,
        };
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

    fn precheck(&self, raw: &str) -> Result<Precheck, LlmError> {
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
        let checked = match check_factor(&spec) {
            Ok(checked) => checked,
            Err(error) => {
                return Ok(Precheck::Rejected(RejectedCandidate::invalid(
                    TypeError, error,
                )));
            }
        };
        if let Err(failures) = check_complexity_gate(&spec, &self.config.complexity_gate) {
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
            checked,
            expr_toml,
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
        let QualityEvaluation {
            report,
            verdict,
            fingerprint,
            universe_avg,
            health,
        } = evaluation.expect("evaluated candidate")?;
        let dedup_gate = &self.config.dedup_gate;
        let dedup_start = Instant::now();
        let index = session.index.clone();
        let mut seen = session.seen_epoch;
        let mut state = loop {
            let state = index.lock().unwrap_or_else(|e| e.into_inner());
            let Some(fp) = &fingerprint else {
                break state;
            };
            if state.epoch == seen {
                break state;
            }
            let delta = state
                .since(seen)
                .filter(|r| !session.round_accepted.values().any(|(_, id)| *id == r.id))
                .cloned()
                .collect::<Vec<_>>();
            if delta.is_empty() {
                break state;
            }
            seen = state.epoch;
            drop(state);
            let spec = DedupCandidateSpec {
                candidate_pos: position.2,
                expr_toml: expr_toml.clone(),
                expr_hash: checked.expr_hash.clone(),
                historical_suspect_ids: vec![],
            };
            conflicts.extend(session.recheck(store, dedup_gate, spec, fp, &delta)?);
        };
        conflicts.retain(|(id, _)| state.active.contains_key(id));
        if dedup_gate.allow_replace || conflicts.is_empty() {
            for pos in earlier {
                if let Some((_, id)) = session.round_accepted.get(&pos)
                    && state.active.contains_key(id)
                {
                    session.perf.dedup.coarse_hits += 1;
                    let corr = *session
                        .corrs
                        .get(&(pos, position.2))
                        .ok_or_else(|| LlmError::Parse("missing intra-round correlation".into()))?;
                    if corr >= dedup_gate.max_abs_rank_corr {
                        conflicts.push((*id, corr));
                        if !dedup_gate.allow_replace {
                            session.perf.dedup.early_exits += 1;
                            break;
                        }
                    }
                }
            }
        }
        let mut conflict = None;
        for (id, corr) in conflicts {
            if conflict.is_none_or(|(_, best)| corr > best) {
                conflict = Some((id, corr));
            }
        }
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
        let fingerprint = fingerprint.filter(|_| conflict.is_none() || replace);
        let description =
            (!candidate.hypothesis.trim().is_empty()).then_some(candidate.hypothesis.as_str());
        let reserve = match &conflict {
            Some((_, corr)) => should_persist_correlated_reserve(*corr, &health),
            None => should_persist_rejected_quality(
                &report,
                universe_avg,
                &health,
                &self.config.quality_gate,
            ),
        };
        let persist = fingerprint.is_some()
            || (reserve
                && !store
                    .lookup_canonical_history_in_study(
                        session.study_id,
                        &[&checked.canonical_hash],
                    )?
                    .values()
                    .flatten()
                    .any(|entry| entry.factor_id.is_some()));
        let prepared_fp_sha = match &fingerprint {
            Some(fp) => Some(timed(&mut timing.dedup_ms, || {
                store.prepare_fingerprint_blob(fp)
            })?),
            None => None,
        };
        let old_expr = if fingerprint.is_none() {
            conflict.map(|(old, _)| {
                state
                    .active
                    .get(&old)
                    .expect("accepted conflict")
                    .expr_toml
                    .clone()
            })
        } else {
            None
        };
        enum AtomicProcessOutcome {
            Duplicate(MiningOutcome, RoundFeedbackItem),
            Committed {
                outcome: MiningOutcome,
                factor_id: Option<i64>,
                accepted: Option<Box<FactorRecord>>,
                feedback: RoundFeedbackItem,
            },
        }
        let candidate_name = candidate
            .name
            .as_deref()
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .map(str::to_owned);
        let tx_outcome = store.write_tx(
            |tx| -> std::result::Result<AtomicProcessOutcome, FactorStoreError> {
                let factor_id = if persist {
                    match FactorStore::create_factor_in_study_in(
                        tx,
                        session.study_id,
                        CreateFactorInput {
                            expr_toml: &expr_toml,
                            name: None,
                            description,
                            parents: &[],
                            source: FactorSource::Llm,
                            source_model: Some(&self.config.llm.model),
                        },
                    ) {
                        Ok(created) => {
                            FactorStore::save_factor_eval_in_study_in(
                                tx,
                                session.study_id,
                                Some(session.segment_seq),
                                &created.id.to_string(),
                                &report,
                            )?;
                            Some(created.id)
                        }
                        Err(FactorStoreError::DuplicateExprHash {
                            existing_id,
                            expr_hash,
                        }) => {
                            let existing = FactorStore::get_factor_in_study_in(
                                tx,
                                Some(session.study_id),
                                &existing_id.to_string(),
                            )?;
                            let rejected = RejectedCandidate::duplicate(
                                (Some(existing.id), existing.status),
                                &expr_hash,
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
                            FactorStore::record_mining_attempt_in(
                                tx,
                                CreateMiningAttemptInput {
                                    run_id: position.0,
                                    round_no: position.1,
                                    candidate_index: position.2,
                                    factor_id: None,
                                    expr_hash: Some(&expr_hash),
                                    canonical_hash: Some(&checked.canonical_hash),
                                    hypothesis: Some(&candidate.hypothesis),
                                    raw_expr_toml: &candidate.expr_toml,
                                    repair_count: 0,
                                    outcome: rejected.outcome,
                                    diagnostic_json: &diagnostic.to_string(),
                                },
                            )?;
                            return Ok(AtomicProcessOutcome::Duplicate(rejected.outcome, feedback));
                        }
                        Err(error) => return Err(error),
                    }
                } else {
                    None
                };
                let (outcome, detail, feedback_outcome, accepted) =
                    if let (Some(fp), Some(fp_sha)) = (&fingerprint, prepared_fp_sha.as_deref()) {
                        let id = factor_id.expect("accepted factor persisted");
                        FactorStore::write_prepared_fingerprints_in(tx, &[(id, fp, fp_sha)])?;
                        let accepted = finalize_factor_status_in(
                            tx,
                            session.study_id,
                            id,
                            FactorStatus::Accepted,
                            None,
                            candidate.name.as_deref(),
                        )?;
                        if let Some((old, _)) = &conflict {
                            set_status_in(
                                tx,
                                session.study_id,
                                *old,
                                FactorStatus::Rejected,
                                Some(&format!("replaced by #{id}")),
                            )?;
                        }
                        let detail = json!({"replaced": conflict.map(|(old, _)| old)});
                        (
                            Accepted,
                            detail,
                            SanitizedOutcome::Accepted,
                            Some(Box::new(accepted)),
                        )
                    } else if let Some((old, corr)) = conflict {
                        if let Some(id) = factor_id {
                            finalize_factor_status_in(
                                tx,
                                session.study_id,
                                id,
                                FactorStatus::Rejected,
                                Some(&format!("dup of #{old} (corr={corr:.3})")),
                                candidate.name.as_deref(),
                            )?;
                        }
                        let feedback = SanitizedOutcome::from_correlated_conflict(
                            old_expr.clone().expect("accepted conflict expr"),
                            corr,
                        );
                        (
                            TooCorrelated,
                            json!({"conflict_id": old, "corr": corr}),
                            feedback,
                            None,
                        )
                    } else {
                        if let Some(id) = factor_id {
                            finalize_factor_status_in(
                                tx,
                                session.study_id,
                                id,
                                FactorStatus::Rejected,
                                None,
                                candidate.name.as_deref(),
                            )?;
                        }
                        let detail = json!({
                            "failures": verdict.failures,
                            "coverage_ratio": verdict.coverage_ratio
                        });
                        (
                            QualityFailed,
                            detail,
                            SanitizedOutcome::from_quality_verdict(&verdict),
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
                FactorStore::record_mining_attempt_in(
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
                Ok(AtomicProcessOutcome::Committed {
                    outcome,
                    factor_id,
                    accepted,
                    feedback,
                })
            },
        )?;
        match tx_outcome {
            AtomicProcessOutcome::Duplicate(outcome, feedback) => {
                drop(state);
                Ok((outcome, feedback))
            }
            AtomicProcessOutcome::Committed {
                outcome,
                factor_id,
                accepted,
                feedback,
            } => {
                if let (Some(accepted), Some(fp)) = (accepted, fingerprint) {
                    let accepted = *accepted;
                    let id = accepted.id;
                    if let Some((old, _)) = &conflict {
                        session.invalidated.push(*old);
                        for (other, status) in session.hashes.values_mut() {
                            if *other == Some(*old) {
                                *status = FactorStatus::Rejected;
                            }
                        }
                        session.accepted.retain(|r| r.id != *old);
                    }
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
                    state.commit(
                        accepted.clone(),
                        conflict.map(|v| v.0),
                        session.context(),
                        Arc::new(PreparedFingerprint::new(fp)),
                    );
                    session.accepted.push(accepted);
                }
                let status = if outcome == Accepted {
                    FactorStatus::Accepted
                } else {
                    FactorStatus::Rejected
                };
                session.hashes.insert(key.to_owned(), (factor_id, status));
                drop(state);
                Ok((outcome, feedback))
            }
        }
    }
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
            raw_rank_ic_mean: None,
            probe_screened_out: false,
            probe_audit: None,
            evaluation: None,
            conflicts: Vec::new(),
            earlier: vec![],
        }
    }

    fn fingerprint(&self) -> Option<&FactorFingerprint> {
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
                let Precheck::Ready(variant) = self.precheck(&toml)? else {
                    continue;
                };
                if seen.insert(dedup_key(&variant.checked, quality.auto_flip_sign).to_owned()) {
                    group.variants.push((w, variant));
                }
            }
        }
        let promoted = self.evaluate_probe_batch(session, &mut groups)?;
        for group in groups {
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
            session.study_id,
            variants,
            quality.auto_flip_sign,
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
                Err(error) if days > loaded && !self.stop_flag.load(Ordering::Relaxed) => {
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
    fn context(&self) -> &ContextMeta {
        self.context.as_ref().expect("loaded context")
    }
    fn fingerprint_request(
        &self,
        warmup_days: usize,
        items: Vec<(i64, String)>,
    ) -> ComputeFingerprintsBatch {
        ComputeFingerprintsBatch {
            eval: self.eval.clone(),
            fp: self.fp.clone(),
            warmup_days,
            items,
        }
    }
    fn prepare(&mut self, store: &FactorStore, warmup: usize) -> Result<(), LlmError> {
        if self
            .context
            .as_ref()
            .is_some_and(|m| m.warmup_days >= warmup)
        {
            return Ok(());
        }
        let mut days = warmup;
        for r in &self.accepted {
            days = days.max(check_factor(&FactorSpec::parse_toml(&r.expr_toml)?)?.warmup_days);
        }
        let out = self
            .backend
            .compute_fingerprints(self.fingerprint_request(days, vec![]), self.stop)?;
        self.perf.engine.merge(out.perf);
        self.context = Some(out.meta);
        self.fingerprints.clear();
        self.sync_history(store)?;
        Ok(())
    }
    fn history_fingerprints(
        &mut self,
        store: &FactorStore,
        records: &[FactorRecord],
    ) -> Result<Vec<(i64, Arc<PreparedFingerprint>)>, LlmError> {
        let start = Instant::now();
        let meta = self.context().clone();
        let mut cached = BTreeMap::new();
        {
            let mut state = self.index.lock().unwrap_or_else(|e| e.into_inner());
            let map = state.fingerprints(&meta);
            for r in records {
                if let Some(fp) = map.get(&r.id) {
                    cached.insert(r.id, fp.clone());
                }
            }
        }
        self.perf.dedup.fingerprints_shared += cached.len();
        let ids = records
            .iter()
            .map(|r| r.id)
            .filter(|id| !cached.contains_key(id))
            .collect::<Vec<_>>();
        if !ids.is_empty() {
            store.visit_accepted_fingerprints_in_study(
                self.study_id,
                &meta.fp_config_hash,
                meta.expected_dims,
                &ids,
                |id, fp| {
                    cached.insert(id, Arc::new(PreparedFingerprint::new(fp)));
                    self.perf.dedup.fingerprints_read += 1;
                },
            )?;
        }
        self.perf.dedup.fingerprint_read_ms += elapsed_ms(start);
        let missing = records
            .iter()
            .filter(|r| !cached.contains_key(&r.id))
            .map(|r| (r.id, r.expr_toml.clone()))
            .collect::<Vec<_>>();
        if !missing.is_empty() {
            let expected = missing.iter().map(|(id, _)| *id).collect::<HashSet<_>>();
            let mut seen = HashSet::new();
            let invalid = || LlmError::Parse("invalid fingerprint response".into());
            let req = self.fingerprint_request(meta.warmup_days, missing);
            self.backend
                .compute_fingerprints_stream(req, self.stop, &mut |out| {
                    if meta != out.meta {
                        return Err(LlmError::Config("fingerprint context changed".into()));
                    }
                    self.perf.engine.merge(out.perf);
                    let mut chunk = Vec::with_capacity(out.fingerprints.len());
                    for (id, wire) in out.fingerprints {
                        let fp = wire.unpack(&out.blobs)?;
                        if !expected.contains(&id)
                            || !seen.insert(id)
                            || fp.fp_config_hash != meta.fp_config_hash
                            || (fp.security_count, fp.sample_days) != meta.expected_dims
                        {
                            return Err(invalid());
                        }
                        chunk.push((id, fp));
                    }
                    let refs = chunk.iter().map(|(id, fp)| (*id, fp)).collect::<Vec<_>>();
                    store.upsert_fingerprints(&refs)?;
                    self.perf.dedup.fingerprints_computed += chunk.len();
                    let mut state = self.index.lock().unwrap_or_else(|e| e.into_inner());
                    for (id, fp) in chunk {
                        let fp = Arc::new(PreparedFingerprint::new(fp));
                        if state.active.contains_key(&id) {
                            state.fingerprints(&meta).insert(id, fp.clone());
                        }
                        cached.insert(id, fp);
                    }
                    Ok(())
                })?;
            if seen.len() != expected.len() {
                return Err(invalid());
            }
        }
        let mut state = self.index.lock().unwrap_or_else(|e| e.into_inner());
        for (&id, fp) in &mut cached {
            if state.active.contains_key(&id) {
                *fp = state
                    .fingerprints(&meta)
                    .entry(id)
                    .or_insert_with(|| fp.clone())
                    .clone();
            }
        }
        if cached.len() != records.len() {
            return Err(LlmError::Parse("missing worker fingerprints".into()));
        }
        Ok(cached.into_iter().collect())
    }
    fn sync_history(&mut self, store: &FactorStore) -> Result<(), LlmError> {
        let records = {
            let mut state = self.index.lock().unwrap_or_else(|e| e.into_inner());
            let records = store.list_accepted_expressions_in_study(self.study_id)?;
            self.invalidated.extend(state.sync(&records));
            self.seen_epoch = state.epoch;
            records
        };
        let mut days = self.context().warmup_days;
        let known: HashSet<_> = self.accepted.iter().map(|r| r.id).collect();
        for r in records.iter().filter(|r| !known.contains(&r.id)) {
            days = days.max(check_factor(&FactorSpec::parse_toml(&r.expr_toml)?)?.warmup_days);
        }
        if days > self.context().warmup_days {
            let out = self
                .backend
                .compute_fingerprints(self.fingerprint_request(days, vec![]), self.stop)?;
            self.perf.engine.merge(out.perf);
            self.context = Some(out.meta);
        }
        if self
            .fingerprints
            .iter()
            .map(|(id, _)| *id)
            .ne(records.iter().map(|r| r.id))
        {
            self.fingerprints = self.history_fingerprints(store, &records)?;
        }
        self.accepted = records;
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
        let out = self.backend.eval_candidates(
            EvalCandidatesBatch {
                eval: self.eval.clone(),
                fp: self.fp.clone(),
                quality_gate: quality.clone(),
                warmup_days,
                probe,
                extra_fields,
                items,
            },
            self.stop,
        )?;
        if out.items.len() != jobs.len()
            || out.batch.timings.len() != jobs.len()
            || out.meta.warmup_days != warmup_days
            || (!probe && self.context() != &out.meta)
        {
            return Err(LlmError::Parse("invalid evaluation batch".into()));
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
            if p.expr_toml != result.expr_toml {
                p.expr_toml = result.expr_toml;
                p.spec = FactorSpec::parse_toml(&p.expr_toml)?;
                p.checked = check_factor(&p.spec)?;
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
                        .map(|wire| wire.unpack(&out.blobs))
                        .transpose()?;
                    if q.verdict.passed != fingerprint.is_some()
                        || q.report.expr_hash != p.checked.expr_hash
                    {
                        return Err(LlmError::Parse("inconsistent candidate response".into()));
                    }
                    if fingerprint.is_some() {
                        self.cleanup
                            .entry((out.meta.panel_scope.clone(), warmup_days))
                            .or_default()
                            .push(p.checked.expr_hash.clone());
                    }
                    Some(Ok(QualityEvaluation {
                        report: q.report,
                        health: q.health,
                        verdict: q.verdict,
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
        quality: &QualityGateConfig,
    ) -> Result<(), LlmError> {
        let mut jobs = staged
            .iter_mut()
            .filter_map(|(i, _, s)| match s {
                Ok(Precheck::Ready(p)) => Some((*i + offset, p.as_mut())),
                _ => None,
            })
            .collect::<Vec<_>>();
        self.round_fields = batch_fields(&self.eval, jobs.iter().map(|(_, p)| &p.spec))?;
        self.evaluate(&mut jobs, quality, self.context().warmup_days, false)?;
        Ok(())
    }
    fn promote_warmup(
        &mut self,
        store: &FactorStore,
        meta: ContextMeta,
        pending: &mut [(usize, &mut PendingCandidate)],
    ) -> Result<(), LlmError> {
        self.context = Some(meta);
        self.fingerprints.clear();
        self.sync_history(store)?;
        let meta = self.context().clone();
        let mut mismatched = vec![];
        for (i, (_, p)) in pending.iter().enumerate() {
            if let Some(fp) = p.fingerprint()
                && ((fp.security_count, fp.sample_days) != meta.expected_dims
                    || fp.fp_config_hash != meta.fp_config_hash)
            {
                mismatched.push((i as i64, p.expr_toml.clone()));
            }
        }
        if !mismatched.is_empty() {
            let expected = mismatched.len();
            let mut seen = 0usize;
            let req = self.fingerprint_request(meta.warmup_days, mismatched);
            self.backend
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
                            q.fingerprint = Some(wire.unpack(&out.blobs)?);
                        }
                        seen += 1;
                    }
                    Ok(())
                })?;
            if seen != expected {
                return Err(LlmError::Parse("incomplete fingerprint refresh".into()));
            }
        }
        Ok(())
    }
    fn exact(
        &mut self,
        gate: &DedupGateConfig,
        candidates: Vec<DedupCandidateSpec>,
        records: &[FactorRecord],
        intra_round_pairs: Vec<(usize, usize)>,
    ) -> Result<ExactDedupOutput, LlmError> {
        let needed = candidates
            .iter()
            .flat_map(|c| c.historical_suspect_ids.iter().copied())
            .collect::<HashSet<_>>();
        let historical_factors = records
            .iter()
            .filter(|r| needed.contains(&r.id))
            .map(|r| (r.id, r.expr_toml.clone()))
            .collect();
        let meta = self.context();
        let mut out = self.backend.exact_dedup(
            ExactDedupBatch {
                eval: self.eval.clone(),
                fp: self.fp.clone(),
                dedup_gate: gate.clone(),
                panel_scope: meta.panel_scope.clone(),
                warmup_days: meta.warmup_days,
                candidates,
                historical_factors,
                intra_round_pairs,
            },
            self.stop,
        )?;
        self.perf.engine.merge(std::mem::take(&mut out.perf));
        self.perf.dedup.merge(std::mem::take(&mut out.dedup));
        self.portfolios.append(&mut out.replacement_portfolios);
        Ok(out)
    }
    fn prepare_dedup_gate(
        &mut self,
        store: &FactorStore,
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
        self.sync_history(store)?;
        self.perf.dedup.quality_passed += passing.len();
        self.perf.dedup.historical_fingerprints = self.fingerprints.len();
        let start = Instant::now();
        let (matches, stats) = screen_prepared_batch(
            passing.iter().map(|(_, p)| p.fingerprint().unwrap()),
            &self.fingerprints,
            gate.max_abs_rank_corr,
            &self.fp,
        );
        self.perf.dedup.history_pairs += stats.pairs;
        self.perf.dedup.history_pruned += stats.pruned;
        self.perf.dedup.cosine_days_skipped += stats.skipped_days;
        let mut candidates = Vec::new();
        let mut pairs = Vec::new();
        let mut earlier: Vec<(usize, PreparedFingerprint)> = Vec::new();
        for ((pos, p), hits) in passing.iter_mut().zip(matches) {
            let hits = hits?;
            self.perf.dedup.coarse_hits += hits.len();
            let fp = p.fingerprint().unwrap();
            let intra = screen_prepared(
                fp,
                earlier.iter().map(|(i, fp)| (*i as i64, fp)),
                gate.max_abs_rank_corr,
                &self.fp,
            )?;
            earlier.push((*pos, PreparedFingerprint::new(fp.clone())));
            p.earlier = intra.into_iter().map(|hit| hit.id as usize).collect();
            pairs.extend(p.earlier.iter().map(|&i| (i, *pos)));
            candidates.push(DedupCandidateSpec {
                candidate_pos: *pos,
                expr_hash: p.checked.expr_hash.clone(),
                expr_toml: p.expr_toml.clone(),
                historical_suspect_ids: hits.into_iter().map(|h| h.id).collect(),
            });
        }
        self.perf.coarse += start.elapsed();
        let records = std::mem::take(&mut self.accepted);
        let mut out = self.exact(gate, candidates, &records, pairs)?;
        self.accepted = records;
        self.cleanup
            .entry((
                self.context().panel_scope.clone(),
                self.context().warmup_days,
            ))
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
    fn recheck(
        &mut self,
        store: &FactorStore,
        gate: &DedupGateConfig,
        mut candidate: DedupCandidateSpec,
        fp: &FactorFingerprint,
        delta: &[FactorRecord],
    ) -> Result<Vec<(i64, f64)>, LlmError> {
        let added = self.history_fingerprints(store, delta)?;
        let hits = screen_prepared(
            fp,
            added.iter().map(|(id, fp)| (*id, fp.as_ref())),
            gate.max_abs_rank_corr,
            &self.fp,
        )?;
        if hits.is_empty() {
            return Ok(vec![]);
        }
        self.perf.dedup.coarse_hits += hits.len();
        candidate.historical_suspect_ids = hits.into_iter().map(|h| h.id).collect();
        let pos = candidate.candidate_pos;
        self.exact(gate, vec![candidate], delta, vec![])?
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

fn save_run(store: &FactorStore, run: &MiningRunRecord, usage: TokenUsage) -> Result<(), LlmError> {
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

fn set_status_in(
    tx: &rusqlite::Transaction<'_>,
    study_id: i64,
    id: i64,
    new_status: FactorStatus,
    status_note: Option<&str>,
) -> std::result::Result<FactorRecord, FactorStoreError> {
    FactorStore::update_factor_status_in_study_in(
        tx,
        study_id,
        UpdateStatusInput {
            target: &id.to_string(),
            new_status,
            status_note,
            name: None,
            description: None,
        },
    )
}

fn finalize_factor_status_in(
    tx: &rusqlite::Transaction<'_>,
    study_id: i64,
    id: i64,
    new_status: FactorStatus,
    status_note: Option<&str>,
    proposed_name: Option<&str>,
) -> std::result::Result<FactorRecord, FactorStoreError> {
    let target = id.to_string();
    if let Some(name) = proposed_name.filter(|name| validate_factor_name(name).is_ok()) {
        let names =
            std::iter::once(name.to_owned()).chain((2_usize..).map(|n| format!("{name}_{n}")));
        for name in names {
            match FactorStore::update_factor_status_in_study_in(
                tx,
                study_id,
                UpdateStatusInput {
                    target: &target,
                    new_status,
                    status_note,
                    name: Some(&name),
                    description: None,
                },
            ) {
                Err(FactorStoreError::DuplicateName { .. }) => continue,
                result => return result,
            }
        }
    }
    set_status_in(tx, study_id, id, new_status, status_note)
}

#[cfg(test)]
mod probe_tests {
    use super::*;
    #[test]
    fn screened_windows_still_support_neighbors_but_cannot_win() {
        let source = "[steps]\noutput='ts_mean(close, 20)'";
        let spec = FactorSpec::parse_toml(source).unwrap();
        let checked = check_factor(&spec).unwrap();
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
    fn proc_status_memory_requires_rss_and_accepts_optional_peak() {
        let status = "Name:\tqsuite\nVmHWM:\t  8192 kB\nVmRSS:\t  3073 kB\nThreads:\t4\n";
        assert_eq!(
            parse_proc_status_memory(status),
            Some(MemoryPerf {
                field_cache_mb: None,
                rss_mb: 3,
                hwm_mb: Some(8),
                dedup_panel_cache_mb: None,
                dedup_panel_cache_entries: None,
            })
        );
        let rss = parse_proc_status_memory("VmRSS: 1024 kB").unwrap();
        assert_eq!(json!(rss), json!({"rss_mb": 1}));
        assert_eq!(parse_proc_status_memory("VmHWM: 4096 kB"), None);
        assert_eq!(parse_proc_status_memory("VmRSS: invalid kB"), None);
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
fn history_fingerprints_persist_and_index_each_stream_chunk() {
    use qsuite_worker_proto::{
        ComputeFingerprintsOutput, ComputeRequest, ComputeResponse, WireFingerprint,
    };
    struct Chunks<'a> {
        store: &'a FactorStore,
        index: Arc<Mutex<StudyIndex>>,
        meta: ContextMeta,
    }
    impl ComputeBackend for Chunks<'_> {
        fn execute(
            &mut self,
            _: ComputeRequest,
            _: &AtomicBool,
        ) -> Result<ComputeResponse, LlmError> {
            panic!()
        }
        fn compute_fingerprints_stream(
            &mut self,
            req: ComputeFingerprintsBatch,
            _: &AtomicBool,
            on_chunk: &mut dyn FnMut(ComputeFingerprintsOutput) -> Result<(), LlmError>,
        ) -> Result<(), LlmError> {
            assert_eq!(req.items.len(), 2);
            let date = "2024-01-03".parse().unwrap();
            for (id, _) in req.items {
                let data = vec![1, id as i8, -3, -1];
                let fp = FactorFingerprint {
                    fp_config_hash: self.meta.fp_config_hash.clone(),
                    data_latest_date: date,
                    start_date: date,
                    end_date: date,
                    universe: "all-stock".into(),
                    neutralize: qsuite_eval::NeutralizeMode::None,
                    sample_days: 1,
                    security_count: 4,
                    coverage_ratio: 1.,
                    data: data.clone(),
                };
                let mut blobs = vec![];
                let wire = WireFingerprint::attach(fp, &mut blobs)?;
                on_chunk(ComputeFingerprintsOutput {
                    meta: self.meta.clone(),
                    fingerprints: vec![(id, wire)],
                    perf: Default::default(),
                    blobs,
                })?;
                let cache = self.store.research_session(false)?.seed_cache_snapshot(
                    &[id],
                    "",
                    &self.meta.fp_config_hash,
                )?;
                assert!(cache[&id].1);
                let mut index = self.index.lock().unwrap();
                let indexed = &index.fingerprints(&self.meta)[&id];
                assert_eq!(indexed.raw().data, data);
                assert_eq!(indexed.raw().coverage_ratio.to_bits(), 1f64.to_bits());
            }
            Ok(())
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let store = FactorStore::open_cli_default(dir.path().join("history.db"));
    let study = store
        .create_study(CreateStudyInput {
            name: "test",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            segments: &[StudySegmentInput {
                name: "train".into(),
                start_date: "2024-01-01".into(),
                end_date: None,
            }],
            phases: &[StudyPhaseBinding {
                phase_kind: PhaseKind::FactorMining,
                segment_seq: 1,
            }],
            set_default: true,
        })
        .unwrap();
    for expr in ["close", "open"] {
        store
            .create_factor_in_study(
                study.id,
                CreateFactorInput {
                    expr_toml: &format!("[steps]\noutput='{expr}'"),
                    name: None,
                    description: None,
                    parents: &[],
                    source: FactorSource::Manual,
                    source_model: None,
                },
            )
            .unwrap();
    }
    let records = store
        .list_factors(&ListFactorsQuery {
            study_id: Some(study.id),
            limit: 10,
            ..Default::default()
        })
        .unwrap()
        .into_iter()
        .map(|mut row| {
            row.factor.status = FactorStatus::Accepted;
            row.factor
        })
        .collect::<Vec<_>>();
    let index = FingerprintIndex::default().study(study.id);
    index.lock().unwrap().sync(&records);
    let meta = ContextMeta {
        warmup_days: 0,
        panel_scope: "scope".into(),
        fp_config_hash: "fp".into(),
        expected_dims: (4, 1),
    };
    let mut backend = Chunks {
        store: &store,
        index: index.clone(),
        meta: meta.clone(),
    };
    let mut session = MiningSession {
        study_id: study.id,
        segment_seq: 1,
        perf: Default::default(),
        backend: &mut backend,
        stop: &AtomicBool::new(false),
        index,
        seen_epoch: 0,
        portfolios: Default::default(),
        corrs: Default::default(),
        invalidated: vec![],
        cleanup: Default::default(),
        eval: EvalConfig::new("2024-01-03".parse().unwrap()),
        fp: Default::default(),
        context: Some(meta),
        fingerprints: vec![],
        round_accepted: Default::default(),
        round_fields: FieldSet::new(),
        accepted: vec![],
        hashes: Default::default(),
    };
    let first = session.history_fingerprints(&store, &records).unwrap();
    let second = session.history_fingerprints(&store, &records).unwrap();
    assert_eq!(session.perf.dedup.fingerprints_computed, 2);
    assert_eq!(session.perf.dedup.fingerprints_shared, 2);
    for ((id, a), (other, b)) in first.iter().zip(&second) {
        assert_eq!(id, other);
        assert!(Arc::ptr_eq(a, b));
    }
}
