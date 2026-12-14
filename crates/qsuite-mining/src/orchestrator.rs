use crate::*;
use qsuite_data_engine::{DataEngine, DataView};
use qsuite_eval::{
    BatchPoolStats, ComputePool, DedupPanelCache, DedupRankPanel, EvalBatch, EvalConfig,
    EvalConfigExt, EvalContext, FactorEvalReport, FactorEvalRunTiming, FactorFingerprint,
    FingerprintConfig, PrepareStats, PreparedFingerprint, RecomputedPanelSource,
    default_compute_threads, screen_prepared, screen_prepared_batch,
};
use qsuite_factor::{CheckedFactor, FactorSpec, FieldSet, check_factor};
use qsuite_factor_store::*;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Instant;

fn write_guard(lock: Option<&Mutex<()>>) -> Option<MutexGuard<'_, ()>> {
    lock.map(|m| m.lock().unwrap_or_else(|e| e.into_inner()))
}

const MAX_CONSECUTIVE_PARSE_ERRORS: usize = 3;
const ROUND_MEMO_BYTES: usize = 192 * 1024 * 1024;

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DataEnginePerf {
    #[serde(default)]
    pub field_cache_mb: u64,
    #[serde(default)]
    pub field_cache_blocks: usize,
    pub prepare_calls: usize,
    pub grid_rebuilds: usize,
    pub sim_rebuilds: usize,
    pub fields_loaded: Vec<String>,
    pub fields_reused: usize,
    pub fields_dropped: usize,
    pub eval_prepare_ms: u64,
    pub dedup_prepare_ms: u64,
    pub sync_prepare_ms: u64,
    #[serde(default)]
    pub panel_load_ms: u64,
    #[serde(default)]
    pub sim_build_ms: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct OpPerf {
    pub op: String,
    pub calls: usize,
    pub cpu_ms: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SlowCandidatePerf {
    pub candidate_index: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub probe_window: Option<i64>,
    pub total_ms: u64,
    pub expr_ms: u64,
    pub sim_ms: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct EvalBreakdownPerf {
    pub workers: usize,
    #[serde(default)]
    pub worker_busy_sum_ms: u64,
    #[serde(default)]
    pub queue_wait_sum_ms: u64,
    #[serde(default)]
    pub queue_wait_max_ms: u64,
    #[serde(default)]
    pub probe_busy_sum_ms: u64,
    #[serde(default)]
    pub tail_idle_ms: u64,
    #[serde(default)]
    pub probe_wall_ms: u64,
    pub evaluated_candidates: usize,
    #[serde(default)]
    pub probe_variants: usize,
    #[serde(default)]
    pub probe_screened_out: usize,
    #[serde(default)]
    pub probe_full_simulations: usize,
    #[serde(default)]
    pub probe_screen_cpu_ms: u64,
    pub sign_flips: usize,
    pub expr_eval_cpu_ms: u64,
    #[serde(default)]
    pub shared_expr_hits: usize,
    #[serde(default)]
    pub shared_expr_builds: usize,
    #[serde(default)]
    pub batch_cache_peak_reserved_bytes: usize,
    #[serde(default)]
    pub forward_shared_batches: usize,
    #[serde(default)]
    pub forward_prepare_ms: u64,
    #[serde(default)]
    pub forward_rows_built: usize,
    #[serde(default)]
    pub forward_rows_reused: usize,
    pub sample_build_cpu_ms: u64,
    pub simulate_cpu_ms: u64,
    #[serde(default)]
    pub weights_and_neutralize_cpu_ms: u64,
    #[serde(default)]
    pub ic_cpu_ms: u64,
    #[serde(default)]
    pub portfolio_exec_cpu_ms: u64,
    #[serde(default)]
    pub quantiles_cpu_ms: u64,
    pub metrics_cpu_ms: u64,
    pub panel_extract_cpu_ms: u64,
    pub top_ops: Vec<OpPerf>,
    pub slowest_candidates: Vec<SlowCandidatePerf>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DedupBreakdownPerf {
    pub quality_passed: usize,
    pub coarse_hits: usize,
    #[serde(default)]
    pub history_pairs: usize,
    #[serde(default)]
    pub history_pruned: usize,
    #[serde(default)]
    pub cosine_days_skipped: usize,
    #[serde(default)]
    pub coarse_ms: u64,
    #[serde(default)]
    pub fingerprint_read_ms: u64,
    #[serde(default)]
    pub fingerprints_read: usize,
    #[serde(default)]
    pub fingerprints_shared: usize,
    #[serde(default)]
    pub fingerprints_computed: usize,
    #[serde(default)]
    pub historical_fingerprints: usize,
    #[serde(default)]
    pub panel_cache_hits: usize,
    #[serde(default)]
    pub panels_reused: usize,
    #[serde(default)]
    pub history_prefetched: usize,
    #[serde(default)]
    pub history_fields_skipped: usize,
    #[serde(default)]
    pub rank_panel_raw_bytes: u64,
    #[serde(default)]
    pub rank_panel_stored_bytes: u64,
    #[serde(default)]
    pub dedup_panel_cache_entries: usize,
    #[serde(default)]
    pub dedup_panel_cache_mb: u64,
    pub panels_recomputed: usize,
    #[serde(default)]
    pub history_chunk_peak: usize,
    #[serde(default)]
    pub history_memo_peak_bytes: usize,
    pub early_exits: usize,
    pub prepare_ms: u64,
    pub extract_ms: u64,
    #[serde(default)]
    pub extract_busy_sum_ms: u64,
    #[serde(default)]
    pub extract_queue_wait_sum_ms: u64,
    pub corr_ms: u64,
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

enum PreparePhase {
    Eval,
    Dedup,
    Sync,
}

impl DataEnginePerf {
    fn record(&mut self, phase: PreparePhase, stats: &PrepareStats) {
        self.prepare_calls += 1;
        self.grid_rebuilds += usize::from(stats.grid_rebuilt);
        self.sim_rebuilds += usize::from(stats.sim_rebuilt);
        self.fields_loaded.extend_from_slice(&stats.fields_loaded);
        self.fields_reused += stats.fields_reused;
        self.fields_dropped += stats.fields_dropped;
        self.panel_load_ms += stats.panel_load_ms;
        self.sim_build_ms += stats.sim_build_ms;
        let ms = match phase {
            PreparePhase::Eval => &mut self.eval_prepare_ms,
            PreparePhase::Dedup => &mut self.dedup_prepare_ms,
            PreparePhase::Sync => &mut self.sync_prepare_ms,
        };
        *ms += stats.elapsed_ms;
    }
}

#[derive(Default)]
struct CandidateTiming {
    candidate_index: usize,
    probe_window: Option<i64>,
    initial: FactorEvalRunTiming,
    flipped: Option<FactorEvalRunTiming>,
    probe_screen_us: u64,
    probe_screened_out: bool,
    probe_simulated: bool,
    panel_extract: std::time::Duration,
    total_ms: u64,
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

impl EvalBreakdownPerf {
    #[cfg(test)]
    fn aggregate(candidates: Vec<CandidateTiming>, stats: BatchPoolStats) -> Self {
        let evaluated = candidates
            .iter()
            .filter(|c| c.probe_window.is_none())
            .count();
        let probes = candidates.len() - evaluated;
        Self::aggregate_with_probes(candidates, stats, evaluated, probes)
    }

    fn aggregate_with_probes(
        candidates: Vec<CandidateTiming>,
        stats: BatchPoolStats,
        evaluated_candidates: usize,
        probe_variants: usize,
    ) -> Self {
        let mut result = Self {
            workers: stats.active_workers,
            worker_busy_sum_ms: stats.worker_busy_sum_ms,
            queue_wait_sum_ms: stats.queue_wait_sum_ms,
            queue_wait_max_ms: stats.queue_wait_max_ms,
            tail_idle_ms: stats.tail_idle_ms,
            evaluated_candidates,
            probe_variants,
            ..Self::default()
        };
        let mut ops = HashMap::<String, (usize, u64)>::new();
        let (mut expr, mut sample, mut sim, mut metrics) = (0, 0, 0, 0);
        let (mut weights, mut ic, mut portfolio, mut quantiles) = (0, 0, 0, 0);
        let mut screen_us = 0;
        let mut panel = std::time::Duration::ZERO;
        for candidate in candidates {
            result.sign_flips += usize::from(candidate.flipped.is_some());
            result.probe_screened_out += usize::from(candidate.probe_screened_out);
            result.probe_full_simulations += usize::from(candidate.probe_simulated);
            screen_us += candidate.probe_screen_us;
            panel += candidate.panel_extract;
            let mut slow = SlowCandidatePerf {
                candidate_index: candidate.candidate_index,
                probe_window: candidate.probe_window,
                total_ms: candidate.total_ms,
                ..Default::default()
            };
            let (mut expr_us, mut sim_us) = (0, 0);
            for run in std::iter::once(candidate.initial).chain(candidate.flipped) {
                expr_us += run.expr_eval.total_us;
                result.shared_expr_hits += run.expr_eval.shared_hits;
                result.shared_expr_builds += run.expr_eval.shared_builds;
                sim_us += run.simulate.total_us;
                result.forward_rows_built += run.simulate.forward_rows_built;
                result.forward_rows_reused += run.simulate.forward_rows_reused;
                weights += run.simulate.weights_and_neutralize_us;
                ic += run.simulate.ic_us;
                portfolio += run.simulate.portfolio_exec_us;
                quantiles += run.simulate.quantiles_us;
                sample += run.build_observations_us;
                metrics += run.compute_metrics_us;
                for op in run.expr_eval.op_timings {
                    let entry = ops.entry(op.op).or_default();
                    entry.0 += op.calls;
                    entry.1 += op.duration_us;
                }
            }
            expr += expr_us;
            sim += sim_us;
            slow.expr_ms = expr_us / 1000;
            slow.sim_ms = sim_us / 1000;
            result.slowest_candidates.push(slow);
        }
        result.expr_eval_cpu_ms = expr / 1000;
        result.probe_screen_cpu_ms = screen_us / 1000;
        result.sample_build_cpu_ms = sample / 1000;
        result.simulate_cpu_ms = sim / 1000;
        result.weights_and_neutralize_cpu_ms = weights / 1000;
        result.ic_cpu_ms = ic / 1000;
        result.portfolio_exec_cpu_ms = portfolio / 1000;
        result.quantiles_cpu_ms = quantiles / 1000;
        result.metrics_cpu_ms = metrics / 1000;
        result.panel_extract_cpu_ms = duration_ms(panel);
        result.top_ops = ops
            .into_iter()
            .map(|(op, (calls, us))| OpPerf {
                op,
                calls,
                cpu_ms: us / 1000,
            })
            .collect();
        result
            .top_ops
            .sort_unstable_by(|a, b| b.cpu_ms.cmp(&a.cpu_ms).then_with(|| a.op.cmp(&b.op)));
        result.top_ops.truncate(5);
        result.slowest_candidates.sort_unstable_by_key(|c| {
            (
                std::cmp::Reverse(c.total_ms),
                c.candidate_index,
                c.probe_window,
            )
        });
        result.slowest_candidates.truncate(3);
        result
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

fn prepare_batch<'b>(
    engine: &mut DataEngine,
    warmup: usize,
    config: &EvalConfig,
    specs: impl IntoIterator<Item = &'b FactorSpec>,
    perf: &mut DataEnginePerf,
    phase: PreparePhase,
) -> Result<Arc<DataView>, LlmError> {
    let fields = batch_fields(config, specs)?;
    prepare_fields(engine, warmup, config, fields, perf, phase)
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

fn prepare_fields(
    engine: &mut DataEngine,
    warmup: usize,
    config: &EvalConfig,
    fields: FieldSet,
    perf: &mut DataEnginePerf,
    phase: PreparePhase,
) -> Result<Arc<DataView>, LlmError> {
    let ctx = engine.prepare_shared(&config.data_request(warmup, fields)?)?;
    perf.record(phase, ctx.last_prepare_stats());
    Ok(ctx)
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
    engine: DataEngine,
    factor_store: &'a FactorStore,
    config: MineConfig,
    raw_config_toml: String,
    stop_flag: Arc<AtomicBool>,
    drain_flag: Arc<AtomicBool>,
    max_eval_concurrency: usize,
    memory_budget: Option<&'a MiningMemory>,
    pool: Option<&'a ComputePool>,
    panel_cache: Option<&'a DedupPanelCache>,
    write_lock: Option<&'a Mutex<()>>,
    log: Option<&'a dyn Fn(String)>,
}

#[derive(Default)]
struct RoundPerf {
    engine: DataEnginePerf,
    dedup: DedupBreakdownPerf,
    eval: EvalPerfAcc,
    coarse: std::time::Duration,
    corr: std::time::Duration,
    extract: std::time::Duration,
}

impl RoundPerf {
    fn finish(
        mut self,
        timing: &mut RoundTiming,
        panel_cache: &DedupPanelCache,
        engine: &DataEngine,
    ) {
        let field_cache_mb = engine.field_cache_used_bytes() as u64 / (1024 * 1024);
        self.engine.field_cache_mb = field_cache_mb;
        self.engine.field_cache_blocks = engine.field_cache_len();
        let cache_entries = panel_cache.len();
        let cache_mb = (panel_cache.used_bytes() as u64) / (1024 * 1024);
        self.engine.fields_loaded.sort_unstable();
        self.engine.fields_loaded.dedup();
        self.dedup.prepare_ms = self.engine.dedup_prepare_ms;
        self.dedup.corr_ms = duration_ms(self.corr);
        self.dedup.coarse_ms = duration_ms(self.coarse);
        self.dedup.extract_ms = duration_ms(self.extract);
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

    fn correlation(
        &mut self,
        id: i64,
        panel: &DedupRankPanel,
        other: &DedupRankPanel,
    ) -> Result<f64, LlmError> {
        let start = Instant::now();
        let corr = panel.correlate(id, other)?.abs_mean_rank_corr;
        self.corr += start.elapsed();
        Ok(corr)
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
    pool: &'a ComputePool,
    panel_cache: &'a DedupPanelCache,
    write_lock: Option<&'a Mutex<()>>,
    eval: EvalConfig,
    fp: FingerprintConfig,
    context: Option<(usize, String, String)>,
    fingerprints: Vec<(i64, Arc<PreparedFingerprint>)>,
    round_panels: HashMap<i64, DedupRankPanel>,
    round_fields: FieldSet,
    accepted: Vec<FactorRecord>,
    hashes: HistoryMatches,
    round_ids: HashSet<i64>,
}

enum Precheck {
    Evaluating,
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
    panel_and_fp: Option<(DedupRankPanel, FactorFingerprint)>,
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
            engine: engine.into(),
            factor_store,
            config,
            raw_config_toml,
            stop_flag,
            drain_flag: Arc::new(AtomicBool::new(false)),
            max_eval_concurrency: default_compute_threads(),
            memory_budget: None,
            pool: None,
            panel_cache: None,
            write_lock: None,
            log: None,
        }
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
    pub fn with_store_write_lock(mut self, lock: &'a Mutex<()>) -> Self {
        self.write_lock = Some(lock);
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

#[rustfmt::skip]
impl<'a> MineOrchestrator<'a> {
    fn audit_config_toml(&self) -> String {
        let Ok(mut raw) = self.raw_config_toml.parse::<toml::Table>() else {
            return self.raw_config_toml.clone();
        };
        if raw.get_mut("llm").and_then(toml::Value::as_table_mut)
            .and_then(|llm| llm.remove("api_key")).is_some()
        {
            return toml::to_string(&raw).expect("serializable TOML table");
        }
        self.raw_config_toml.clone()
    }

    fn accepted(&self, study_id: i64) -> Result<Vec<FactorRecord>, LlmError> {
        Ok(self.factor_store.list_accepted_expressions_in_study(study_id)?)
    }
    fn crowded_list(&self, study_id: i64) -> Result<Vec<SanitizedCrowdedEntry>, LlmError> {
        Ok(self.factor_store.list_crowded_accepted_factors_in_study(study_id, self.config.llm.crowded_library_limit)?
            .into_iter().map(|entry| SanitizedCrowdedEntry {
                expr_preview: entry.expr_toml, blocked_count: entry.blocked_count,
            }).collect())
    }

    fn avoid_list(&self, study_id: i64) -> Result<Vec<SanitizedAvoidEntry>, LlmError> {
        Ok(self.factor_store.list_frequent_rejected_factors_in_study(study_id, self.config.llm.rejected_avoid_limit)?
            .into_iter().map(|entry| SanitizedAvoidEntry {
                expr_preview: entry.expr_toml, reason: entry.reason, repeat_count: entry.dup_count,
            }).collect())
    }

    fn opening_prompt(&self, study_id: i64, accepted: &[FactorRecord]) -> Result<String, LlmError> {
        let llm = &self.config.llm;
        let coverage = LibraryCoverageStats::build_for_universe(accepted, llm.exclude_market_specific_fields, &self.config.eval.universe);
        Ok(build_opening_user_prompt(
            llm.batch_size,
            llm.extra_prompt.as_deref(),
            &coverage,
            &self.crowded_list(study_id)?,
            &self.avoid_list(study_id)?,
        ))
    }

    pub fn build_dry_run_prompt(&self) -> Result<(String, String), LlmError> {
        let study = self.factor_store.resolve_study(self.study_id.map(|id| id.to_string()).as_deref())?;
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
        &mut self, provider: &dyn LlmProvider, resume_run_id: Option<i64>,
        on_round: Option<&mut dyn FnMut(&RoundSummary)>,
    ) -> Result<MineRunSummary, LlmError> {
        self.run_with_hooks(provider, resume_run_id, None, on_round)
    }

    pub fn run_with_hooks(
        &mut self, provider: &dyn LlmProvider, resume_run_id: Option<i64>,
        on_start: Option<&mut dyn FnMut(i64)>,
        mut on_round: Option<&mut dyn FnMut(&RoundSummary)>,
    ) -> Result<MineRunSummary, LlmError> {
        let store = self.factor_store;
        let existing = resume_run_id.map(|id| store.get_mining_run(id)).transpose()?;
        let previous = existing.as_ref().map(|run| run.study_id);
        if self.study_id.zip(previous).is_some_and(|(selected, original)| selected != original) {
            return Err(LlmError::Config("resume_run_id belongs to a different study".into()));
        }
        let target = self.study_id.or(previous).map(|id| id.to_string());
        let study = store.resolve_study(target.as_deref())?;
        if !study.is_phase_active(PhaseKind::FactorMining) {
            return Err(FactorStoreError::StudyBoundaryViolation(format!(
                "factor_mining is not active in study {:?}", study.name
            )).into());
        }
        if let Some(seg_end) = &study.current_segment().expect("validated current segment").end_date
            && !self.config.eval.end_date.as_deref().is_some_and(|end| end <= seg_end.as_str())
        {
            return Err(FactorStoreError::StudyBoundaryViolation(format!(
                "eval.end_date exceeds active segment end_date {seg_end}"
            )).into());
        }
        self.config.validate()?;
        let local_pool;
        let pool = match self.pool {
            Some(pool) => pool,
            None => {
                local_pool = ComputePool::new(self.max_eval_concurrency);
                &local_pool
            }
        };
        let local_cache;
        let panel_cache = match self.panel_cache {
            Some(cache) => cache,
            None => {
                local_cache = DedupPanelCache::default();
                &local_cache
            }
        };
        let lock = self.write_lock;
        let config_hash = self.config.config_hash();
        let guard = write_guard(lock);
        let mut run = match existing {
            Some(run) => run,
            None => store.create_mining_run_in_study(study.id, CreateMiningRunInput {
                model: &self.config.llm.model, endpoint: &self.config.llm.endpoint,
                config_hash: &config_hash, config_toml: &self.audit_config_toml(),
            })?,
        };
        drop(guard);
        if run.config_hash != config_hash { return Err(LlmError::Config("resume config hash mismatch".into())); }
        if let Some(callback) = on_start { callback(run.id); }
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
            save_run(store, &run, usage, lock)?;
            let dedup_gate = &self.config.dedup_gate;
            let mut session = MiningSession {
                study_id: study.id, segment_seq: study.current_segment_seq,
                perf: RoundPerf::default(),
                pool, panel_cache, write_lock: lock,
                eval: self.config.eval.to_eval_config()?,
                fp: FingerprintConfig {
                    sample_days: dedup_gate.sample_days, coarse_margin: dedup_gate.coarse_margin,
                    low_coverage_fallback: dedup_gate.low_coverage_fallback,
                },
                context: None, fingerprints: Vec::new(), accepted: self.accepted(study.id)?,
                round_panels: HashMap::new(), round_fields: FieldSet::new(), hashes:HashMap::new(),round_ids:HashSet::new(),
            };
            let llm = &self.config.llm;
            let mut rounds: BTreeMap<_, RecordedRound> = BTreeMap::new();
            let mut persisted_opening = None;
            if resume_run_id.is_some() {
                for attempt in store.list_mining_attempts(run.id)? {
                    let diagnostic: Value = serde_json::from_str(&attempt.diagnostic_json).unwrap_or_default();
                    if let Some(opening) = diagnostic["conversation"]["opening_prompt"].as_str() {
                        persisted_opening.get_or_insert_with(|| opening.to_owned());
                    }
                    let round = rounds.entry(attempt.round_no).or_default();
                    if let Some(response) = diagnostic["conversation"]["assistant_response"].as_str() {
                        round.assistant_response = Some(response.to_owned());
                    }
                    let feedback = match serde_json::from_value::<RoundFeedbackItem>(diagnostic["feedback"].clone()) {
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
                let _guard = write_guard(lock);
                store.record_mining_message(CreateMiningMessageInput {
                    run_id: run.id, round_no, seq, role, content,
                    reasoning_content: None, parse_error: None, prompt_tokens: None,
                    cached_tokens: None, completion_tokens: None, llm_ms: None,
                })
            };
            let mut next_seq = if resume_run_id.is_some() {
                store.list_mining_messages(run.id)?.last().map_or(1, |message| message.seq + 1)
            } else {
                record_prompt(0, 1, MiningMessageRole::System, &system)?;
                record_prompt(0, 2, MiningMessageRole::User, &opening)?;
                3
            };
            let mut messages = vec![ChatMessage::system(system), ChatMessage::user(opening)];
            for round_no in 1..=run.rounds_completed {
                let Some(round) = rounds.remove(&round_no) else { continue; };
                messages.push(ChatMessage::assistant(round.assistant_content()));
                messages.push(ChatMessage::user(build_followup_user_prompt(round_no, batch_size, &round.feedback)));
            }
            let mut consecutive_parse_errors = 0usize;
            loop {
                let reason = match () {
                    _ if self.stop_flag.load(Ordering::Relaxed) => "stop_requested",
                    _ if self.drain_flag.load(Ordering::Relaxed) => "drain_requested",
                    _ if run.rounds_completed >= self.config.budget.max_rounds => "max_rounds",
                    _ if self.config.budget.max_total_tokens.is_some_and(|limit| usage.total() >= limit) => "max_total_tokens",
                    _ => "",
                };
                if !reason.is_empty() { return Ok(reason); }
                session.round_panels.clear();
                session.round_fields = FieldSet::new();
                let round_start = Instant::now();
                let mut round = RoundSummary { round_no: run.rounds_completed + 1, ..Default::default() };
                let response = match timed(&mut round.timing.llm_ms, || provider.complete_messages(&messages)) {
                    Err(_) if self.stop_flag.load(Ordering::Relaxed) => return Ok("stop_requested"),
                    result => result?,
                };
                usage.add_assign(response.usage);
                let parsed = parse_candidates_response(&response.content);
                let parse_error = parsed.as_ref().err().map(ToString::to_string);
                let guard = write_guard(lock);
                store.record_mining_message(CreateMiningMessageInput {
                    run_id: run.id, round_no: round.round_no, seq: next_seq,
                    role: MiningMessageRole::Assistant, content: &response.content,
                    reasoning_content: response.reasoning_content.as_deref(), parse_error: parse_error.as_deref(),
                    prompt_tokens: Some(response.usage.prompt_tokens), cached_tokens: Some(response.usage.cached_tokens),
                    completion_tokens: Some(response.usage.completion_tokens), llm_ms: Some(round.timing.llm_ms),
                })?;
                drop(guard);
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
                            round.round_no, consecutive_parse_errors, MAX_CONSECUTIVE_PARSE_ERRORS
                        );
                        if let Some(log) = self.log { log(line); } else { eprintln!("{line}"); }
                        round.usage = response.usage;
                        round.timing.total_ms = elapsed_ms(round_start);
                        std::mem::take(&mut session.perf).finish(&mut round.timing, session.panel_cache, &self.engine);
                        run_timing.add_assign(&round.timing);
                        if consecutive_parse_errors >= MAX_CONSECUTIVE_PARSE_ERRORS {
                            if let Some(callback) = on_round.as_deref_mut() { callback(&round); }
                            return Err(error);
                        }
                        run.rounds_completed = round.round_no;
                        save_run(store, &run, usage, lock)?;
                        if let Some(callback) = on_round.as_deref_mut() { callback(&round); }
                        continue;
                    }
                };
                (round.generated, round.usage) = (candidates.len(), response.usage);
                let mut recorded = rounds.remove(&round.round_no).unwrap_or_default();
                let offset = recorded.feedback.last().map_or(0, |item| item.candidate_index + 1);
                let assistant = if offset > 0 {
                    recorded.candidates.extend(candidates.iter().cloned());
                    json!({"candidates": recorded.candidates}).to_string()
                } else if candidates.is_empty() {
                    recorded.assistant_content()
                } else {
                    response.content
                };
                let mut snapshot = ConversationSnapshot {
                    opening_prompt: save_opening.then_some(messages[1].content.as_str()),
                    assistant_response: Some(&assistant),
                };
                run.total_generated += round.generated;
                let mut staged = Vec::with_capacity(round.generated);
                for (index, candidate) in candidates.iter().enumerate() {
                    if self.stop_flag.load(Ordering::Relaxed) { break; }
                    let stage = self.precheck(&candidate.expr_toml);
                    let failed = stage.is_err();
                    staged.push((index, candidate, stage));
                    if failed { break; }
                }
                session.round_ids.clear();
                let auto_flip = self.config.quality_gate.auto_flip_sign;
                let checked = staged.iter().filter_map(|(_, _, stage)| match stage {
                    Ok(Precheck::Ready(pending)) => Some(&pending.checked),
                    _ => None,
                });
                session.hashes = lookup_history(store, session.study_id, checked, auto_flip)?;
                for (_, _, stage) in &mut staged {
                    if let Ok(Precheck::Ready(pending)) = stage
                        && let Some(&existing) = session.hashes.get(dedup_key(&pending.checked, auto_flip))
                    {
                        *stage = Ok(Precheck::Rejected(RejectedCandidate::duplicate(
                            existing, &pending.checked.expr_hash, &pending.checked.canonical_hash,
                        )));
                    }
                }
                let warmup = staged.iter().filter_map(|(_, _, stage)| match stage {
                    Ok(Precheck::Ready(pending)) => Some(pending.checked.warmup_days),
                    _ => None,
                }).max();
                let admission = Instant::now();
                let permit = if let (Some(_), Some(budget)) = (warmup, self.memory_budget) {
                    let Some(permit) = budget.acquire(&self.stop_flag) else { return Ok("stop_requested"); };
                    Some(permit)
                } else { None };
                let wait_ms = elapsed_ms(admission);
                let mut context_error = warmup.and_then(|days| {
                    timed(&mut round.timing.ctx_ms, || session.prepare(&mut self.engine, store, days)).err()
                });
                if warmup.is_some() && context_error.is_none() {
                    context_error = timed(&mut round.timing.eval_ms, || {
                        session.evaluate_candidates(&mut self.engine, &mut staged, offset,
                            &self.config.quality_gate, self.stop_flag.clone())
                    }).err();
                }
                if self.stop_flag.load(Ordering::Relaxed) { return Ok("stop_requested"); }
                if context_error.is_none() {
                    let mut pending: Vec<_> = staged.iter_mut().filter_map(|(index, _, stage)| match stage {
                        Ok(Precheck::Ready(pending)) => Some((*index + offset, pending.as_mut())),
                        _ => None,
                    }).collect();
                    if self.config.window_probe.enabled {
                        let mut probe_ms = 0;
                        timed(&mut probe_ms, || self.probe_windows(&mut session, &mut pending))?;
                        round.timing.eval_ms = round.timing.eval_ms.saturating_add(probe_ms);
                        session.perf.eval.probe_wall_ms = session.perf.eval.probe_wall_ms.saturating_add(probe_ms);
                    }
                    let pending = pending.into_iter().map(|(_, p)| p).collect();
                    timed(&mut round.timing.dedup_ms, || session.prepare_dedup_gate(&mut self.engine, store, &self.config.dedup_gate, pending))?;
                }
                for (index, candidate, stage) in staged {
                    if self.stop_flag.load(Ordering::Relaxed) { break; }
                    let (outcome, item) = self.process(&mut session, candidate,
                        (run.id, round.round_no, index + offset), (stage?, &mut context_error), &mut round.timing,
                        &snapshot)?;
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
                session.round_panels.clear();
                session.round_fields = FieldSet::new();
                if let Some(budget) = self.memory_budget {
                    let mut stats = budget.snapshot();
                    stats.wait_ms = wait_ms;
                    self.engine.release_idle_data(stats.pressure > 0);
                    round.timing.memory_control = Some(stats);
                }
                drop(permit);
                if round.generated > 0 && recorded.feedback.is_empty() && self.stop_flag.load(Ordering::Relaxed) {
                    return Ok("stop_requested");
                }
                messages.push(ChatMessage::assistant(assistant));
                let followup = build_followup_user_prompt(round.round_no, batch_size, &recorded.feedback);
                record_prompt(round.round_no, next_seq, MiningMessageRole::User, &followup)?;
                next_seq += 1;
                messages.push(ChatMessage::user(followup));
                run.rounds_completed = round.round_no;
                save_run(store, &run, usage, lock)?;
                round.timing.total_ms = elapsed_ms(round_start);
                std::mem::take(&mut session.perf).finish(&mut round.timing, session.panel_cache, &self.engine);
                run_timing.add_assign(&round.timing);
                if let Some(log) = self.log {
                    log(round.format_log_line());
                }
                if let Some(callback) = on_round.as_deref_mut() { callback(&round); }
            }
        })();
        run.status = match &result {
            Ok("stop_requested" | "drain_requested") => MiningRunStatus::Stopped,
            Ok(_) => MiningRunStatus::Completed,
            Err(_) => MiningRunStatus::Failed,
        };
        let saved = save_run(store, &run, usage, lock);
        let stop_reason = result?.into();
        saved?;
        Ok(MineRunSummary {
            run_id: run.id, status: run.status, rounds_completed: run.rounds_completed,
            total_generated: run.total_generated, total_accepted: run.total_accepted, usage, stop_reason, timing: run_timing,
        })
    }

    fn auditor<'c>(
        &self, candidate: &'c GeneratedCandidate, position: (i64, usize, usize),
        snapshot: &'c ConversationSnapshot<'c>, probe_audit: Option<WindowProbeAudit>,
    ) -> impl Fn(MiningOutcome, Option<i64>, AttemptHashes<'_>, Value, SanitizedOutcome)
        -> Result<AttemptOutcome, LlmError> + use<'a, 'c> {
        let store = self.factor_store;
        let lock = self.write_lock;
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
            let _guard = write_guard(lock);
            store.record_mining_attempt(CreateMiningAttemptInput {
                run_id: position.0, round_no: position.1, candidate_index: position.2,
                factor_id, expr_hash, canonical_hash, hypothesis: Some(&candidate.hypothesis),
                raw_expr_toml: &candidate.expr_toml, repair_count: 0, outcome,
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
                    None => return Ok(Precheck::Rejected(RejectedCandidate::invalid(ParseError, error))),
                }
            }
            Err(error) => return Ok(Precheck::Rejected(RejectedCandidate::invalid(ParseError, error))),
        };
        let checked = match check_factor(&spec) {
            Ok(checked) => checked,
            Err(error) => return Ok(Precheck::Rejected(RejectedCandidate::invalid(TypeError, error))),
        };
        if let Err(failures) = check_complexity_gate(&spec, &self.config.complexity_gate) {
            let reasons: Vec<_> = failures.iter().map(|failure| format!("{failure:?}")).collect();
            return Ok(Precheck::Rejected(RejectedCandidate {
                outcome: ComplexityExceeded, factor_id: None, expr_hash: Some(checked.expr_hash),
                canonical_hash: Some(checked.canonical_hash),
                detail: json!(reasons), feedback: SanitizedOutcome::TooComplex { reasons },
            }));
        }
        Ok(Precheck::Ready(Box::new(PendingCandidate::new(spec, checked, expr_toml))))
    }

    fn process(
        &mut self, session: &mut MiningSession, candidate: &GeneratedCandidate,
        position: (i64, usize, usize), (stage, context_error): (Precheck, &mut Option<LlmError>), timing: &mut RoundTiming,
        snapshot: &ConversationSnapshot<'_>,
    ) -> Result<AttemptOutcome, LlmError> {
        use MiningOutcome::*;
        let store = self.factor_store;
        let mut stage = stage;
        let probe_audit = match &mut stage {
            Precheck::Evaluating => unreachable!(),
            Precheck::Ready(pending) => pending.probe_audit.take(),
            Precheck::Rejected(_) => None,
        };
        let audit = self.auditor(candidate, position, snapshot, probe_audit);
        let audit_rejection = |rejected: RejectedCandidate| {
            audit(rejected.outcome, rejected.factor_id, rejected.expr_hash.as_deref().zip(rejected.canonical_hash.as_deref()), rejected.detail, rejected.feedback)
        };
        let PendingCandidate { checked, expr_toml, evaluation, mut conflicts, .. } = match stage {
            Precheck::Evaluating => unreachable!(),
            Precheck::Rejected(rejected) => return audit_rejection(rejected),
            Precheck::Ready(pending) => *pending,
        };
        let key = dedup_key(&checked, self.config.quality_gate.auto_flip_sign);
        if let Some(&existing) = session.hashes.get(key) {
            return audit_rejection(RejectedCandidate::duplicate(existing, &checked.expr_hash, &checked.canonical_hash));
        }
        if let Some(error) = context_error.take() { return Err(error); }
        let QualityEvaluation { report, verdict, panel_and_fp, universe_avg, health } = evaluation.expect("evaluated candidate")?;
        let dedup_gate = &self.config.dedup_gate;
        let mut conflict = None;
        let dedup_start = Instant::now();
        if let Some((panel, fp)) = &panel_and_fp {
            if dedup_gate.allow_replace || conflicts.is_empty() {
                let added = session.fingerprints.iter()
                    .filter(|(id, _)| session.round_ids.contains(id))
                    .map(|(id, fp)| (*id, fp.as_ref()));
                let coarse_start = Instant::now();
                let hits = screen_prepared(fp, added, dedup_gate.max_abs_rank_corr, &session.fp)?;
                session.perf.coarse += coarse_start.elapsed();
                session.perf.dedup.coarse_hits += hits.len();
                for hit in hits {
                    let corr = session.perf.correlation(hit.id, panel, &session.round_panels[&hit.id])?;
                    if corr >= dedup_gate.max_abs_rank_corr {
                        conflicts.push((hit.id, corr));
                        if !dedup_gate.allow_replace { session.perf.dedup.early_exits += 1; break; }
                    }
                }
            }
            for (id, corr) in conflicts {
                if conflict.as_ref().is_none_or(|(_, best, _)| corr > *best)
                    && let Some(old) = session.accepted.iter().find(|r| r.id == id) {
                    conflict = Some((id, corr, FactorSpec::parse_toml(&old.expr_toml)?));
                }
            }
        }
        timing.dedup_ms += elapsed_ms(dedup_start);
        let replace = if let Some((_, _, spec)) = conflict.as_ref().filter(|_| dedup_gate.allow_replace) {
            let warmup_days = session.context.as_ref().expect("loaded context").0;
            let ctx = prepare_batch(&mut self.engine, warmup_days, &session.eval, [spec],
                &mut session.perf.engine, PreparePhase::Dedup)?;
            let eval = session.eval.clone();
            let old = timed(&mut timing.eval_ms, || {
                session.pool.evaluate(vec![spec.clone()], move |spec| EvalContext(&ctx).evaluate(&spec, &eval))
                    .0.pop().expect("one evaluation")
            })?.portfolio;
            should_replace_existing(&report, old.fitness, old.two_sided_turnover, dedup_gate)
        } else { false };
        let panel_and_fp = panel_and_fp.filter(|_| conflict.is_none() || replace);
        let description = (!candidate.hypothesis.trim().is_empty()).then_some(candidate.hypothesis.as_str());
        let guard = write_guard(self.write_lock);
        let reserve = match &conflict {
            Some((_, corr, _)) => should_persist_correlated_reserve(*corr, &health),
            None => should_persist_rejected_quality(&report, universe_avg, &health, &self.config.quality_gate),
        };
        let persist = panel_and_fp.is_some() || (reserve && !store
            .lookup_canonical_history_in_study(session.study_id, &[&checked.canonical_hash])?
            .values().flatten().any(|entry| entry.factor_id.is_some()));
        let factor_id = if persist {
            let created = match store.create_factor_in_study(session.study_id, CreateFactorInput {
                expr_toml: &expr_toml, name: None, description, parents: &[], source: FactorSource::Llm,
                source_model: Some(&self.config.llm.model),
            }) {
                Ok(record) => record,
                Err(FactorStoreError::DuplicateExprHash { existing_id, expr_hash }) => {
                    drop(guard);
                    let existing = store.get_factor_in_study(Some(session.study_id), &existing_id.to_string())?;
                    return audit_rejection(RejectedCandidate::duplicate(
                        (Some(existing.id), existing.status), &expr_hash, &checked.canonical_hash,
                    ));
                }
                Err(error) => return Err(error.into()),
            };
            store.save_factor_eval_in_study(session.study_id, Some(session.segment_seq), &created.id.to_string(), &report)?;
            Some(created.id)
        } else { None };
        let (outcome, detail, feedback) = if let Some((panel, fp)) = panel_and_fp {
            let id = factor_id.expect("accepted factor persisted");
            timed(&mut timing.dedup_ms, || store.upsert_fingerprint(id, &fp))?;
            let accepted = finalize_factor_status(store, session.study_id, id, FactorStatus::Accepted, None, candidate.name.as_deref())?;
            if let Some((old, _, _)) = &conflict {
                set_status(store, session.study_id, *old, FactorStatus::Rejected, Some(&format!("replaced by #{id}")))?;
                session.round_ids.remove(old);
                for (other, status) in session.hashes.values_mut() {
                    if *other == Some(*old) { *status = FactorStatus::Rejected; }
                }
                session.accepted.retain(|r| r.id != *old);
                session.fingerprints.retain(|(other, _)| other != old);
                session.round_panels.remove(old);
                session.panel_cache.invalidate_factor(*old);
            }
            let (warmup, _, panel_scope) = session.context.as_mut().expect("loaded context");
            *warmup = (*warmup).max(checked.warmup_days);
            session.panel_cache.insert(panel_scope, id, panel.clone(), None);
            session.round_ids.insert(id);
            session.accepted.push(accepted);
            session.fingerprints.push((id, session.panel_cache.share_fingerprint(id, fp).0));
            session.round_panels.insert(id, panel);
            let detail = json!({"replaced": conflict.map(|(old, _, _)| old)});
            (Accepted, detail, SanitizedOutcome::Accepted)
        } else if let Some((old, corr, _)) = conflict {
            if let Some(id) = factor_id {
                finalize_factor_status(
                    store,
                    session.study_id,
                    id,
                    FactorStatus::Rejected,
                    Some(&format!("dup of #{old} (corr={corr:.3})")),
                    candidate.name.as_deref(),
                )?;
            }
            let old_expr = &session.accepted.iter().find(|record| record.id == old).expect("accepted conflict").expr_toml;
            let feedback = SanitizedOutcome::from_correlated_conflict(old_expr.clone(), corr);
            (TooCorrelated, json!({"conflict_id": old, "corr": corr}), feedback)
        } else {
            if let Some(id) = factor_id {
                finalize_factor_status(store, session.study_id, id, FactorStatus::Rejected, None, candidate.name.as_deref())?;
            }
            let detail = json!({"failures": verdict.failures, "coverage_ratio": verdict.coverage_ratio});
            (QualityFailed, detail, SanitizedOutcome::from_quality_verdict(&verdict))
        };
        let status = if outcome == Accepted { FactorStatus::Accepted } else { FactorStatus::Rejected };
        session.hashes.insert(key.to_owned(), (factor_id, status));
        drop(guard);
        audit(outcome, factor_id, Some((&checked.expr_hash, &checked.canonical_hash)), detail, feedback)
    }
}

struct PromotedWarmup {
    panel_scope: String,
    warmup: usize,
    hash: String,
    expected: (usize, usize),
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
        }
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
    fn evaluate_candidate(
        pending: &mut PendingCandidate,
        batch: &EvalBatch,
        fp: &FingerprintConfig,
        quality_gate: &QualityGateConfig,
        universe_avg: f64,
        timing: &mut CandidateTiming,
        probe: bool,
    ) -> Result<Option<QualityEvaluation>, LlmError> {
        let ctx = batch.context();
        let eval = batch.config();
        let passes = |ic: &qsuite_eval::IcSummary, pool| {
            gate::passes_signal_gate(ic, pool, universe_avg, quality_gate)
        };
        let (mut report, mut signal) = if probe {
            let run = batch.evaluate_screened(&pending.spec, None, |ic, pool| {
                !gate::should_flip_mean(ic.mean, quality_gate) && passes(ic, pool)
            })?;
            timing.initial = run.timing;
            timing.probe_screen_us = run.screen_us;
            pending.raw_rank_ic_mean = run.rank_ic.mean;
            (run.report, run.signal)
        } else {
            let (report, signal, initial) = batch.evaluate_with_signal_and_timing(&pending.spec)?;
            timing.initial = initial;
            pending.raw_rank_ic_mean = report.rank_ic.mean;
            (Some(report), signal)
        };
        if gate::should_flip_mean(pending.raw_rank_ic_mean, quality_gate) {
            let flipped_toml = negate_factor_toml(&pending.expr_toml)?;
            pending.unflipped_toml = Some(std::mem::replace(&mut pending.expr_toml, flipped_toml));
            pending.spec = FactorSpec::parse_toml(&pending.expr_toml)?;
            pending.checked = check_factor(&pending.spec)?;
            for value in &mut signal {
                *value = f64::from_bits(value.to_bits() ^ (-0.0_f64).to_bits());
            }
            if probe {
                let flipped = batch.evaluate_screened(&pending.spec, Some(signal), passes)?;
                timing.flipped = Some(flipped.timing);
                timing.probe_screen_us += flipped.screen_us;
                signal = flipped.signal;
                report = flipped.report;
            } else {
                let (flipped, run) =
                    batch.evaluate_signal_for_spec_with_timing(&pending.spec, &signal)?;
                report = Some(flipped);
                timing.flipped = Some(run);
            }
        }
        let Some(report) = report else {
            pending.probe_screened_out = true;
            timing.probe_screened_out = true;
            return Ok(None);
        };
        timing.probe_simulated = probe;
        let verdict = evaluate_quality_gate(&report, universe_avg, quality_gate);
        let panel_and_fp = if verdict.passed {
            let start = Instant::now();
            let (ranked, fingerprint) =
                ctx.dedup_panel_and_fingerprint(&signal, report.config.warmup_days, eval, fp)?;
            timing.panel_extract = start.elapsed();
            Some((ranked, fingerprint))
        } else {
            None
        };
        let health = ctx.inspect_signal_health(
            &signal,
            report.config.warmup_days,
            eval,
            Some(&report.rank_ic),
        )?;
        Ok(Some(QualityEvaluation {
            report,
            verdict,
            panel_and_fp,
            universe_avg,
            health,
        }))
    }

    fn probe_windows(
        &mut self,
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
            session.promote_warmup(&mut self.engine, self.factor_store, promoted, pending)?;
        }
        Ok(())
    }

    fn evaluate_probe_batch(
        &mut self,
        session: &mut MiningSession,
        groups: &mut [ProbeGroup],
    ) -> Result<Option<PromotedWarmup>, LlmError> {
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
        let loaded_warmup = session.context.as_ref().expect("loaded context").0;
        while let Some(probe_warmup) = jobs.iter().map(|(_, _, p)| p.checked.warmup_days).max() {
            let warmup = probe_warmup.max(loaded_warmup);
            let fields = batch_fields(&session.eval, jobs.iter().map(|(_, _, p)| &p.spec))?;
            let ctx = match prepare_fields(
                &mut self.engine,
                warmup,
                &session.eval,
                session.round_fields.union(&fields),
                &mut session.perf.engine,
                PreparePhase::Eval,
            ) {
                Ok(ctx) => ctx,
                Err(error) if probe_warmup > loaded_warmup => {
                    log::warn!("Skipping probe warmup {probe_warmup}: {error}");
                    jobs.retain(|(_, _, p)| p.checked.warmup_days < probe_warmup);
                    continue;
                }
                Err(error) => return Err(error),
            };
            let promoted = (warmup > loaded_warmup).then(|| PromotedWarmup {
                warmup,
                panel_scope: EvalContext(&ctx).panel_cache_scope(&session.eval),
                hash: EvalContext(&ctx).fingerprint_config_hash(&session.eval, &session.fp),
                expected: EvalContext(&ctx).fingerprint_dimensions(&session.fp),
            });
            let (results, stats) =
                session.evaluate_pending(ctx, jobs, quality, self.stop_flag.clone(), true);
            let mut timings = Vec::with_capacity(results.len());
            for ((index, window), pending, mut timing) in results {
                timing.probe_window = Some(window);
                timings.push(timing);
                groups[index].variants.push((window, pending));
            }
            session.perf.eval.record_batch(timings, stats, true);
            return Ok(promoted);
        }
        Ok(None)
    }
}

type EvaluatedBatch<K> = (
    Vec<(K, Box<PendingCandidate>, CandidateTiming)>,
    BatchPoolStats,
);

type StagedCandidate<'a> = (usize, &'a GeneratedCandidate, Result<Precheck, LlmError>);

impl MiningSession<'_> {
    fn evaluate_candidates(
        &mut self,
        engine: &mut DataEngine,
        staged: &mut [StagedCandidate<'_>],
        offset: usize,
        quality_gate: &QualityGateConfig,
        stop: Arc<AtomicBool>,
    ) -> Result<(), LlmError> {
        let specs = staged.iter().filter_map(|(_, _, stage)| match stage {
            Ok(Precheck::Ready(pending)) => Some(&pending.spec),
            _ => None,
        });
        let warmup = self.context.as_ref().expect("loaded context").0;
        self.round_fields = batch_fields(&self.eval, specs)?;
        let view = prepare_fields(
            engine,
            warmup,
            &self.eval,
            self.round_fields.clone(),
            &mut self.perf.engine,
            PreparePhase::Eval,
        )?;
        let mut jobs = Vec::new();
        for (pos, (index, _, stage)) in staged.iter_mut().enumerate() {
            if let Ok(slot @ Precheck::Ready(_)) = stage {
                let Precheck::Ready(pending) = std::mem::replace(slot, Precheck::Evaluating) else {
                    unreachable!()
                };
                jobs.push((pos, *index + offset, pending));
            }
        }
        let (results, stats) = self.evaluate_pending(view, jobs, quality_gate, stop, false);
        let timings = results
            .into_iter()
            .map(|(pos, pending, timing)| {
                staged[pos].2 = Ok(Precheck::Ready(pending));
                timing
            })
            .collect();
        self.perf.eval.record_batch(timings, stats, false);
        Ok(())
    }

    fn evaluate_pending<K: Send + 'static>(
        &mut self,
        view: Arc<DataView>,
        jobs: Vec<(K, usize, Box<PendingCandidate>)>,
        quality_gate: &QualityGateConfig,
        stop: Arc<AtomicBool>,
        probe: bool,
    ) -> EvaluatedBatch<K> {
        let universe_avg = EvalContext(&view).avg_universe_size();
        let start = Instant::now();
        let mut batch = EvalBatch::new(self.pool, view, self.eval.clone(), jobs.len());
        self.perf.eval.forward_shared_batches += usize::from(batch.shared_forward_returns());
        self.perf.eval.forward_prepare_ms += elapsed_ms(start);
        if probe && jobs.len() >= 2 {
            batch = batch.with_shared_expressions(jobs.iter().map(|(_, _, p)| &p.checked));
        }
        self.perf.eval.peak_reserved_bytes = self
            .perf
            .eval
            .peak_reserved_bytes
            .max(batch.reserved_bytes());
        let (fp, quality_gate) = (self.fp.clone(), quality_gate.clone());
        self.pool
            .evaluate(jobs, move |(pos, candidate_index, mut pending)| {
                let start = Instant::now();
                let mut timing = CandidateTiming {
                    candidate_index,
                    ..Default::default()
                };
                if !stop.load(Ordering::Relaxed) {
                    pending.evaluation = MineOrchestrator::evaluate_candidate(
                        &mut pending,
                        &batch,
                        &fp,
                        &quality_gate,
                        universe_avg,
                        &mut timing,
                        probe,
                    )
                    .transpose();
                }
                timing.total_ms = elapsed_ms(start);
                (pos, pending, timing)
            })
    }

    fn prepare(
        &mut self,
        data: &mut DataEngine,
        store: &FactorStore,
        warmup: usize,
    ) -> Result<(), LlmError> {
        if self
            .context
            .as_ref()
            .is_some_and(|(loaded, _, _)| warmup <= *loaded)
        {
            return Ok(());
        }
        let mut max_warmup = warmup;
        let mut specs = Vec::with_capacity(self.accepted.len());
        for record in &self.accepted {
            let spec = FactorSpec::parse_toml(&record.expr_toml)?;
            max_warmup = max_warmup.max(check_factor(&spec)?.warmup_days);
            specs.push((record.id, spec));
        }
        let ctx = EvalContext::load(data, &self.eval, max_warmup)?;
        self.perf
            .engine
            .record(PreparePhase::Sync, ctx.last_prepare_stats());
        let panel_scope = ctx.panel_cache_scope(&self.eval);
        let hash = ctx.fingerprint_config_hash(&self.eval, &self.fp);
        let expected = ctx.fingerprint_dimensions(&self.fp);
        self.fingerprints =
            self.history_fingerprints(data, store, &hash, expected, max_warmup, &specs)?;
        self.context = Some((max_warmup, hash, panel_scope));
        self.round_panels.clear();
        Ok(())
    }

    fn promote_warmup(
        &mut self,
        data: &mut DataEngine,
        store: &FactorStore,
        PromotedWarmup {
            panel_scope,
            warmup,
            hash,
            expected,
        }: PromotedWarmup,
        pending: &mut [(usize, &mut PendingCandidate)],
    ) -> Result<(), LlmError> {
        let mut specs = Vec::with_capacity(self.accepted.len());
        for record in &self.accepted {
            specs.push((record.id, FactorSpec::parse_toml(&record.expr_toml)?));
        }
        self.fingerprints =
            self.history_fingerprints(data, store, &hash, expected, warmup, &specs)?;
        self.context = Some((warmup, hash, panel_scope));
        self.round_panels.clear();

        let mismatched: Vec<_> = pending
            .iter()
            .enumerate()
            .filter_map(|(i, (_, p))| {
                let Some(Ok(QualityEvaluation {
                    panel_and_fp: Some((_, fp)),
                    ..
                })) = &p.evaluation
                else {
                    return None;
                };
                ((fp.security_count, fp.sample_days) != expected).then_some(i)
            })
            .collect();
        if !mismatched.is_empty() {
            let ctx = prepare_batch(
                data,
                warmup,
                &self.eval,
                mismatched.iter().map(|&i| &pending[i].1.spec),
                &mut self.perf.engine,
                PreparePhase::Sync,
            )?;
            let eval = EvalContext(&ctx);
            for i in mismatched {
                let candidate = &mut *pending[i].1;
                let panel = eval.extract_neutralized_panel(&candidate.spec, &self.eval)?;
                let fp = eval.fingerprint_from_panel(&panel, &self.eval, &self.fp);
                if let Some(Ok(QualityEvaluation {
                    panel_and_fp: slot, ..
                })) = &mut candidate.evaluation
                {
                    *slot = Some((DedupRankPanel::new(Arc::new(panel)), fp));
                }
            }
        }
        Ok(())
    }

    fn history_sources(
        &self,
        manifest: Option<&qsuite_data_engine::ManifestId>,
        view: &DataView,
        needed: &HashSet<i64>,
    ) -> HashMap<i64, RecomputedPanelSource> {
        let Some(manifest) = manifest else {
            return HashMap::new();
        };
        self.accepted
            .iter()
            .filter(|r| needed.contains(&r.id))
            .map(|r| {
                (
                    r.id,
                    RecomputedPanelSource::new(manifest, view, &r.expr_toml),
                )
            })
            .collect()
    }

    fn prepare_dedup_gate(
        &mut self,
        data: &mut DataEngine,
        store: &FactorStore,
        gate: &DedupGateConfig,
        pending: Vec<&mut PendingCandidate>,
    ) -> Result<(), LlmError> {
        self.perf.dedup.quality_passed += pending
            .iter()
            .filter(|p| {
                matches!(
                    &p.evaluation,
                    Some(Ok(QualityEvaluation {
                        panel_and_fp: Some(_),
                        ..
                    }))
                )
            })
            .count();
        let mut candidates = Vec::new();
        for candidate in pending {
            if let Some(Ok(QualityEvaluation {
                panel_and_fp: Some((panel, fp)),
                ..
            })) = &candidate.evaluation
            {
                candidates.push((panel, fp, &mut candidate.conflicts));
            }
        }
        let Some((_, fp, _)) = candidates.first() else {
            return Ok(());
        };
        self.sync_accepted(data, store, (fp.security_count, fp.sample_days))?;
        let panel_scope = &self.context.as_ref().expect("loaded context").2;
        self.perf.dedup.historical_fingerprints = self.fingerprints.len();
        // Keep round_panels for round_ids; check accepted liveness.
        let mut priority_hits = HashMap::new();
        let mut needed = HashSet::new();
        let mut plans = Vec::new();
        let coarse_start = Instant::now();
        let (matches, stats) = screen_prepared_batch(
            candidates.iter().map(|(_, fp, _)| *fp),
            &self.fingerprints,
            gate.max_abs_rank_corr,
            &self.fp,
        );
        self.perf.coarse += coarse_start.elapsed();
        self.perf.dedup.history_pairs += stats.pairs;
        self.perf.dedup.history_pruned += stats.pruned;
        self.perf.dedup.cosine_days_skipped += stats.skipped_days;
        for ((panel, _, conflicts), hits) in candidates.into_iter().zip(matches) {
            let hits = hits?;
            self.perf.dedup.coarse_hits += hits.len();
            let mut missing = Vec::new();
            for hit in hits {
                if let std::collections::hash_map::Entry::Vacant(slot) = priority_hits.entry(hit.id)
                    && let Some(other) = self.panel_cache.get(panel_scope, hit.id)
                {
                    slot.insert(other);
                }
                if let Some(other) = priority_hits.get(&hit.id) {
                    self.perf.dedup.panel_cache_hits += 1;
                    let corr = self.perf.correlation(hit.id, panel, other)?;
                    if corr >= gate.max_abs_rank_corr {
                        conflicts.push((hit.id, corr));
                        if !gate.allow_replace {
                            self.perf.dedup.early_exits += 1;
                            break;
                        }
                    }
                } else {
                    missing.push(hit.id);
                }
            }
            if !missing.is_empty() && (gate.allow_replace || conflicts.is_empty()) {
                needed.extend(missing.iter().copied());
                plans.push((panel, missing, conflicts));
            }
        }
        if needed.is_empty() {
            return Ok(());
        }
        priority_hits.retain(|id, _| needed.contains(id));
        let specs = self
            .accepted
            .iter()
            .filter(|r| needed.contains(&r.id))
            .map(|r| FactorSpec::parse_toml(&r.expr_toml).map(|spec| (r.id, spec)))
            .collect::<Result<HashMap<_, _>, _>>()?;
        let warmup = self.context.as_ref().expect("loaded context").0;
        // Validate specs; prefetch <=192MiB (plans order), no LRU write.
        let mut prefetched = HashMap::new();
        let mut retained = 0;
        let mut sources = HashMap::new();
        if let Some(view) = data.resident_view()
            && view.max_warmup_days == warmup
            && EvalContext(view).panel_cache_scope(&self.eval) == *panel_scope
        {
            sources = self.history_sources(data.manifest_id(), view, &needed);
            for &id in plans.iter().flat_map(|(_, missing, _)| missing) {
                if priority_hits.contains_key(&id) || prefetched.contains_key(&id) {
                    continue;
                }
                if let Some(hit) = sources
                    .get(&id)
                    .and_then(|s| self.panel_cache.reusable(panel_scope, id, s))
                    && hit.heap_bytes() <= ROUND_MEMO_BYTES - retained
                {
                    retained += hit.heap_bytes();
                    prefetched.insert(id, hit);
                }
            }
        }
        let mut full = FieldSet::new();
        let mut required = FieldSet::new();
        for (id, spec) in &specs {
            let fields =
                FieldSet::from_factor(&spec.with_param_overrides(&self.eval.param_overrides)?)?;
            full = full.union(&fields);
            if !prefetched.contains_key(id) {
                required = required.union(&fields);
            }
        }
        let skipped = full.difference(&required).iter().count();
        let mut ctx = prepare_fields(
            data,
            warmup,
            &self.eval,
            required,
            &mut self.perf.engine,
            PreparePhase::Dedup,
        )?;
        let current = self.history_sources(data.manifest_id(), &ctx, &needed);
        if !prefetched.is_empty()
            && (EvalContext(&ctx).panel_cache_scope(&self.eval) != *panel_scope
                || prefetched
                    .keys()
                    .any(|id| sources.get(id) != current.get(id)))
        {
            // Re-prepare all fields on identity/scope drift.
            prefetched.clear();
            retained = 0;
            ctx = prepare_fields(
                data,
                warmup,
                &self.eval,
                full,
                &mut self.perf.engine,
                PreparePhase::Dedup,
            )?;
            sources = self.history_sources(data.manifest_id(), &ctx, &needed);
        } else {
            sources = current;
            self.perf.dedup.history_fields_skipped += skipped;
        }
        self.perf.dedup.history_prefetched += prefetched.len();
        self.perf.dedup.history_memo_peak_bytes =
            self.perf.dedup.history_memo_peak_bytes.max(retained);
        let workers = self.pool.num_threads();
        let specs = Arc::new(specs);
        // Hold Pass-2 refs per chunk; insert each LRU entry once.
        let mut inserted = HashSet::new();
        let mut last_plan = HashMap::new();
        for (index, (_, missing, _)) in plans.iter().enumerate() {
            for &id in missing {
                last_plan.insert(id, index);
            }
        }
        for (index, (panel, missing, conflicts)) in plans.into_iter().enumerate() {
            for chunk in missing.chunks(workers) {
                let mut results = HashMap::new();
                let mut chunk_panels = HashMap::new();
                let mut jobs = Vec::new();
                for &id in chunk {
                    if priority_hits.contains_key(&id)
                        || results.contains_key(&id)
                        || jobs.contains(&id)
                    {
                        continue;
                    }
                    if let Some(hit) = prefetched.get(&id).cloned().or_else(|| {
                        sources
                            .get(&id)
                            .and_then(|origin| self.panel_cache.reusable(panel_scope, id, origin))
                    }) {
                        results.insert(id, Ok(hit));
                    } else {
                        jobs.push(id);
                    }
                }
                self.perf.dedup.panels_reused += results.len();
                let start = Instant::now();
                let (view, specs, eval) = (ctx.clone(), specs.clone(), self.eval.clone());
                let (panels, stats) = self.pool.evaluate(jobs, move |id| {
                    let result = EvalContext(&view).extract_dedup_panel(&specs[&id], &eval);
                    (id, result)
                });
                self.perf.extract += start.elapsed();
                self.perf.dedup.extract_busy_sum_ms += stats.worker_busy_sum_ms;
                self.perf.dedup.extract_queue_wait_sum_ms += stats.queue_wait_sum_ms;
                self.perf.dedup.panels_recomputed += panels.len();
                results.extend(panels);
                for &id in chunk {
                    if priority_hits.contains_key(&id) || chunk_panels.contains_key(&id) {
                        continue;
                    }
                    let other = results.remove(&id).expect("scheduled panel")?;
                    if inserted.insert(id) {
                        self.perf.dedup.rank_panel_raw_bytes += other.raw_bytes() as u64;
                        self.perf.dedup.rank_panel_stored_bytes += other.heap_bytes() as u64;
                        self.panel_cache.insert(
                            panel_scope,
                            id,
                            other.clone(),
                            sources.get(&id).cloned(),
                        );
                    }
                    let bytes = other.heap_bytes();
                    // Keep until last_plan[id]; avoids unloaded-field recompute.
                    if prefetched.remove(&id).is_some() {
                        retained -= bytes;
                    }
                    if last_plan[&id] > index && bytes <= ROUND_MEMO_BYTES - retained {
                        retained += bytes;
                        priority_hits.insert(id, other);
                    } else {
                        chunk_panels.insert(id, other);
                    }
                }
                self.perf.dedup.history_memo_peak_bytes =
                    self.perf.dedup.history_memo_peak_bytes.max(retained);
                self.perf.dedup.history_chunk_peak =
                    self.perf.dedup.history_chunk_peak.max(chunk_panels.len());
                for &id in chunk {
                    let other = priority_hits.get(&id).unwrap_or_else(|| &chunk_panels[&id]);
                    let corr = self.perf.correlation(id, panel, other)?;
                    if corr >= gate.max_abs_rank_corr {
                        conflicts.push((id, corr));
                        if !gate.allow_replace {
                            self.perf.dedup.early_exits += 1;
                            break;
                        }
                    }
                }
                if !gate.allow_replace && !conflicts.is_empty() {
                    break;
                }
            }
            // Drop prefetched panels unneeded by later plans so early exits release ROUND_MEMO_BYTES.
            for &id in &missing {
                if last_plan[&id] != index {
                    continue;
                }
                if let Some(other) = prefetched.remove(&id) {
                    retained -= other.heap_bytes();
                }
                if let Some(other) = priority_hits.remove(&id)
                    && inserted.contains(&id)
                {
                    retained -= other.heap_bytes();
                }
            }
        }
        Ok(())
    }

    fn history_fingerprints(
        &mut self,
        data: &mut DataEngine,
        store: &FactorStore,
        hash: &str,
        expected: (usize, usize),
        warmup: usize,
        specs: &[(i64, FactorSpec)],
    ) -> Result<Vec<(i64, Arc<PreparedFingerprint>)>, LlmError> {
        let started = Instant::now();
        let mut cached = BTreeMap::new();
        let ids: Vec<_> = specs.iter().map(|(id, _)| *id).collect();
        self.panel_cache.prune_fingerprints();
        store.visit_accepted_fingerprints_in_study(
            self.study_id,
            hash,
            expected,
            &ids,
            |id, fp| {
                let (shared, hit) = self.panel_cache.share_fingerprint(id, fp);
                cached.insert(id, shared);
                self.perf.dedup.fingerprints_read += 1;
                self.perf.dedup.fingerprints_shared += usize::from(hit);
            },
        )?;
        self.perf.dedup.fingerprint_read_ms += elapsed_ms(started);
        let missing: Vec<_> = specs
            .iter()
            .filter(|(id, _)| !cached.contains_key(id))
            .collect();
        if !missing.is_empty() {
            let ctx = prepare_batch(
                data,
                warmup,
                &self.eval,
                missing.iter().map(|(_, spec)| spec),
                &mut self.perf.engine,
                PreparePhase::Sync,
            )?;
            let (eval, fp) = (self.eval.clone(), self.fp.clone());
            let computed = self
                .pool
                .evaluate(missing.into_iter().cloned().collect(), move |(id, spec)| {
                    EvalContext(&ctx)
                        .extract_fingerprint(&spec, &eval, &fp)
                        .map(|fp| (id, fp))
                })
                .0
                .into_iter()
                .collect::<Result<Vec<_>, _>>()?;
            let _guard = write_guard(self.write_lock);
            store.upsert_fingerprints(
                &computed
                    .iter()
                    .map(|(id, fp)| (*id, fp))
                    .collect::<Vec<_>>(),
            )?;
            drop(_guard);
            self.perf.dedup.fingerprints_computed += computed.len();
            cached.extend(
                computed
                    .into_iter()
                    .map(|(id, fp)| (id, self.panel_cache.share_fingerprint(id, fp).0)),
            );
        }
        Ok(specs
            .iter()
            .map(|(id, _)| (*id, cached.remove(id).expect("prepared fingerprint")))
            .collect())
    }

    fn sync_accepted(
        &mut self,
        data: &mut DataEngine,
        store: &FactorStore,
        expected: (usize, usize),
    ) -> Result<(), LlmError> {
        let current = store.list_accepted_expressions_in_study(self.study_id)?;
        let known: HashSet<i64> = self.accepted.iter().map(|record| record.id).collect();
        let active: HashSet<i64> = current.iter().map(|record| record.id).collect();
        if known == active {
            return Ok(());
        }
        for &removed_id in known.difference(&active) {
            self.panel_cache.invalidate_factor(removed_id);
        }
        self.accepted.retain(|record| active.contains(&record.id));
        self.fingerprints.retain(|(id, _)| active.contains(id));
        self.round_panels.retain(|id, _| active.contains(id));

        let mut added = Vec::new();
        let mut specs = Vec::new();
        let mut max_new_warmup = 0;
        for record in current {
            if known.contains(&record.id) {
                continue;
            }
            let spec = FactorSpec::parse_toml(&record.expr_toml)?;
            max_new_warmup = max_new_warmup.max(check_factor(&spec)?.warmup_days);
            specs.push((record.id, spec));
            added.push(record);
        }
        if added.is_empty() {
            return Ok(());
        }

        let loaded_warmup = self.context.as_ref().map_or(0, |(loaded, _, _)| *loaded);
        if max_new_warmup > loaded_warmup {
            self.accepted.extend(added);
            return self.prepare(data, store, max_new_warmup);
        }

        let hash = self.context.as_ref().expect("loaded context").1.clone();
        let fps = self.history_fingerprints(data, store, &hash, expected, loaded_warmup, &specs)?;
        self.accepted.extend(added);
        self.fingerprints.extend(fps);
        Ok(())
    }
}

fn save_run(
    store: &FactorStore,
    run: &MiningRunRecord,
    usage: TokenUsage,
    lock: Option<&Mutex<()>>,
) -> Result<(), LlmError> {
    let _guard = write_guard(lock);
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

#[rustfmt::skip]
fn set_status(store: &FactorStore, study_id: i64, id: i64, new_status: FactorStatus, status_note: Option<&str>) -> Result<FactorRecord, LlmError> {
    store.update_factor_status_in_study(study_id, UpdateStatusInput {
        target: &id.to_string(), new_status, status_note, name: None, description: None,
    }).map_err(Into::into)
}

fn finalize_factor_status(
    store: &FactorStore,
    study_id: i64,
    id: i64,
    new_status: FactorStatus,
    status_note: Option<&str>,
    proposed_name: Option<&str>,
) -> Result<FactorRecord, LlmError> {
    let target = id.to_string();
    if let Some(name) = proposed_name.filter(|name| validate_factor_name(name).is_ok()) {
        let names =
            std::iter::once(name.to_owned()).chain((2_usize..).map(|n| format!("{name}_{n}")));
        for name in names {
            match store.update_factor_status_in_study(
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
                result => return Ok(result?),
            }
        }
    }
    set_status(store, study_id, id, new_status, status_note)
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
        let status = "Name:\tqfactor\nVmHWM:\t  8192 kB\nVmRSS:\t  3073 kB\nThreads:\t4\n";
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
        perf.finish(&mut timing, &cache, &engine);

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
