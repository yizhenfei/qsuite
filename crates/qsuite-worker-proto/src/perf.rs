use qsuite_eval::{BatchPoolStats, FactorEvalRunTiming, PrepareStats};
use std::collections::HashMap;

pub const WORKER_REFILL_SECS: f64 = 5.0;

/// Remaining work for one active request, before the scheduler caps its reservation.
#[expect(
    clippy::float_arithmetic,
    reason = "Worker telemetry and scheduling estimate remaining work in core-seconds"
)]
pub fn estimate_remaining_core_secs(
    initial: f64,
    consumed: f64,
    progress: Option<f64>,
    parallelism: usize,
) -> f64 {
    const FULL_WEIGHT: f64 = 0.1;
    let nonnegative = |v: f64| if v.is_finite() { v.max(0.) } else { 0. };
    let initial = nonnegative(initial);
    let consumed = nonnegative(consumed);
    let Some(f) = progress.filter(|f| f.is_finite() && *f > 0.) else {
        let floor = initial.min(parallelism.max(1) as f64 * (WORKER_REFILL_SECS * 0.5));
        return (initial - consumed).max(floor);
    };
    let f = f.min(1.);
    let total = if f < FULL_WEIGHT {
        // Weight only the excess above the initial estimate by (f / FULL_WEIGHT)^2.
        // Cancel the divisor f in consumed / f before evaluating tiny fractions.
        let excess = (consumed - initial * f).max(0.);
        initial + excess * (f / FULL_WEIGHT) / FULL_WEIGHT
    } else {
        initial.max(consumed / f)
    };
    let total = if total.is_finite() { total } else { initial };
    (total * (1. - f)).max(initial.min(0.001))
}

#[test]
fn early_progress_weights_only_excess_and_meets_full_extrapolation_at_ten_percent() {
    let remaining = |consumed, f| estimate_remaining_core_secs(160., consumed, Some(f), 16);
    assert_eq!(remaining(160., f64::from_bits(1)), 160.);
    assert_eq!(remaining(4., 0.05), 152.);
    // At 5% the observed total of 3200 gets a quarter weight, giving 920 * 0.95.
    assert_eq!(remaining(160., 0.05), 874.);
    assert!((1439.999..=1440.001).contains(&remaining(160., 0.1_f64.next_down())));
    assert_eq!(remaining(160., 0.1), 1440.);
    assert_eq!(remaining(160., 0.2), 640.);
    assert_eq!(remaining(160., 1.), 0.001);
    assert_eq!(remaining(160., 1.1), 0.001);
}

#[test]
fn invalid_progress_keeps_the_overrun_floor_and_estimates_stay_finite() {
    for progress in [
        None,
        Some(0.),
        Some(-0.5),
        Some(f64::NAN),
        Some(f64::INFINITY),
    ] {
        assert_eq!(estimate_remaining_core_secs(160., 200., progress, 16), 40.);
        assert_eq!(estimate_remaining_core_secs(160., 10., progress, 16), 150.);
    }
    assert_eq!(estimate_remaining_core_secs(1., 5., None, 1), 1.);
    assert_eq!(estimate_remaining_core_secs(f64::NAN, 1., None, 1), 0.);
    assert_eq!(
        estimate_remaining_core_secs(10., f64::INFINITY, None, 1),
        10.
    );
    assert_eq!(
        estimate_remaining_core_secs(160., f64::MAX, Some(0.1), 16),
        144.
    );
}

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

pub(crate) enum PreparePhase {
    Eval,
    Dedup,
    Replacement,
    Sync,
}

impl DataEnginePerf {
    pub(crate) fn record(&mut self, phase: PreparePhase, stats: &PrepareStats) {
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
            PreparePhase::Dedup | PreparePhase::Replacement => &mut self.dedup_prepare_ms,
            PreparePhase::Sync => &mut self.sync_prepare_ms,
        };
        *ms += stats.elapsed_ms;
    }
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct CandidateTiming {
    pub candidate_index: usize,
    pub probe_window: Option<i64>,
    pub initial: FactorEvalRunTiming,
    pub flipped: Option<FactorEvalRunTiming>,
    pub probe_screen_us: u64,
    pub probe_screened_out: bool,
    pub probe_simulated: bool,
    pub panel_extract: std::time::Duration,
    pub total_ms: u64,
}

impl EvalBreakdownPerf {
    pub fn aggregate(candidates: Vec<CandidateTiming>, stats: BatchPoolStats) -> Self {
        let evaluated = candidates
            .iter()
            .filter(|c| c.probe_window.is_none())
            .count();
        let probes = candidates.len() - evaluated;
        Self::aggregate_with_probes(candidates, stats, evaluated, probes)
    }

    pub fn aggregate_with_probes(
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

impl DataEnginePerf {
    pub fn merge(&mut self, other: Self) {
        self.field_cache_mb = self.field_cache_mb.max(other.field_cache_mb);
        self.field_cache_blocks = self.field_cache_blocks.max(other.field_cache_blocks);
        self.prepare_calls += other.prepare_calls;
        self.grid_rebuilds += other.grid_rebuilds;
        self.sim_rebuilds += other.sim_rebuilds;
        self.fields_loaded.extend(other.fields_loaded);
        self.fields_reused += other.fields_reused;
        self.fields_dropped += other.fields_dropped;
        self.eval_prepare_ms += other.eval_prepare_ms;
        self.dedup_prepare_ms += other.dedup_prepare_ms;
        self.sync_prepare_ms += other.sync_prepare_ms;
        self.panel_load_ms += other.panel_load_ms;
        self.sim_build_ms += other.sim_build_ms;
    }
}
impl DedupBreakdownPerf {
    pub fn merge(&mut self, other: Self) {
        self.quality_passed += other.quality_passed;
        self.coarse_hits += other.coarse_hits;
        self.history_pairs += other.history_pairs;
        self.history_pruned += other.history_pruned;
        self.cosine_days_skipped += other.cosine_days_skipped;
        self.coarse_ms += other.coarse_ms;
        self.fingerprint_read_ms += other.fingerprint_read_ms;
        self.fingerprints_read += other.fingerprints_read;
        self.fingerprints_shared += other.fingerprints_shared;
        self.fingerprints_computed += other.fingerprints_computed;
        self.historical_fingerprints = self
            .historical_fingerprints
            .max(other.historical_fingerprints);
        self.panel_cache_hits += other.panel_cache_hits;
        self.panels_reused += other.panels_reused;
        self.history_prefetched += other.history_prefetched;
        self.history_fields_skipped += other.history_fields_skipped;
        self.rank_panel_raw_bytes += other.rank_panel_raw_bytes;
        self.rank_panel_stored_bytes += other.rank_panel_stored_bytes;
        self.dedup_panel_cache_entries = self
            .dedup_panel_cache_entries
            .max(other.dedup_panel_cache_entries);
        self.dedup_panel_cache_mb = self.dedup_panel_cache_mb.max(other.dedup_panel_cache_mb);
        self.panels_recomputed += other.panels_recomputed;
        self.history_chunk_peak = self.history_chunk_peak.max(other.history_chunk_peak);
        self.history_memo_peak_bytes = self
            .history_memo_peak_bytes
            .max(other.history_memo_peak_bytes);
        self.early_exits += other.early_exits;
        self.prepare_ms += other.prepare_ms;
        self.extract_ms += other.extract_ms;
        self.extract_busy_sum_ms += other.extract_busy_sum_ms;
        self.extract_queue_wait_sum_ms += other.extract_queue_wait_sum_ms;
        self.corr_ms += other.corr_ms;
    }
}
