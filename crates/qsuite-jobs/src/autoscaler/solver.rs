#![allow(
    clippy::float_arithmetic,
    reason = "Estimated execution times and core-seconds"
)]
use super::*;
use crate::SchedulerDemandSnapshot;
use qsuite_worker_proto::{ComputeKind, GruBackendCapability, WorkerCapabilities, WorkerTargetAbi};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DemandSource {
    #[default]
    Actual,
    Forecast,
}

fn is_zero_f64(v: &f64) -> bool {
    *v <= 0.
}

fn is_false(v: &bool) -> bool {
    !*v
}

#[derive(Clone, Debug, Serialize)]
pub struct DemandSlice {
    pub task_id: Option<i64>,
    pub kind: ComputeKind,
    pub lightgbm: bool,
    #[serde(default)]
    pub required_gru_backend: Option<GruBackendCapability>,
    #[serde(default)]
    pub required_target_abi: Option<WorkerTargetAbi>,
    pub min_memory_mb: u64,
    pub core_secs: f64,
    pub parallelism: usize,
    #[serde(default)]
    pub source: DemandSource,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stage: Option<String>,
    #[serde(default, skip_serializing_if = "is_zero_f64")]
    pub queue_wait_secs: f64,
    #[serde(default, skip_serializing_if = "is_false")]
    pub in_flight: bool,
    #[serde(skip)]
    pub host_worker_id: Option<u64>,
    #[serde(skip)]
    pub batch_id: Option<u64>,
    /// True when this slice represents a single indivisible worker request that must execute
    /// on at most one host (never splitting threads across multiple hosts).
    #[serde(skip)]
    pub single_host: bool,
    /// Per-online-worker exact admission memory (MiB) when `demand_for_batch_at` varies with
    /// worker `compute_threads` or `static_safe_limit_bytes` (aligned with `scheduler.rs:1777-1793`).
    #[serde(skip)]
    pub host_mem_mb: Vec<(u64, u64)>,
    /// For non-ordered multi-item batches dispatched as discrete chunks (`b.input.len() > 1`),
    /// models per-request chunk size, per-request memory, and exact discrete round completion
    /// without smoothing partial final rounds.
    #[serde(skip)]
    pub chunked: Option<ChunkedRequestSpec>,
    /// Lossless run-length-encoded FIFO queue of ordered items (`b.input.is_ordered()`).
    /// Consecutive items are coalesced only when `(core_secs, parallelism, min_memory_mb,
    /// host_mem_mb)` are bit-identical, preserving exact per-item heterogeneity, strict
    /// FIFO cursor dispatch, single-host execution, and exact partial final rounds at any size.
    #[serde(skip)]
    pub ordered_runs: Vec<OrderedItemRun>,
}

impl DemandSlice {
    pub(crate) fn mem_need_for_host(&self, worker_id: Option<u64>) -> u64 {
        if let Some(wid) = worker_id
            && let Some(&(_, mem)) = self.host_mem_mb.iter().find(|&&(id, _)| id == wid)
        {
            return mem;
        }
        self.min_memory_mb
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct ChunkedRequestSpec {
    pub unit_core_secs: f64,
    pub remaining_items: usize,
    pub max_chunk_items: Option<usize>,
    pub max_threads_per_request: Option<usize>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct OrderedItemRun {
    pub count: usize,
    pub core_secs: f64,
    pub parallelism: usize,
    pub min_memory_mb: u64,
    pub host_mem_mb: Vec<(u64, u64)>,
}

impl OrderedItemRun {
    pub(crate) fn mem_need_for_host(&self, worker_id: Option<u64>) -> u64 {
        if let Some(wid) = worker_id
            && let Some(&(_, mem)) = self.host_mem_mb.iter().find(|&&(id, _)| id == wid)
        {
            return mem;
        }
        self.min_memory_mb
    }

    pub(crate) fn same_shape(&self, other: &Self) -> bool {
        self.core_secs.to_bits() == other.core_secs.to_bits()
            && self.parallelism == other.parallelism
            && self.min_memory_mb == other.min_memory_mb
            && self.host_mem_mb == other.host_mem_mb
    }
}

const WORKER_WINDOW_SECS: f64 = 10.;
const MAX_CONCURRENT_REQUESTS_PER_HOST: usize = 32;

#[derive(Clone, Debug, PartialEq)]
pub struct HostRelease {
    pub threads: usize,
    pub ready_secs: f64,
    pub reserved_mem_mb: u64,
}

#[derive(Clone, Debug)]
pub struct Capacity {
    pub worker_id: Option<u64>,
    pub threads: usize,
    pub ready_secs: f64,
    pub memory_mb: u64,
    pub safe_memory_mb: u64,
    pub resident_mem_mb: u64,
    /// Cache memory reclaimable only when the host is completely idle (no active
    /// in-flight attempts, no pending replies, no unacked/cancelled leases, and only
    /// for the first admitted queued request, matching `node_budget()`).
    pub reclaimable_cache_mb: u64,
    pub memory_pressure: bool,
    pub accepts_new_queued: bool,
    pub releases: Vec<HostRelease>,
    pub capabilities: WorkerCapabilities,
}

impl Capacity {
    pub fn host(
        threads: usize,
        ready_secs: f64,
        memory_mb: u64,
        capabilities: WorkerCapabilities,
    ) -> Self {
        Self {
            worker_id: None,
            threads,
            ready_secs,
            memory_mb,
            safe_memory_mb: memory_mb,
            resident_mem_mb: 0,
            reclaimable_cache_mb: 0,
            memory_pressure: false,
            accepts_new_queued: true,
            releases: Vec::new(),
            capabilities,
        }
    }

    pub fn effective_safe_memory_mb(&self) -> u64 {
        if self.safe_memory_mb > 0 {
            self.safe_memory_mb
        } else {
            self.memory_mb
        }
    }

    pub fn immediate_threads(&self) -> usize {
        if self.ready_secs > 0. {
            0
        } else {
            let busy: usize = self.releases.iter().map(|r| r.threads).sum();
            self.threads.saturating_sub(busy)
        }
    }

    pub fn core_secs_within(&self, target: f64) -> f64 {
        if !self.accepts_new_queued {
            return 0.;
        }
        if self.ready_secs > 0. {
            return self.threads as f64 * (target - self.ready_secs).max(0.);
        }
        let immediate = self.immediate_threads() as f64 * target.max(0.);
        let released: f64 = self
            .releases
            .iter()
            .map(|r| r.threads as f64 * (target - r.ready_secs).max(0.))
            .sum();
        immediate + released
    }

    pub fn supports_capabilities(&self, w: &DemandSlice) -> bool {
        self.threads > 0
            && self.capabilities.compute_kinds.contains(&w.kind)
            && (!w.lightgbm || self.capabilities.lightgbm_available)
            && w.required_gru_backend
                .is_none_or(|req| self.capabilities.gru_backend == req)
            && w.required_target_abi
                .as_ref()
                .is_none_or(|req| &self.capabilities.target_abi == req)
    }

    pub fn supports(&self, w: &DemandSlice) -> bool {
        self.memory_mb >= w.mem_need_for_host(self.worker_id) && self.supports_capabilities(w)
    }

    pub fn hosts_in_flight(&self, w: &DemandSlice) -> bool {
        w.in_flight
            && self.threads > 0
            && self.ready_secs <= 0.
            && match w.host_worker_id {
                Some(wid) => self.worker_id == Some(wid),
                None => self.accepts_new_queued && self.supports_capabilities(w),
            }
    }
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct AutoscalerDecisionSnapshot {
    pub demand: SchedulerDemandSnapshot,
    pub demand_core_secs: f64,
    pub online_threads: usize,
    pub booting_threads: usize,
    pub reserved_threads: usize,
    pub existing_capacity_core_secs: f64,
    pub gap_core_secs: f64,
    pub gap_duration_secs: u64,
    pub target_backlog_secs: u64,
    pub boot_estimate_secs: u64,
    pub eta_secs: Option<f64>,
    pub projected_eta_secs: Option<f64>,
    pub requested_instances: usize,
    pub reason: String,
    pub scale_down_candidates: Vec<String>,
    pub pending_operations: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shadow_plan: Option<super::multi_slice::ShadowMultiSlicePlan>,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct SimMetrics {
    pub gap_core_secs: f64,
    /// Core-seconds remaining past `target_horizon` from now (ignoring past `queue_wait_secs`).
    pub forward_gap_core_secs: f64,
    /// Core-seconds of queued (`!in_flight`) slices remaining past `target_horizon`.
    pub queued_forward_gap_core_secs: f64,
    pub eta_secs: f64,
    /// Completion horizon across queued (`!in_flight`) slices only.
    pub queued_eta_secs: f64,
    pub total_tardiness_secs: f64,
    pub any_overdue: bool,
}

pub(super) fn constraint_specificity(s: &DemandSlice) -> u8 {
    u8::from(s.lightgbm)
        + u8::from(s.required_gru_backend.is_some())
        + u8::from(s.required_target_abi.is_some())
        + u8::from(s.min_memory_mb > 0)
}

pub(super) fn simulate_work(
    work: &[DemandSlice],
    pool: &[Capacity],
    base_pool_len: usize,
    target_horizon: f64,
    starvation_threshold_secs: f64,
) -> SimMetrics {
    simulate_work_inner(
        work,
        pool,
        base_pool_len,
        target_horizon,
        starvation_threshold_secs,
        true,
    )
    .0
}

#[cfg(test)]
pub(crate) fn simulate_work_step_by_step(
    work: &[DemandSlice],
    pool: &[Capacity],
    base_pool_len: usize,
    target_horizon: f64,
    starvation_threshold_secs: f64,
) -> SimMetrics {
    simulate_work_inner(
        work,
        pool,
        base_pool_len,
        target_horizon,
        starvation_threshold_secs,
        false,
    )
    .0
}

#[cfg(test)]
pub(crate) fn simulate_work_with_fast_forward_stats(
    work: &[DemandSlice],
    pool: &[Capacity],
    base_pool_len: usize,
    target_horizon: f64,
    starvation_threshold_secs: f64,
) -> (SimMetrics, usize) {
    simulate_work_inner(
        work,
        pool,
        base_pool_len,
        target_horizon,
        starvation_threshold_secs,
        true,
    )
}

/// A prefix of repeated `x = x + delta` on the uniform f64 grid between
/// adjacent powers of two. Adding the same delta moves a fixed number of
/// grid points, except for half-way ties. The first tie lands on an even
/// significand, so the second step is stable. Take just one step on a
/// stride change or exponent crossing. Stay strictly inside the lower edge
/// on subtraction, where spacing on the other side is finer.
#[derive(Clone, Copy)]
struct RoundProgress {
    start: f64,
    next: f64,
    limit: usize,
}

impl RoundProgress {
    fn new(start: f64, delta: f64) -> Self {
        const FRACTION: u64 = (1 << (f64::MANTISSA_DIGITS - 1)) - 1;
        let next = start + delta;
        let second = next + delta;
        let bits = start.to_bits();
        let stride = next.to_bits().abs_diff(bits);
        let limit = if stride == 0 {
            usize::MAX
        } else if bits & !FRACTION != second.to_bits() & !FRACTION
            || stride != second.to_bits().abs_diff(next.to_bits())
        {
            1
        } else {
            let fraction = bits & FRACTION;
            let room = if delta > 0. {
                FRACTION - fraction
            } else {
                fraction.saturating_sub(1)
            };
            usize::try_from(room / stride).unwrap_or(usize::MAX).max(1)
        };
        Self { start, next, limit }
    }

    fn after(self, rounds: usize) -> f64 {
        debug_assert!(rounds > 0 && rounds <= self.limit);
        if rounds == 1 || self.start.to_bits() == self.next.to_bits() {
            return self.next;
        }
        // No floating-point multiply-add. The stride times the number of
        // steps fits in the mantissa by construction, even across a tie.
        let bits = self.start.to_bits();
        let distance = bits.abs_diff(self.next.to_bits()) * rounds as u64;
        f64::from_bits(if self.next > self.start {
            bits + distance
        } else {
            bits - distance
        })
    }
}

/// Skip only full retirements. Every segment uses the event loop's rounded
/// clock increment and thus the same per-round debit for concurrent work.
fn advance_rounds(
    now: &mut f64,
    duration: f64,
    max_rounds: usize,
    bound: f64,
    concurrent: &mut [(f64, &mut f64)],
    retires: impl Fn(f64) -> bool,
) -> usize {
    let mut skipped = 0;
    while skipped < max_rounds {
        let clock = RoundProgress::new(*now, duration);
        let dt = clock.next - *now;
        if clock.next + 1e-9 >= bound || !retires(dt) {
            break;
        }
        let mut count = (max_rounds - skipped).min(clock.limit);
        for (rate, work) in concurrent.iter() {
            count = count.min(RoundProgress::new(**work, -(*rate * dt)).limit);
        }
        // Remaining work decreases while the clock increases. Bounding a
        // finish by segment start + final work/rate covers every prefix.
        while count > 0 {
            let end = clock.after(count);
            if end + 1e-9 < bound
                && (end + duration).is_finite()
                && concurrent.iter().all(|(rate, work)| {
                    let left = RoundProgress::new(**work, -(*rate * dt)).after(count);
                    *now + left / rate > end + 1e-12
                })
            {
                break;
            }
            count /= 2;
        }
        if count == 0 {
            break;
        }
        for (rate, work) in concurrent.iter_mut() {
            **work = RoundProgress::new(**work, -(*rate * dt)).after(count);
        }
        *now = clock.after(count);
        skipped += count;
    }
    skipped
}

fn simulate_work_inner(
    work: &[DemandSlice],
    pool: &[Capacity],
    base_pool_len: usize,
    target_horizon: f64,
    starvation_threshold_secs: f64,
    allow_fast_forward: bool,
) -> (SimMetrics, usize) {
    let active_work: Vec<&DemandSlice> = work.iter().filter(|w| w.core_secs > 0.).collect();
    if active_work.is_empty() {
        return (
            SimMetrics {
                gap_core_secs: 0.,
                forward_gap_core_secs: 0.,
                queued_forward_gap_core_secs: 0.,
                eta_secs: 0.,
                queued_eta_secs: 0.,
                total_tardiness_secs: 0.,
                any_overdue: false,
            },
            0,
        );
    }
    let n = active_work.len();
    let mut ordered_queue: Vec<std::collections::VecDeque<(usize, OrderedItemRun)>> = active_work
        .iter()
        .map(|w| {
            if !w.in_flight && !w.ordered_runs.is_empty() {
                w.ordered_runs
                    .iter()
                    .enumerate()
                    .filter(|(_, r)| r.count > 0 && r.core_secs > 0.)
                    .map(|(idx, r)| (idx, r.clone()))
                    .collect()
            } else {
                std::collections::VecDeque::new()
            }
        })
        .collect();
    let is_ordered_slice: Vec<bool> = ordered_queue.iter().map(|q| !q.is_empty()).collect();
    let mut remaining: Vec<f64> = active_work
        .iter()
        .enumerate()
        .map(|(i, w)| {
            if is_ordered_slice[i] {
                ordered_queue[i]
                    .iter()
                    .map(|(_, r)| r.count as f64 * r.core_secs)
                    .sum()
            } else {
                w.core_secs
            }
        })
        .collect();
    let wait_secs: Vec<f64> = active_work
        .iter()
        .map(|w| w.queue_wait_secs.max(0.))
        .collect();
    let deadlines: Vec<f64> = wait_secs
        .iter()
        .map(|&wait| {
            if target_horizon.is_finite() {
                (target_horizon - wait).max(0.)
            } else {
                f64::INFINITY
            }
        })
        .collect();
    let mut gap_recorded: Vec<Option<f64>> = deadlines
        .iter()
        .enumerate()
        .map(|(i, &d)| (d <= 0.).then_some(remaining[i]))
        .collect();
    let mut forward_gap_recorded: Option<(f64, f64)> =
        (target_horizon.is_finite() && target_horizon <= 0.).then(|| {
            let total = remaining.iter().sum();
            let queued = remaining
                .iter()
                .enumerate()
                .filter(|&(i, _)| !active_work[i].in_flight)
                .map(|(_, &r)| r)
                .sum();
            (total, queued)
        });
    let mut finish_time: Vec<Option<f64>> = vec![None; n];
    let compatible: Vec<Vec<usize>> = active_work
        .iter()
        .enumerate()
        .map(|(i, w)| {
            pool.iter()
                .enumerate()
                .filter_map(|(j, cap)| {
                    let ok = if w.in_flight {
                        j < base_pool_len && cap.hosts_in_flight(w)
                    } else if is_ordered_slice[i] {
                        cap.accepts_new_queued
                            && cap.supports_capabilities(w)
                            && ordered_queue[i]
                                .iter()
                                .any(|(_, r)| cap.memory_mb >= r.mem_need_for_host(cap.worker_id))
                    } else {
                        cap.accepts_new_queued && cap.supports(w)
                    };
                    ok.then_some(j)
                })
                .collect()
        })
        .collect();
    let mut order: Vec<usize> = (0..n).collect();
    order.sort_by(|&a, &b| {
        active_work[b]
            .in_flight
            .cmp(&active_work[a].in_flight)
            .then_with(|| compatible[a].len().cmp(&compatible[b].len()))
            .then_with(|| {
                constraint_specificity(active_work[b]).cmp(&constraint_specificity(active_work[a]))
            })
            .then_with(|| deadlines[a].total_cmp(&deadlines[b]))
            .then_with(|| {
                active_work[a]
                    .batch_id
                    .unwrap_or(u64::MAX)
                    .cmp(&active_work[b].batch_id.unwrap_or(u64::MAX))
            })
            .then_with(|| {
                (remaining[b] / active_work[b].parallelism.max(1) as f64)
                    .total_cmp(&(remaining[a] / active_work[a].parallelism.max(1) as f64))
            })
    });

    // Per non-chunked slice: list of `(host_idx, held_threads, held_reqs)` currently running.
    let mut running_on: Vec<Vec<(usize, usize, usize)>> = vec![Vec::new(); n];
    // Per ordered/chunked slice: discrete in-flight chunks + remaining unassigned item count.
    #[derive(Clone, Copy)]
    struct ActiveChunk {
        host: usize,
        threads: usize,
        item_par: usize,
        orig_run_idx: Option<usize>,
        items: usize,
        mem_mb: u64,
        unit_core_secs: f64,
        rem_core_secs: f64,
    }
    let mut active_chunks: Vec<Vec<ActiveChunk>> = vec![Vec::new(); n];
    let mut fast_forward_rounds = 0usize;
    let mut unassigned_items: Vec<usize> = active_work
        .iter()
        .enumerate()
        .map(|(i, w)| {
            if is_ordered_slice[i] {
                0
            } else {
                w.chunked
                    .as_ref()
                    .filter(|c| c.unit_core_secs > 0. && c.remaining_items > 0)
                    .map_or(0, |c| c.remaining_items)
            }
        })
        .collect();
    let mut now = 0.;
    while remaining.iter().any(|&r| r > 0.) {
        for i in 0..n {
            if gap_recorded[i].is_none() && now + 1e-9 >= deadlines[i] {
                gap_recorded[i] = Some(remaining[i]);
            }
        }
        if forward_gap_recorded.is_none()
            && target_horizon.is_finite()
            && now + 1e-9 >= target_horizon
        {
            let total = remaining.iter().sum();
            let queued = remaining
                .iter()
                .enumerate()
                .filter(|&(i, _)| !active_work[i].in_flight)
                .map(|(_, &r)| r)
                .sum();
            forward_gap_recorded = Some((total, queued));
        }
        let mut next_non_chunk = f64::INFINITY;
        let mut has_future_node = false;
        let mut free_threads = vec![0usize; pool.len()];
        let mut free_mem = vec![0u64; pool.len()];
        let mut host_active_inflight = vec![0usize; pool.len()];
        for (j, cap) in pool.iter().enumerate() {
            if cap.ready_secs > now + 1e-12 {
                has_future_node = true;
                next_non_chunk = next_non_chunk.min(cap.ready_secs);
            } else {
                let mut busy_release_threads = 0usize;
                let mut busy_release_mem = 0u64;
                let mut active_releases = 0usize;
                for rel in &cap.releases {
                    if rel.ready_secs > now + 1e-12 {
                        has_future_node = true;
                        next_non_chunk = next_non_chunk.min(rel.ready_secs);
                        busy_release_threads = busy_release_threads.saturating_add(rel.threads);
                        busy_release_mem = busy_release_mem.saturating_add(rel.reserved_mem_mb);
                        active_releases += 1;
                    }
                }
                free_threads[j] = cap.threads.saturating_sub(busy_release_threads);
                free_mem[j] = cap
                    .effective_safe_memory_mb()
                    .saturating_sub(cap.resident_mem_mb)
                    .saturating_sub(busy_release_mem);
                host_active_inflight[j] = active_releases;
            }
        }
        let mut rates = vec![0.; n];
        // Phase 1: lock every still-running host-pinned in-flight slice, every previously
        // admitted non-chunked slice, and every in-flight chunk of ordered/chunked slices.
        for &i in &order {
            if remaining[i] <= 0. {
                running_on[i].clear();
                active_chunks[i].clear();
                continue;
            }
            if active_work[i].in_flight && active_work[i].host_worker_id.is_some() {
                if let Some(&j) = compatible[i].first() {
                    let mem_need = active_work[i].mem_need_for_host(pool[j].worker_id);
                    free_mem[j] = free_mem[j].saturating_sub(mem_need);
                    host_active_inflight[j] += 1;
                    let take = free_threads[j].min(active_work[i].parallelism.max(1));
                    free_threads[j] -= take;
                    rates[i] += take as f64;
                }
            } else if !active_chunks[i].is_empty() {
                for c in &active_chunks[i] {
                    let take = free_threads[c.host].min(c.threads);
                    free_threads[c.host] -= take;
                    free_mem[c.host] = free_mem[c.host].saturating_sub(c.mem_mb);
                    host_active_inflight[c.host] += 1;
                    rates[i] += take as f64;
                }
            } else if !running_on[i].is_empty() {
                for &(j, held_threads, held_reqs) in &running_on[i] {
                    let take = free_threads[j].min(held_threads);
                    free_threads[j] -= take;
                    let mem_need = active_work[i].mem_need_for_host(pool[j].worker_id);
                    free_mem[j] =
                        free_mem[j].saturating_sub(mem_need.saturating_mul(held_reqs as u64));
                    host_active_inflight[j] += held_reqs;
                    rates[i] += take as f64;
                }
            }
        }
        // Phase 2: fixed-point admission loop matching repeated `ComputeScheduler::allocate()`
        // calls at time `now`, including starvation host reservations (`starvation_threshold`),
        // `Node::gap()` memory_pressure / 32-request cap, strict FIFO ordered cursor dispatch,
        // single-host request binding, and per-request memory accounting for chunked batches.
        loop {
            let mut active_batch_ids: HashSet<u64> = HashSet::new();
            for i in 0..n {
                if remaining[i] > 0.
                    && (active_work[i].in_flight
                        || !running_on[i].is_empty()
                        || !active_chunks[i].is_empty())
                    && let Some(bid) = active_work[i].batch_id
                {
                    active_batch_ids.insert(bid);
                }
            }
            let mut starving: Vec<(f64, usize)> = (0..n)
                .filter(|&i| {
                    remaining[i] > 0.
                        && !active_work[i].in_flight
                        && active_work[i].source == DemandSource::Actual
                        && running_on[i].is_empty()
                        && active_chunks[i].is_empty()
                        && !active_work[i]
                            .batch_id
                            .is_some_and(|bid| active_batch_ids.contains(&bid))
                        && wait_secs[i] + now + 1e-9 >= starvation_threshold_secs
                })
                .map(|i| (wait_secs[i] + now, i))
                .collect();
            starving.sort_by(|a, b| {
                b.0.total_cmp(&a.0)
                    .then_with(|| {
                        active_work[a.1]
                            .batch_id
                            .unwrap_or(u64::MAX)
                            .cmp(&active_work[b.1].batch_id.unwrap_or(u64::MAX))
                    })
                    .then_with(|| a.1.cmp(&b.1))
            });
            let mut reserved_batches: HashSet<u64> = HashSet::new();
            let mut reserved_for_starving: Vec<Option<(usize, Option<u64>)>> =
                vec![None; pool.len()];
            for (_, i) in starving {
                if let Some(bid) = active_work[i].batch_id
                    && !reserved_batches.insert(bid)
                {
                    continue;
                }
                let candidate = compatible[i]
                    .iter()
                    .copied()
                    .filter(|&j| {
                        if pool[j].ready_secs > now + 1e-12 || reserved_for_starving[j].is_none() {
                            if pool[j].ready_secs > now + 1e-12 {
                                return false;
                            }
                        } else {
                            return false;
                        }
                        if is_ordered_slice[i] {
                            ordered_queue[i].front().is_some_and(|(_, head)| {
                                pool[j].memory_mb >= head.mem_need_for_host(pool[j].worker_id)
                            })
                        } else {
                            true
                        }
                    })
                    .min_by_key(|&j| {
                        let mem_need = if is_ordered_slice[i] {
                            ordered_queue[i]
                                .front()
                                .map_or(0, |(_, head)| head.mem_need_for_host(pool[j].worker_id))
                        } else {
                            active_work[i].mem_need_for_host(pool[j].worker_id)
                        };
                        let avail_mem =
                            if host_active_inflight[j] == 0 && pool[j].reclaimable_cache_mb > 0 {
                                pool[j].effective_safe_memory_mb().saturating_sub(
                                    pool[j]
                                        .resident_mem_mb
                                        .saturating_sub(pool[j].reclaimable_cache_mb),
                                )
                            } else {
                                free_mem[j]
                            };
                        let pressured = pool[j].memory_pressure && host_active_inflight[j] > 0;
                        let at_cap = host_active_inflight[j] >= MAX_CONCURRENT_REQUESTS_PER_HOST;
                        let now_fits = free_threads[j] > 0
                            && !pressured
                            && !at_cap
                            && (mem_need == 0 || avail_mem >= mem_need);
                        (!now_fits, free_threads[j] == 0, j)
                    });
                if let Some(j) = candidate {
                    reserved_for_starving[j] = Some((i, active_work[i].batch_id));
                }
            }

            let mut progressed = false;
            for &i in &order {
                if remaining[i] <= 0. {
                    continue;
                }
                if active_work[i].in_flight && active_work[i].host_worker_id.is_some() {
                    continue;
                }
                let host_allowed = |j: usize| -> bool {
                    if pool[j].ready_secs > now + 1e-12 {
                        return false;
                    }
                    if !active_work[i].in_flight
                        && let Some((owner_idx, owner_bid)) = reserved_for_starving[j]
                    {
                        let same_owner = owner_idx == i
                            || (owner_bid.is_some() && owner_bid == active_work[i].batch_id);
                        if !same_owner {
                            return false;
                        }
                    }
                    true
                };
                if is_ordered_slice[i] {
                    // Strict FIFO ordered cursor dispatch (`ComputeScheduler::next()`):
                    // always dispatch from `ordered_queue[i].front()`, never skip behind a
                    // blocked head item, and bind each item to a single EFT-best host.
                    let was_unadmitted = active_chunks[i].is_empty();
                    let mut admitted_any = false;
                    while let Some(&(orig_idx, ref head)) = ordered_queue[i].front() {
                        let item_par = head.parallelism.max(1);
                        let best_host = compatible[i]
                            .iter()
                            .copied()
                            .filter(|&j| {
                                if !host_allowed(j)
                                    || free_threads[j] == 0
                                    || host_active_inflight[j] >= MAX_CONCURRENT_REQUESTS_PER_HOST
                                {
                                    return false;
                                }
                                if pool[j].memory_pressure && host_active_inflight[j] > 0 {
                                    return false;
                                }
                                let mem_need = head.mem_need_for_host(pool[j].worker_id);
                                if mem_need > pool[j].memory_mb {
                                    return false;
                                }
                                let avail_mem = if host_active_inflight[j] == 0
                                    && pool[j].reclaimable_cache_mb > 0
                                {
                                    pool[j].effective_safe_memory_mb().saturating_sub(
                                        pool[j]
                                            .resident_mem_mb
                                            .saturating_sub(pool[j].reclaimable_cache_mb),
                                    )
                                } else {
                                    free_mem[j]
                                };
                                mem_need == 0 || avail_mem >= mem_need
                            })
                            .max_by_key(|&j| (free_threads[j].min(item_par), std::cmp::Reverse(j)));
                        let Some(j) = best_host else {
                            break;
                        };
                        let mem_need = head.mem_need_for_host(pool[j].worker_id);
                        let take = free_threads[j].min(item_par);
                        let item_core_secs = head.core_secs;
                        free_threads[j] -= take;
                        free_mem[j] = free_mem[j].saturating_sub(mem_need);
                        host_active_inflight[j] += 1;
                        active_chunks[i].push(ActiveChunk {
                            host: j,
                            threads: take,
                            item_par,
                            orig_run_idx: Some(orig_idx),
                            items: 1,
                            mem_mb: mem_need,
                            unit_core_secs: item_core_secs,
                            rem_core_secs: item_core_secs,
                        });
                        rates[i] += take as f64;
                        admitted_any = true;
                        let (_, head_mut) = ordered_queue[i].front_mut().unwrap();
                        head_mut.count -= 1;
                        if head_mut.count == 0 {
                            ordered_queue[i].pop_front();
                        }
                    }
                    if admitted_any {
                        progressed = true;
                        if was_unadmitted {
                            break;
                        }
                    }
                } else if let Some(spec) = active_work[i]
                    .chunked
                    .as_ref()
                    .filter(|c| c.unit_core_secs > 0. && c.remaining_items > 0)
                {
                    if unassigned_items[i] == 0 {
                        continue;
                    }
                    let held_total: usize = active_chunks[i].iter().map(|c| c.threads).sum();
                    let mut limit = active_work[i].parallelism.max(1).saturating_sub(held_total);
                    if limit == 0 {
                        continue;
                    }
                    let was_unadmitted = active_chunks[i].is_empty();
                    let mut admitted_any = false;
                    for &j in &compatible[i] {
                        if !host_allowed(j) || free_threads[j] == 0 {
                            continue;
                        }
                        let mem_need = active_work[i].mem_need_for_host(pool[j].worker_id);
                        let gap = pool[j].threads as f64 * WORKER_WINDOW_SECS;
                        let max_items = ((gap / spec.unit_core_secs).floor() as usize)
                            .max(1)
                            .min(spec.max_chunk_items.unwrap_or(usize::MAX));
                        while unassigned_items[i] > 0 && limit > 0 && free_threads[j] > 0 {
                            if host_active_inflight[j] >= MAX_CONCURRENT_REQUESTS_PER_HOST {
                                break;
                            }
                            if !active_work[i].in_flight {
                                if pool[j].memory_pressure && host_active_inflight[j] > 0 {
                                    break;
                                }
                                let avail_mem = if host_active_inflight[j] == 0
                                    && pool[j].reclaimable_cache_mb > 0
                                {
                                    pool[j].effective_safe_memory_mb().saturating_sub(
                                        pool[j]
                                            .resident_mem_mb
                                            .saturating_sub(pool[j].reclaimable_cache_mb),
                                    )
                                } else {
                                    free_mem[j]
                                };
                                if mem_need > 0 && avail_mem < mem_need {
                                    break;
                                }
                            }
                            let chunk_items = max_items.min(unassigned_items[i]);
                            let max_req_threads = spec
                                .max_threads_per_request
                                .unwrap_or(chunk_items)
                                .min(pool[j].threads)
                                .min(active_work[i].parallelism.max(1))
                                .max(1);
                            let take = free_threads[j].min(limit).min(max_req_threads);
                            unassigned_items[i] -= chunk_items;
                            free_threads[j] -= take;
                            free_mem[j] = free_mem[j].saturating_sub(mem_need);
                            host_active_inflight[j] += 1;
                            active_chunks[i].push(ActiveChunk {
                                host: j,
                                threads: take,
                                item_par: max_req_threads,
                                orig_run_idx: None,
                                items: chunk_items,
                                mem_mb: mem_need,
                                unit_core_secs: spec.unit_core_secs,
                                rem_core_secs: chunk_items as f64 * spec.unit_core_secs,
                            });
                            limit -= take;
                            rates[i] += take as f64;
                            admitted_any = true;
                        }
                        if limit == 0 || unassigned_items[i] == 0 {
                            break;
                        }
                    }
                    if admitted_any {
                        progressed = true;
                        if was_unadmitted {
                            break;
                        }
                    }
                } else if active_work[i].single_host {
                    // Single indivisible worker request: executes on ONE host only,
                    // never splitting threads across multiple hosts (scheduler.rs:2590-2591).
                    if !running_on[i].is_empty() {
                        continue;
                    }
                    let limit = active_work[i].parallelism.max(1);
                    let best_host = compatible[i]
                        .iter()
                        .copied()
                        .filter(|&j| {
                            if !host_allowed(j)
                                || free_threads[j] == 0
                                || host_active_inflight[j] >= MAX_CONCURRENT_REQUESTS_PER_HOST
                            {
                                return false;
                            }
                            if !active_work[i].in_flight {
                                if pool[j].memory_pressure && host_active_inflight[j] > 0 {
                                    return false;
                                }
                                let mem_need = active_work[i].mem_need_for_host(pool[j].worker_id);
                                let avail_mem = if host_active_inflight[j] == 0
                                    && pool[j].reclaimable_cache_mb > 0
                                {
                                    pool[j].effective_safe_memory_mb().saturating_sub(
                                        pool[j]
                                            .resident_mem_mb
                                            .saturating_sub(pool[j].reclaimable_cache_mb),
                                    )
                                } else {
                                    free_mem[j]
                                };
                                if mem_need > 0 && avail_mem < mem_need {
                                    return false;
                                }
                            }
                            true
                        })
                        .max_by_key(|&j| (free_threads[j].min(limit), std::cmp::Reverse(j)));
                    if let Some(j) = best_host {
                        let mem_need = active_work[i].mem_need_for_host(pool[j].worker_id);
                        let take = free_threads[j].min(limit);
                        free_threads[j] -= take;
                        free_mem[j] = free_mem[j].saturating_sub(mem_need);
                        host_active_inflight[j] += 1;
                        running_on[i].push((j, take, 1));
                        rates[i] += take as f64;
                        progressed = true;
                        break;
                    }
                } else {
                    let held_total: usize = running_on[i].iter().map(|&(_, t, _)| t).sum();
                    let mut limit = active_work[i].parallelism.max(1).saturating_sub(held_total);
                    if limit == 0 {
                        continue;
                    }
                    let was_unadmitted = running_on[i].is_empty();
                    let mut admitted_any = false;
                    for &j in &compatible[i] {
                        if !host_allowed(j) || free_threads[j] == 0 {
                            continue;
                        }
                        let already_on_host = running_on[i].iter().any(|&(hj, _, _)| hj == j);
                        let mem_need = active_work[i].mem_need_for_host(pool[j].worker_id);
                        if !active_work[i].in_flight {
                            if pool[j].memory_pressure && host_active_inflight[j] > 0 {
                                continue;
                            }
                            if !already_on_host {
                                if host_active_inflight[j] >= MAX_CONCURRENT_REQUESTS_PER_HOST {
                                    continue;
                                }
                                let avail_mem = if host_active_inflight[j] == 0
                                    && pool[j].reclaimable_cache_mb > 0
                                {
                                    pool[j].effective_safe_memory_mb().saturating_sub(
                                        pool[j]
                                            .resident_mem_mb
                                            .saturating_sub(pool[j].reclaimable_cache_mb),
                                    )
                                } else {
                                    free_mem[j]
                                };
                                if mem_need > 0 && avail_mem < mem_need {
                                    continue;
                                }
                            }
                        }
                        let take = free_threads[j].min(limit);
                        free_threads[j] -= take;
                        if let Some((_, held_t, _)) =
                            running_on[i].iter_mut().find(|(hj, _, _)| *hj == j)
                        {
                            *held_t += take;
                        } else {
                            running_on[i].push((j, take, 1));
                            free_mem[j] = free_mem[j].saturating_sub(mem_need);
                            host_active_inflight[j] += 1;
                        }
                        limit -= take;
                        rates[i] += take as f64;
                        admitted_any = true;
                        if limit == 0 {
                            break;
                        }
                    }
                    if admitted_any {
                        progressed = true;
                        if was_unadmitted {
                            break;
                        }
                    }
                }
            }
            if !progressed {
                break;
            }
        }
        let mut any_running = false;
        let mut next_chunk = f64::INFINITY;
        let mut active_chunked_slices: Vec<usize> = Vec::new();
        for i in 0..n {
            if !active_chunks[i].is_empty() {
                any_running = true;
                active_chunked_slices.push(i);
                for c in &active_chunks[i] {
                    next_chunk = next_chunk.min(now + c.rem_core_secs / c.threads.max(1) as f64);
                }
            } else if rates[i] > 0. {
                any_running = true;
            }
        }
        if !any_running && !has_future_node {
            break;
        }
        for i in 0..n {
            if remaining[i] > 0.
                && gap_recorded[i].is_none()
                && deadlines[i].is_finite()
                && deadlines[i] > now + 1e-9
            {
                next_non_chunk = next_non_chunk.min(deadlines[i]);
            }
        }
        if forward_gap_recorded.is_none()
            && target_horizon.is_finite()
            && target_horizon > now + 1e-9
        {
            next_non_chunk = next_non_chunk.min(target_horizon);
        }
        // Full-round fast-forward applies only when one ordered/chunked
        // slice repeats bit-identical full rounds (including original request parallelism cap
        // and full per-host shape), leaves >= 1 item in the current ordered run whenever a
        // subsequent heterogeneous run follows, has no other slice able to contend for freed
        // capacity on any active host (even if already partially running), and stops before
        // any external/deadline/target-horizon/starvation event.
        if allow_fast_forward
            && active_chunked_slices.len() == 1
            && next_chunk + 1e-9 < next_non_chunk
        {
            let ci = active_chunked_slices[0];
            // Repeat the earliest finish, including the original division.
            // Even unequal ratios may retire together, which is checked
            // against the actual rounded dt at each segment below.
            let duration = active_chunks[ci]
                .iter()
                .map(|c| c.rem_core_secs / c.threads.max(1) as f64)
                .fold(f64::INFINITY, f64::min);
            let contending_queued = (0..n).any(|m| {
                if m == ci
                    || remaining[m] <= 0.
                    || (active_work[m].in_flight && active_work[m].host_worker_id.is_some())
                {
                    return false;
                }
                if !active_chunks[ci]
                    .iter()
                    .any(|c| compatible[m].contains(&c.host))
                {
                    return false;
                }
                if active_work[m].single_host {
                    running_on[m].is_empty()
                } else {
                    let held_threads: usize =
                        running_on[m].iter().map(|&(_, t, _)| t).sum::<usize>()
                            + active_chunks[m].iter().map(|c| c.threads).sum::<usize>();
                    held_threads < active_work[m].parallelism.max(1)
                        || is_ordered_slice[m]
                        || unassigned_items[m] > 0
                }
            });
            let all_full = active_chunks[ci].iter().all(|c| {
                c.unit_core_secs > 0.
                    && c.rem_core_secs.to_bits() == (c.items as f64 * c.unit_core_secs).to_bits()
            });
            if !contending_queued && all_full {
                let round_items: usize = active_chunks[ci].iter().map(|c| c.items).sum();
                let available_identical_items = if is_ordered_slice[ci] {
                    ordered_queue[ci]
                        .front()
                        .filter(|(_, head)| {
                            let head_par = head.parallelism.max(1);
                            active_chunks[ci].iter().all(|c| {
                                c.items == 1
                                    && c.item_par == head_par
                                    && c.mem_mb == head.mem_need_for_host(pool[c.host].worker_id)
                                    && c.orig_run_idx.is_some_and(|orig_idx| {
                                        active_work[ci].ordered_runs[orig_idx].same_shape(head)
                                    })
                            })
                        })
                        .map_or(0, |(_, head)| head.count)
                } else {
                    unassigned_items[ci]
                };
                if round_items > 0 && available_identical_items >= round_items {
                    let mut bound = next_non_chunk;
                    for i in 0..n {
                        if remaining[i] > 0.
                            && !active_work[i].in_flight
                            && active_work[i].source == DemandSource::Actual
                            && running_on[i].is_empty()
                            && active_chunks[i].is_empty()
                            && wait_secs[i] + now + 1e-9 < starvation_threshold_secs
                        {
                            bound = bound.min(starvation_threshold_secs - wait_secs[i]);
                        }
                    }
                    let max_by_items = if is_ordered_slice[ci] && ordered_queue[ci].len() > 1 {
                        available_identical_items.saturating_sub(1) / round_items
                    } else {
                        available_identical_items / round_items
                    };
                    let mut concurrent: Vec<_> = remaining
                        .iter_mut()
                        .enumerate()
                        .filter(|(i, _)| *i != ci && rates[*i] > 0.)
                        .map(|(i, r)| (rates[i], r))
                        .collect();
                    let extra_rounds = advance_rounds(
                        &mut now,
                        duration,
                        max_by_items,
                        bound,
                        &mut concurrent,
                        |dt| {
                            active_chunks[ci]
                                .iter()
                                .all(|c| c.rem_core_secs - c.threads as f64 * dt <= 1e-9)
                        },
                    );
                    if extra_rounds > 0 {
                        let consumed = extra_rounds * round_items;
                        if is_ordered_slice[ci] {
                            let (_, head_mut) = ordered_queue[ci].front_mut().unwrap();
                            head_mut.count -= consumed;
                            if head_mut.count == 0 {
                                ordered_queue[ci].pop_front();
                            }
                        } else {
                            unassigned_items[ci] -= consumed;
                        }
                        fast_forward_rounds += extra_rounds;
                        next_chunk = now + duration;
                    }
                }
            }
        }
        // Re-evaluate finishes from the exact state, as at every ordinary event.
        for i in 0..n {
            if active_chunks[i].is_empty() && rates[i] > 0. {
                next_non_chunk = next_non_chunk.min(now + remaining[i] / rates[i]);
            }
        }
        let next = next_non_chunk.min(next_chunk);
        if !next.is_finite() {
            break;
        }
        // At very large clocks a sub-ULP residual may round its finish
        // back to now. If nothing can retire, another event would repeat
        // this state forever. Leave the work unfinished, as for a blocked pool.
        let stalled = next <= now
            && next_non_chunk > now + 1e-12
            && !active_chunks
                .iter()
                .flatten()
                .any(|c| c.rem_core_secs <= 1e-9);
        let dt = (next - now).max(0.);
        for i in 0..n {
            if is_ordered_slice[i] {
                if !active_chunks[i].is_empty() {
                    for c in &mut active_chunks[i] {
                        c.rem_core_secs = (c.rem_core_secs - c.threads as f64 * dt).max(0.);
                    }
                    active_chunks[i].retain(|c| c.rem_core_secs > 1e-9);
                    let in_flight_rem: f64 = active_chunks[i].iter().map(|c| c.rem_core_secs).sum();
                    if ordered_queue[i].is_empty() && active_chunks[i].is_empty() {
                        remaining[i] = 0.;
                        finish_time[i] = Some(next);
                        if gap_recorded[i].is_none() && next <= deadlines[i] + 1e-9 {
                            gap_recorded[i] = Some(0.);
                        }
                    } else {
                        let queued_rem: f64 = ordered_queue[i]
                            .iter()
                            .map(|(_, r)| r.count as f64 * r.core_secs)
                            .sum();
                        remaining[i] = queued_rem + in_flight_rem;
                    }
                }
            } else if let Some(spec) = active_work[i]
                .chunked
                .as_ref()
                .filter(|c| c.unit_core_secs > 0. && c.remaining_items > 0)
            {
                if !active_chunks[i].is_empty() {
                    for c in &mut active_chunks[i] {
                        c.rem_core_secs = (c.rem_core_secs - c.threads as f64 * dt).max(0.);
                    }
                    active_chunks[i].retain(|c| c.rem_core_secs > 1e-9);
                    let in_flight_rem: f64 = active_chunks[i].iter().map(|c| c.rem_core_secs).sum();
                    if unassigned_items[i] == 0 && active_chunks[i].is_empty() {
                        remaining[i] = 0.;
                        finish_time[i] = Some(next);
                        if gap_recorded[i].is_none() && next <= deadlines[i] + 1e-9 {
                            gap_recorded[i] = Some(0.);
                        }
                    } else {
                        remaining[i] =
                            unassigned_items[i] as f64 * spec.unit_core_secs + in_flight_rem;
                    }
                }
            } else {
                let rate = rates[i];
                if rate > 0. {
                    if now + remaining[i] / rate <= next + 1e-12 {
                        remaining[i] = 0.;
                        running_on[i].clear();
                        finish_time[i] = Some(next);
                        if gap_recorded[i].is_none() && next <= deadlines[i] + 1e-9 {
                            gap_recorded[i] = Some(0.);
                        }
                    } else {
                        remaining[i] = (remaining[i] - rate * dt).max(0.);
                    }
                }
            }
        }
        if stalled {
            // Recompute the outstanding queue and active work above even
            // if the immediately preceding event skipped whole rounds.
            break;
        }
        now = next;
    }

    let mut gap_core_secs = 0.;
    let mut total_tardiness_secs = 0.;
    let mut eta_secs = 0.0_f64;
    let mut queued_eta_secs = 0.0_f64;
    let mut all_finished = true;
    let mut all_queued_finished = true;
    for i in 0..n {
        let gap_i = gap_recorded[i].unwrap_or(remaining[i]);
        gap_core_secs += gap_i;
        let is_queued = !active_work[i].in_flight;
        if let Some(ft) = finish_time[i] {
            eta_secs = eta_secs.max(ft);
            if is_queued {
                queued_eta_secs = queued_eta_secs.max(ft);
            }
            if target_horizon.is_finite() {
                total_tardiness_secs += (wait_secs[i] + ft - target_horizon).max(0.);
            }
        } else {
            all_finished = false;
            if is_queued {
                all_queued_finished = false;
            }
        }
    }
    if !all_finished {
        eta_secs = f64::INFINITY;
    }
    if !all_queued_finished {
        queued_eta_secs = f64::INFINITY;
    }
    let (forward_gap_core_secs, queued_forward_gap_core_secs) = forward_gap_recorded
        .unwrap_or_else(|| {
            let total = remaining.iter().sum();
            let queued = remaining
                .iter()
                .enumerate()
                .filter(|&(i, _)| !active_work[i].in_flight)
                .map(|(_, &r)| r)
                .sum();
            (total, queued)
        });
    let any_overdue = gap_core_secs > 1e-8
        || forward_gap_core_secs > 1e-8
        || total_tardiness_secs > 1e-8
        || !eta_secs.is_finite()
        || (target_horizon.is_finite() && eta_secs > target_horizon + 1e-8);
    (
        SimMetrics {
            gap_core_secs,
            forward_gap_core_secs,
            queued_forward_gap_core_secs,
            eta_secs,
            queued_eta_secs,
            total_tardiness_secs,
            any_overdue,
        },
        fast_forward_rounds,
    )
}

pub(super) fn fits(demand: &SchedulerDemandSnapshot, pool: &[Capacity], target: u64) -> bool {
    !simulate_work(
        &demand.work,
        pool,
        pool.len(),
        target as f64,
        demand.effective_starvation_threshold_secs(),
    )
    .any_overdue
}

pub(super) fn retained(
    d: &SchedulerDemandSnapshot,
    pool: &[Capacity],
    groups: &[std::ops::Range<usize>],
    target: u64,
) -> Vec<bool> {
    let Some(first) = groups.first() else {
        return vec![];
    };
    let fixed = &pool[..first.start];
    if fits(d, fixed, target) {
        return vec![false; groups.len()];
    }
    if !fits(d, pool, target) {
        return vec![true; groups.len()];
    }
    let capacity = |nodes: &[Capacity]| -> f64 {
        nodes
            .iter()
            .map(|n| n.core_secs_within(target as f64))
            .sum()
    };
    let needed = d.scalable_core_secs() - capacity(fixed);
    let contributions: Vec<_> = groups.iter().map(|g| capacity(&pool[g.clone()])).collect();
    let mut largest = contributions.clone();
    largest.sort_by(|a, b| b.total_cmp(a));
    let mut upper = 0.;
    let mut trial = fixed.to_vec();
    for size in 1..groups.len() {
        upper += largest[size - 1];
        if upper + 1e-8 < needed {
            continue;
        }
        let mut selected: Vec<_> = (0..size).collect();
        loop {
            if selected.iter().map(|&i| contributions[i]).sum::<f64>() + 1e-8 >= needed {
                trial.truncate(fixed.len());
                for &i in &selected {
                    trial.extend_from_slice(&pool[groups[i].clone()]);
                }
                if fits(d, &trial, target) {
                    let mut keep = vec![false; groups.len()];
                    for i in selected {
                        keep[i] = true;
                    }
                    return keep;
                }
            }
            let Some(pos) = (0..size)
                .rev()
                .find(|&i| selected[i] < groups.len() - size + i)
            else {
                break;
            };
            let next = selected[pos] + 1;
            for (offset, value) in selected[pos..].iter_mut().enumerate() {
                *value = next + offset;
            }
        }
    }
    vec![true; groups.len()]
}

#[derive(Default)]
pub struct ScalingPolicy {
    pub(super) gap_since: Option<Instant>,
    pub(super) non_scalable_since: Option<Instant>,
    pub(super) idle_since: HashMap<String, Instant>,
}

impl ScalingPolicy {
    pub fn idle_expired(&mut self, id: &str, idle: bool, now: Instant, delay: u64) -> bool {
        if !idle {
            self.idle_since.remove(id);
            return false;
        }
        now.saturating_duration_since(*self.idle_since.entry(id.to_owned()).or_insert(now))
            .as_secs()
            >= delay
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Active multi-slice planning inputs"
    )]
    pub fn decide_multi_slice(
        &mut self,
        now: Instant,
        settings: &AutoscalerRuntimeSettings,
        demand: SchedulerDemandSnapshot,
        pool: &[Capacity],
        specs: &[VerifiedInstanceSpec],
        disabled_specs: Vec<DisabledInstanceSpec>,
        managed: usize,
    ) -> (AutoscalerDecisionSnapshot, Vec<SpecLaunchPlan>) {
        let active_cloud_instances = managed.min(pool.len());
        self.decide_with_specs(
            now,
            settings,
            demand,
            pool,
            specs,
            disabled_specs,
            None,
            managed,
            active_cloud_instances,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Cluster tick distinguishes total quota from active/booting pool capacity"
    )]
    pub(super) fn decide_multi_slice_for_cluster(
        &mut self,
        now: Instant,
        settings: &AutoscalerRuntimeSettings,
        demand: SchedulerDemandSnapshot,
        pool: &[Capacity],
        specs: &[VerifiedInstanceSpec],
        disabled_specs: Vec<DisabledInstanceSpec>,
        managed: usize,
        active_cloud_instances: usize,
    ) -> (AutoscalerDecisionSnapshot, Vec<SpecLaunchPlan>) {
        self.decide_with_specs(
            now,
            settings,
            demand,
            pool,
            specs,
            disabled_specs,
            None,
            managed,
            active_cloud_instances,
        )
    }

    pub fn decide(
        &mut self,
        now: Instant,
        settings: &AutoscalerRuntimeSettings,
        demand: SchedulerDemandSnapshot,
        pool: &[Capacity],
        candidate: &Capacity,
        managed: usize,
    ) -> AutoscalerDecisionSnapshot {
        let single_spec = (candidate.threads > 0).then(|| VerifiedInstanceSpec {
            instance_type: "candidate".into(),
            vcpus: candidate.threads,
            safe_memory_mb: candidate.memory_mb,
            capabilities: candidate.capabilities.clone(),
        });
        let specs = single_spec.as_slice();
        let active_cloud_instances = managed.min(pool.len());
        self.decide_with_specs(
            now,
            settings,
            demand,
            pool,
            specs,
            Vec::new(),
            Some(candidate.ready_secs),
            managed,
            active_cloud_instances,
        )
        .0
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Internal multi-slice solver entry"
    )]
    fn decide_with_specs(
        &mut self,
        now: Instant,
        settings: &AutoscalerRuntimeSettings,
        demand: SchedulerDemandSnapshot,
        pool: &[Capacity],
        specs: &[VerifiedInstanceSpec],
        disabled_specs: Vec<DisabledInstanceSpec>,
        boot_secs_override: Option<f64>,
        managed: usize,
        active_cloud_instances: usize,
    ) -> (AutoscalerDecisionSnapshot, Vec<SpecLaunchPlan>) {
        let work = &demand.work;
        let target = settings.target_backlog_secs.max(1) as f64;
        let work_core_secs: f64 = work.iter().map(|x| x.core_secs.max(0.)).sum();
        let w = demand.scalable_core_secs().max(work_core_secs);
        let capacity: f64 = pool
            .iter()
            .filter(|n| {
                n.accepts_new_queued && (work.is_empty() || work.iter().any(|x| n.supports(x)))
            })
            .map(|n| n.core_secs_within(target))
            .sum();
        let overall = simulate_work(
            work,
            pool,
            pool.len(),
            target,
            demand.effective_starvation_threshold_secs(),
        );
        let gap = overall.gap_core_secs;
        let eta = overall.eta_secs;
        let quota = settings.max_instances.saturating_sub(managed);
        let outcome = multi_slice::plan_active(
            &demand,
            pool,
            specs,
            disabled_specs,
            settings,
            boot_secs_override,
            managed,
            active_cloud_instances,
        );

        let no_demand = w <= 0. && work_core_secs <= 0.;
        // Once active or booting cloud capacity already finishes all remaining work
        // within target_backlog_secs (forward_gap == 0 and ETA <= target), sunk past
        // queue_wait_secs must not trigger additional cross-tick scale-up.
        let queued_covered_by_cloud = active_cloud_instances > 0
            && overall.queued_forward_gap_core_secs <= 1e-8
            && overall.queued_eta_secs <= target + 1e-8
            && outcome.cold_instances == 0;
        let forward_covered_by_cloud = active_cloud_instances > 0
            && overall.forward_gap_core_secs <= 1e-8
            && overall.eta_secs <= target + 1e-8
            && outcome.cold_instances == 0;
        let within_target = !no_demand && (!overall.any_overdue || forward_covered_by_cloud);
        let (reason, elapsed, selected_launches, projected) = if no_demand {
            self.gap_since = None;
            self.non_scalable_since = None;
            ("no_demand", 0, Vec::new(), eta)
        } else if within_target {
            self.gap_since = None;
            self.non_scalable_since = None;
            ("within_target", 0, Vec::new(), eta)
        } else if !settings.enabled {
            self.gap_since = None;
            self.non_scalable_since = None;
            ("disabled", 0, Vec::new(), eta)
        } else if !outcome.any_spec_compatible {
            self.gap_since = None;
            self.non_scalable_since = None;
            ("incompatible", 0, Vec::new(), eta)
        } else if !outcome.would_speedup_with_quota {
            // Overdue backlog exists, but adding capacity cannot speed up this tick
            // (e.g., lone serial/in-flight task, or brief dip while starving tasks wait).
            // Never start a fresh debounce from no_speedup; once active/booting cloud
            // capacity already covers all queued work within target, clear gap_since
            // immediately. Otherwise preserve an already-active debounce briefly across
            // transient dips so pulse workloads do not reset to 0s.
            let elapsed = if queued_covered_by_cloud {
                self.gap_since = None;
                self.non_scalable_since = None;
                0
            } else if let Some(since) = self.gap_since {
                let ns_since = *self.non_scalable_since.get_or_insert(now);
                let grace = settings.scale_up_debounce_secs;
                if grace > 0 && now.saturating_duration_since(ns_since).as_secs() < grace {
                    now.saturating_duration_since(since).as_secs()
                } else {
                    self.gap_since = None;
                    self.non_scalable_since = None;
                    0
                }
            } else {
                self.non_scalable_since = None;
                0
            };
            ("no_speedup", elapsed, Vec::new(), eta)
        } else if quota == 0 {
            self.non_scalable_since = None;
            let since = *self.gap_since.get_or_insert(now);
            let elapsed = now.saturating_duration_since(since).as_secs();
            ("at_capacity", elapsed, Vec::new(), eta)
        } else {
            self.non_scalable_since = None;
            let since = *self.gap_since.get_or_insert(now);
            let elapsed = now.saturating_duration_since(since).as_secs();
            if outcome.cold_instances > 0 {
                if elapsed >= settings.scale_up_debounce_secs {
                    (
                        "cold_start",
                        elapsed,
                        outcome.launches.clone(),
                        outcome.projected_eta_secs.unwrap_or(f64::INFINITY),
                    )
                } else {
                    (
                        "cold_start",
                        elapsed,
                        outcome.cold_launches.clone(),
                        outcome.cold_projected_eta_secs.unwrap_or(f64::INFINITY),
                    )
                }
            } else if elapsed < settings.scale_up_debounce_secs {
                ("debouncing", elapsed, Vec::new(), eta)
            } else {
                (
                    "scale_up",
                    elapsed,
                    outcome.launches.clone(),
                    outcome.projected_eta_secs.unwrap_or(f64::INFINITY),
                )
            }
        };

        let count: usize = selected_launches.iter().map(|l| l.count).sum();
        let shadow_reason = if !outcome.unsolvable_groups.is_empty() && count == 0 {
            "unsolvable".into()
        } else if count > 0 {
            "active_scale_up".into()
        } else if reason == "at_capacity" {
            "quota_exhausted".into()
        } else if reason == "debouncing" {
            "debouncing".into()
        } else {
            "sufficient".into()
        };
        let shadow_plan = (!specs.is_empty() || !outcome.disabled_specs.is_empty()).then_some(
            ShadowMultiSlicePlan {
                recommended_launches: outcome.launches,
                total_recommended_instances: outcome.total_instances,
                unsolvable_groups: outcome.unsolvable_groups,
                disabled_specs: outcome.disabled_specs,
                diff_from_active_launches: 0,
                shadow_reason,
            },
        );

        let reserved_threads = demand
            .releases
            .values()
            .flatten()
            .map(|(threads, _)| threads)
            .sum();
        let snapshot = AutoscalerDecisionSnapshot {
            reserved_threads,
            demand,
            demand_core_secs: w,
            online_threads: pool
                .iter()
                .filter(|n| n.accepts_new_queued && n.ready_secs <= 0.)
                .map(Capacity::immediate_threads)
                .sum(),
            booting_threads: pool
                .iter()
                .filter(|n| n.accepts_new_queued && n.ready_secs > 0.)
                .map(|n| n.threads)
                .sum(),
            existing_capacity_core_secs: capacity,
            gap_core_secs: gap,
            gap_duration_secs: elapsed,
            target_backlog_secs: settings.target_backlog_secs,
            boot_estimate_secs: boot_secs_override
                .map_or(settings.boot_estimate_secs, |v| v.max(0.) as u64),
            eta_secs: eta.is_finite().then_some(eta),
            projected_eta_secs: projected.is_finite().then_some(projected),
            requested_instances: count,
            reason: reason.into(),
            shadow_plan,
            ..Default::default()
        };
        (snapshot, selected_launches)
    }
}

#[test]
fn minimum_retention_precedes_cache_preference_for_mixed_sizes() {
    let node = |threads| Capacity::host(threads, 0., 8192, WorkerCapabilities::new(true));
    let pool = [node(2), node(4), node(4), node(8)];
    let groups = [1..2, 2..3, 3..4];
    let mut demand = SchedulerDemandSnapshot {
        unassigned: 3000.,
        work: vec![DemandSlice {
            task_id: None,
            kind: ComputeKind::EvalSeeds,
            lightgbm: false,
            required_gru_backend: None,
            required_target_abi: None,
            min_memory_mb: 0,
            core_secs: 3000.,
            parallelism: 32,
            source: DemandSource::Actual,
            stage: None,
            queue_wait_secs: 0.,
            in_flight: false,
            host_worker_id: None,
            batch_id: None,
            single_host: false,
            host_mem_mb: Vec::new(),
            chunked: None,
            ordered_runs: Vec::new(),
        }],
        ..Default::default()
    };
    assert_eq!(retained(&demand, &pool, &groups, 300), [false, false, true]);
    demand.unassigned = 1800.;
    demand.work[0].core_secs = 1800.;
    assert_eq!(retained(&demand, &pool, &groups, 300), [true, false, false]);
}
