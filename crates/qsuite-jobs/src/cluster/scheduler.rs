#![allow(
    clippy::float_arithmetic,
    reason = "WFQ, EFT and EMA operate on estimated core-seconds"
)]
#[cfg(test)]
mod tests;

use super::batch::Input;
use super::*;
use crate::{Capacity, DemandSlice, HostRelease};
use qsuite_storage::{
    sqlite::SqlitePool,
    tasks::{ComputeCostStat, TaskPriority, TaskStore},
};
use std::{ops::Range, time::Instant};

#[cfg(test)]
#[derive(Default, Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub(super) struct NextCallCounts {
    gap: u64,
    usable: u64,
    pinned_check: u64,
    capable: u64,
    idle_fits: u64,
    now_fits: u64,
    rejected: u64,
    starving_check: u64,
    can_admit: u64,
    in_dispatch_pool: u64,
    memory_retry_score: u64,
    idle_feasible_find: u64,
    any_budget_elem_cmp: u64,
    find_budget_elem_cmp: u64,
    fetch_secs: u64,
    avoid_check: u64,
    matrices_get: u64,
    effective_threads: u64,
    remote: u64,
    idle_mem_cmp: u64,
    idle_slot_cmp: u64,
    idle_scratch_cmp: u64,
    current_mem_cmp: u64,
    current_slot_cmp: u64,
    current_scratch_cmp: u64,
    tile_units: u64,
    plan_tile: u64,
    tile_identity: u64,
    outside_lock_tile_units: u64,
    outside_lock_plan_tile: u64,
    outside_lock_tile_identity: u64,
}

#[cfg(test)]
pub(super) fn count_remote() {
    count_next(|c| c.remote += 1);
}

#[cfg(test)]
pub(super) fn count_effective_threads() {
    count_next(|c| c.effective_threads += 1);
}

#[cfg(test)]
pub(super) fn count_tile_units() {
    let post_drop = ALLOCATE_POST_DROP.with(|cell| cell.get());
    count_next(|c| {
        c.tile_units += 1;
        if post_drop {
            c.outside_lock_tile_units += 1;
        }
    });
}

#[cfg(test)]
pub(super) fn count_plan_tile() {
    let post_drop = ALLOCATE_POST_DROP.with(|cell| cell.get());
    count_next(|c| {
        c.plan_tile += 1;
        if post_drop {
            c.outside_lock_plan_tile += 1;
        }
    });
}

#[cfg(test)]
pub(super) fn count_tile_identity() {
    let post_drop = ALLOCATE_POST_DROP.with(|cell| cell.get());
    count_next(|c| {
        c.tile_identity += 1;
        if post_drop {
            c.outside_lock_tile_identity += 1;
        }
    });
}

#[cfg(test)]
std::thread_local! {
    static NEXT_CALL_COUNTS: std::cell::Cell<Option<NextCallCounts>> = const { std::cell::Cell::new(None) };
    static ALLOCATE_POST_DROP: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
fn set_allocate_post_drop(value: bool) {
    ALLOCATE_POST_DROP.with(|cell| cell.set(value));
}

#[cfg(test)]
struct PostDropGuard {
    prev: bool,
}

#[cfg(test)]
impl PostDropGuard {
    fn new() -> Self {
        let prev = ALLOCATE_POST_DROP.with(|cell| cell.replace(false));
        Self { prev }
    }
}

#[cfg(test)]
impl Drop for PostDropGuard {
    fn drop(&mut self) {
        ALLOCATE_POST_DROP.with(|cell| cell.set(self.prev));
    }
}

#[cfg(test)]
fn count_next(update: impl FnOnce(&mut NextCallCounts)) {
    NEXT_CALL_COUNTS.with(|cell| {
        if let Some(mut counts) = cell.get() {
            update(&mut counts);
            cell.set(Some(counts));
        }
    });
}

#[cfg(test)]
fn measure_next_calls<T>(f: impl FnOnce() -> T) -> (T, NextCallCounts) {
    let prev = NEXT_CALL_COUNTS.with(|cell| cell.replace(Some(NextCallCounts::default())));
    let out = f();
    let measured = NEXT_CALL_COUNTS.with(|cell| cell.replace(prev)).unwrap();
    (out, measured)
}

const VERSION: i64 = 3;
const PER_TASK: usize = 8;
pub(super) const MAX_EXACT_WAVES: usize = 6;
pub(super) const MAX_EXECUTION_TIMEOUTS: u32 = 3;
pub(super) const MAX_TRANSIENT_FAILURES: u32 = 3;
pub(super) const MAX_DISCONNECT_FAILURES: u32 = 4;
const RANK_CORR_BASE_DEADLINE_SECS: f64 = 300.0;
const RANK_CORR_MAX_DEADLINE_SECS: f64 = 1800.0;
const GLOBAL: usize = 128;
const TASK_BYTES: usize = 4 * MAX_MESSAGE_BYTES;
pub(super) const STREAM_BUFFER_WATERMARK: usize = TASK_BYTES / 2;
const GLOBAL_BYTES: usize = 16 * MAX_MESSAGE_BYTES;
const WINDOW: f64 = 10.;

#[derive(Clone, Debug, Default)]
pub struct HostBudgetSnapshot {
    pub effective_safe_mb: u64,
    pub idle_mem_limit_mb: u64,
    pub resident_mem_mb: u64,
    pub reclaimable_cache_mb: u64,
    pub memory_pressure: bool,
    pub releases: Vec<HostRelease>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct SchedulerDemandSnapshot {
    pub work: Vec<DemandSlice>,
    #[serde(skip)]
    pub releases: HashMap<u64, Vec<(usize, f64)>>,
    #[serde(skip)]
    pub host_budgets: HashMap<u64, HostBudgetSnapshot>,
    #[serde(skip)]
    pub starvation_threshold_secs: f64,
    pub unassigned: f64,
    pub worker_queued: f64,
    pub in_flight_remaining: f64,
    pub forecast_core_secs: f64,
    pub forecast_parallelism: usize,
    pub available_threads: usize,
    pub serial_threads: usize,
    pub memory_wait_core_secs: f64,
    pub compute_core_secs: f64,
    pub retry_core_secs: f64,
    pub data_fetch_ms: u64,
    pub queue_wait_ms: u64,
    pub memory_wait_ms: u64,
}
impl SchedulerDemandSnapshot {
    pub fn scalable_core_secs(&self) -> f64 {
        self.unassigned
            + self.worker_queued
            + self.in_flight_remaining
            + self.memory_wait_core_secs
            + self.forecast_core_secs
    }

    pub fn has_in_flight_for(&self, worker_id: u64) -> bool {
        self.work
            .iter()
            .any(|w| w.in_flight && w.host_worker_id == Some(worker_id))
            || self
                .host_budgets
                .get(&worker_id)
                .is_some_and(|b| !b.releases.is_empty())
    }

    pub fn effective_starvation_threshold_secs(&self) -> f64 {
        if self.starvation_threshold_secs > 0. {
            self.starvation_threshold_secs
        } else {
            30.
        }
    }
}

#[derive(Clone)]
pub struct SupplyForecast {
    pub task_id: i64,
    pub run_epoch: i64,
    pub stage: String,
    pub spec: ComputeDemandSpec,
    pub seq: u64,
    pub units: usize,
    pub max_parallelism: usize,
    pub expires_at: Instant,
}

impl SupplyForecast {
    pub fn legacy(
        task_id: i64,
        run_epoch: i64,
        kind: ComputeKind,
        units: usize,
        max_parallelism: usize,
        expires_at: Instant,
    ) -> Self {
        Self {
            task_id,
            run_epoch,
            stage: format!("{kind:?}"),
            spec: ComputeDemandSpec::for_kind(kind),
            seq: 0,
            units,
            max_parallelism,
            expires_at,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) enum FlowKey {
    Workload(WorkloadId),
    FactorEvalPool,
}

impl FlowKey {
    fn task_id(self) -> Option<i64> {
        match self {
            Self::Workload(w) => w.task_id(),
            Self::FactorEvalPool => None,
        }
    }
}

impl WorkloadId {
    pub(super) fn flow_key(self) -> FlowKey {
        match self {
            Self::FactorEval(_) => FlowKey::FactorEvalPool,
            other => FlowKey::Workload(other),
        }
    }
    pub(super) fn task_id(self) -> Option<i64> {
        match self {
            Self::MiningJob(id)
            | Self::BackgroundTask(id)
            | Self::BacktestTask(id)
            | Self::SeedRun(id)
            | Self::FactorSetBuild(id)
            | Self::GruRun(id)
            | Self::GpRun(id)
            | Self::CombineRun(id)
            | Self::SegmentLgbmEval(id, ..) => Some(id),
            Self::FactorEval(id) => Some(id as i64),
            Self::StrategyCompile(_) => None,
        }
    }
}
fn weight(p: TaskPriority) -> f64 {
    match p {
        TaskPriority::Low => 1.,
        TaskPriority::Normal => 2.,
        TaskPriority::High => 4.,
    }
}
const MIN_BACKTEST_EMA_DAYS: u64 = 60;
const BACKTEST_OUTLIER_FACTOR: f64 = 4.0;
const COMBINE_FEATURE_PREP_THREADS: usize = 16; // Matches qsuite_combine::MAX_FEATURE_THREADS.
const MAX_COMBINE_EFT_THREADS_PER_UNIT: usize = 4;

fn count_corr_model_sources(task: &GruEvalTask) -> (usize, bool) {
    match task {
        GruEvalTask::CorrMatrix { queries, targets } => {
            let mut seen = HashSet::new();
            let mut models = 0usize;
            for (id, src) in queries.iter().chain(targets.iter()) {
                if seen.insert(*id)
                    && matches!(
                        src,
                        WireFactorSource::Combine { .. } | WireFactorSource::Gru { .. }
                    )
                {
                    models += 1;
                }
            }
            (models, false)
        }
        GruEvalTask::CorrPairSpill { .. } => (0, true),
        _ => (0, false),
    }
}

fn rank_correlation_min_deadline_secs(b: &ComputeBatch, chunk: &Chunk) -> f64 {
    b.input
        .with_request(chunk.range.start, |req| {
            let ComputeRequest::EvalGru(eval) = req else {
                return RANK_CORR_BASE_DEADLINE_SECS;
            };
            let days = b.market.days(eval);
            let day_scale = (days / 500) as f64;
            let (model_sources, is_spill) = if let Some(plan) = b.matrices.get(&chunk.range.start) {
                match plan.projected(req) {
                    Ok((proj, _)) => count_corr_model_sources(&proj.task),
                    Err(_) => count_corr_model_sources(&eval.task),
                }
            } else {
                count_corr_model_sources(&eval.task)
            };
            let extra =
                (model_sources as f64) * 120.0 + day_scale * if is_spill { 60.0 } else { 30.0 };
            (RANK_CORR_BASE_DEADLINE_SECS + extra)
                .clamp(RANK_CORR_BASE_DEADLINE_SECS, RANK_CORR_MAX_DEADLINE_SECS)
        })
        .unwrap_or(RANK_CORR_BASE_DEADLINE_SECS)
}

fn combine_eft_parallelism(req: &ComputeRequest, threads: usize) -> Option<usize> {
    let (folds, seeds, features, explicit_lgbm_threads, is_linear) = match req {
        ComputeRequest::RunCombineShard(r) => {
            let folds = r.fold_end.saturating_sub(r.fold_start).max(1);
            let seeds = r
                .combine_config
                .resolved_seeds()
                .map_or(1, |s| s.len().max(1));
            let features = r.inputs.len().saturating_add(r.extra_inputs.len());
            (
                folds,
                seeds,
                features,
                r.combine_config.lgbm.num_threads,
                r.combine_config.is_linear(),
            )
        }
        ComputeRequest::RunCombine(r) => {
            let folds = r
                .segment_end
                .map(|end| {
                    let days = ((end.as_naive_date() - r.segment_start.as_naive_date())
                        .num_days()
                        .max(0)
                        * 5
                        / 7) as usize;
                    days.div_ceil(r.combine_config.retrain_every.max(1)).max(1)
                })
                .unwrap_or(1);
            let seeds = r
                .combine_config
                .resolved_seeds()
                .map_or(1, |s| s.len().max(1));
            let features = r.inputs.len().saturating_add(r.extra_inputs.len());
            (
                folds,
                seeds,
                features,
                r.combine_config.lgbm.num_threads,
                r.combine_config.is_linear(),
            )
        }
        _ => return None,
    };
    let threads = threads.max(1);
    let feature_cap = features.clamp(1, COMBINE_FEATURE_PREP_THREADS);
    let train_cap = if is_linear {
        folds
    } else {
        let per_unit = if explicit_lgbm_threads > 0 {
            explicit_lgbm_threads as usize
        } else {
            MAX_COMBINE_EFT_THREADS_PER_UNIT
        };
        folds.saturating_mul(seeds).saturating_mul(per_unit)
    };
    Some(feature_cap.max(train_cap).min(threads).max(1))
}

#[derive(Clone, Debug, Default)]
struct WorkerPerf {
    session_id: String,
    fetch_secs: Option<f64>,
    combine_fetch_secs: Option<f64>,
    unit_wall_secs: HashMap<CostBucket, f64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) enum CostBucket {
    Kind(ComputeKind),
    GruPrepare,
    GruEvaluate,
    GruScreen,
    GruExact,
    LgbmFold,
    CombineFoldSeed,
    CombineLinearFold,
}

impl From<ComputeKind> for CostBucket {
    fn from(kind: ComputeKind) -> Self {
        match kind {
            ComputeKind::EvalCombine => Self::LgbmFold,
            ComputeKind::RunCombine => Self::CombineFoldSeed,
            // Ordered batches have no single payload. Charge each pair to
            // the same bucket as a directly submitted correlation matrix.
            ComputeKind::RankCorrelation => Self::GruExact,
            _ => Self::Kind(kind),
        }
    }
}
impl From<&ComputeRequest> for CostBucket {
    fn from(request: &ComputeRequest) -> Self {
        match request {
            ComputeRequest::EvalGru(eval) => match &eval.task {
                GruEvalTask::Prepare => Self::GruPrepare,
                GruEvalTask::Evaluate(_) => Self::GruEvaluate,
                GruEvalTask::Screen { .. } => Self::GruScreen,
                GruEvalTask::Exact { .. }
                | GruEvalTask::CorrMatrix { .. }
                | GruEvalTask::CorrPairSpill { .. } => Self::GruExact,
            },
            ComputeRequest::RunCombine(r) if r.combine_config.is_linear() => {
                Self::CombineLinearFold
            }
            ComputeRequest::RunCombineShard(r) if r.combine_config.is_linear() => {
                Self::CombineLinearFold
            }
            ComputeRequest::RunCryptoCombine(r) if r.combine_config.is_linear() => {
                Self::CombineLinearFold
            }
            _ => request.kind().into(),
        }
    }
}
impl CostBucket {
    // Separate keys keep legacy segment samples out of per-fold and per-pair EMAs.
    fn key(self) -> String {
        match self {
            Self::Kind(kind) => format!("{kind:?}"),
            Self::GruPrepare => "EvalGru.Prepare".into(),
            Self::GruEvaluate => "EvalGru.Evaluate".into(),
            Self::GruScreen => "EvalGru.Screen".into(),
            Self::GruExact => "EvalGru.Exact".into(),
            Self::LgbmFold => "EvalCombine.Fold".into(),
            Self::CombineFoldSeed => "RunCombine.FoldSeed".into(),
            Self::CombineLinearFold => "RunCombineLinear.Fold".into(),
        }
    }
    fn cold(self) -> (&'static str, f64) {
        match self {
            Self::Kind(kind) => cold(kind),
            Self::GruPrepare | Self::GruEvaluate => cold(ComputeKind::EvalGru),
            Self::GruScreen | Self::GruExact => cold(ComputeKind::ExactDedup),
            Self::LgbmFold => ("fold", cold(ComputeKind::EvalCombine).1),
            Self::CombineFoldSeed => ("fold_seed", 15.),
            Self::CombineLinearFold => ("fold", 1.),
        }
    }
}

fn cold(kind: ComputeKind) -> (&'static str, f64) {
    use ComputeKind::*;
    match kind {
        RunBacktest | RunCryptoBacktest => ("trading_day", 0.05),
        CompileStrategy => ("build", 15.),
        PrepareGru | FinalizeGru => ("request", 1.),
        RunGruTrain | RunCryptoGru => ("fold_seed", 60.),
        EvalGru => ("segment", 5.),
        PrepareCombine | FinalizeCombine => ("request", 1.),
        RunCombine | RunCryptoCombine => ("fold_seed", 15.),
        EvalSingleFactor | EvalCombine | EvalCryptoFactor => ("segment", 3.),
        ExactDedup | CurateScreen => ("comparison", 0.001),
        EvalCandidates | EvalSeeds => ("factor", 0.5),
        ScreenTop5 => ("factor", 0.15),
        EvalGpBatch => ("factor", 0.15),
        ComputeFingerprints | RefreshFingerprints | CurateInspect => ("factor", 0.2),
        _ => ("request", 0.1),
    }
}
#[derive(Default)]
struct Flow {
    service: f64,
    ready: bool,
    weight: f64,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct ResourceDemand {
    pub memory_mb: u64,
    pub scratch_bytes: u64,
    pub combine_slots: usize,
    pub exact: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum BlockedReason {
    Worker,
    Slot,
    TemporaryDisk,
    Memory,
}

impl BlockedReason {
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Worker => "worker",
            Self::Slot => "slot",
            Self::TemporaryDisk => "temporary_disk",
            Self::Memory => "memory",
        }
    }
}

#[derive(Clone, Debug)]
pub(super) struct AttemptLease {
    pub req_id: u64,
    pub worker_id: u64,
    pub session_id: String,
    pub memory_mb: u64,
    pub scratch_bytes: u64,
    pub volume_id: Option<String>,
    pub combine_slots: usize,
    pub report_seq_at_grant: u64,
    pub cancelled: bool,
}

/// A worker that rejected an indivisible request should only see it again
/// after usable capacity changes, reconnect, or a low-frequency probe. Do
/// not keep a lease or create artificial demand for a physical worker slot.
#[derive(Clone, Debug)]
struct Rejection {
    session: String,
    available: u64,
    until: Instant,
    reason: BlockedReason,
}

fn available(n: &Node, reason: BlockedReason) -> u64 {
    let t = &n.telemetry;
    if reason == BlockedReason::TemporaryDisk {
        t.scratch_available_bytes.saturating_sub(
            t.scratch_reserved_bytes
                .saturating_sub(t.scratch_written_bytes),
        )
    } else {
        let safe = if t.memory_safe_limit_mb == 0 {
            n.hello.memory_limit_mb
        } else {
            t.memory_safe_limit_mb.min(n.hello.memory_limit_mb)
        };
        safe.saturating_sub(t.memory_used_mb)
            .saturating_sub(t.memory_reserved_mb)
    }
}

#[derive(Clone, Debug)]
pub(super) struct Chunk {
    pub chunk_id: u64,
    pub range: Range<usize>,
    pub estimate: f64,
    pub retry_at: Instant,
    pub memory_retry: bool,
    pub min_memory_mb: u64,
    pub min_scratch_bytes: u64,
    pub busy_retries: u32,
    // A worker that cannot hold two panels may still run the disk-backed
    // equivalent, and a scratch refusal need not block regular execution.
    rejected: HashMap<(u64, bool), Rejection>,
    pub avoid: Option<u64>,
}
impl Chunk {
    pub fn probe_after(&self, now: Instant) -> Option<Duration> {
        self.rejected
            .values()
            .map(|r| r.until)
            .chain([self.retry_at])
            .filter_map(|deadline| deadline.checked_duration_since(now))
            .min()
    }

    pub fn reject(
        &mut self,
        nodes: &BTreeMap<u64, Node>,
        (id, spill): (u64, bool),
        session: &str,
        reason: BlockedReason,
        cooldown: Duration,
    ) {
        self.rejected.retain(|(wid, _), r| {
            nodes
                .get(wid)
                .is_some_and(|n| n.hello.session_id == r.session)
        });
        if let Some(n) = nodes.get(&id).filter(|n| n.hello.session_id == session) {
            self.rejected.insert(
                (id, spill),
                Rejection {
                    session: session.to_owned(),
                    available: available(n, reason),
                    reason,
                    until: Instant::now() + cooldown,
                },
            );
        }
    }

    fn blocked(&self, id: u64, node: &Node, now: Instant, spill: bool) -> Option<BlockedReason> {
        self.rejected
            .get(&(id, spill))
            .filter(|r| {
                node.hello.session_id == r.session
                    && now < r.until
                    && available(node, r.reason) <= r.available
            })
            .map(|r| r.reason)
    }

    pub fn resized(&mut self) {
        self.rejected.clear();
        self.min_memory_mb = 0;
        self.min_scratch_bytes = 0;
        self.busy_retries = 0;
        self.retry_at = Instant::now();
        self.avoid = None;
        self.memory_retry = false;
    }
}

pub(super) struct ComputeBatch {
    pub scan: Option<Arc<observation::Scan>>,
    pub prefetch: bool,
    pub streaming: bool,
    pub backpressure_paused: bool,
    pub buffered_result_bytes: usize,
    pub buffered_result_count: usize,
    pub delivered: usize,
    pub screen_group: Option<u64>,
    pub task_id: WorkloadId,
    pub run_epoch: i64,
    pub batch_id: u64,
    pub input: Arc<Input>,
    pub submitted_at: Instant,
    pub cursor: usize,
    pub retries: Vec<Chunk>,
    pub active: HashMap<u64, Attempt>,
    pub scope: String,
    pub affinity: Option<u64>,
    pub pinned_worker: Option<u64>,
    pub bytes: usize,
    pub blocked_reason: Option<BlockedReason>,
    pub shortage: Option<ResourceDemand>,
    pub wait_started_at: Option<Instant>,
    pub hard_error: Option<ProtoError>,
    pub explicit_demand: Option<ResourceDemand>,
    pub market: correlation::MarketShape,
    pub matrices: HashMap<usize, correlation::Plan>,
    pub timeout_failures: HashMap<usize, u32>,
    pub transient_failures: HashMap<usize, u32>,
    pub disconnect_failures: HashMap<usize, u32>,
}
impl ComputeBatch {
    pub fn record_timeout(&mut self, item_key: usize) -> u32 {
        let count = self.timeout_failures.entry(item_key).or_insert(0);
        *count = count.saturating_add(1);
        *count
    }
    pub fn record_transient_failure(&mut self, item_key: usize) -> u32 {
        let count = self.transient_failures.entry(item_key).or_insert(0);
        *count = count.saturating_add(1);
        *count
    }
    pub fn record_disconnect_failure(&mut self, item_key: usize) -> u32 {
        let count = self.disconnect_failures.entry(item_key).or_insert(0);
        *count = count.saturating_add(1);
        *count
    }
    fn spilling(&self, idx: usize) -> bool {
        self.matrices
            .get(&idx)
            .is_some_and(|plan| plan.tile().spill)
    }
    pub fn pending(&self) -> bool {
        self.cursor < self.input.ordered_enqueued() || !self.retries.is_empty()
    }
    fn can_advance_cursor(&self, enqueued: usize) -> bool {
        let at_head = self.input.is_ordered() && self.cursor == self.delivered;
        self.cursor < enqueued
            && (at_head || !self.streaming || self.buffered_result_bytes < STREAM_BUFFER_WATERMARK)
    }
    fn retry(&self, now: Instant) -> Option<usize> {
        self.retries
            .iter()
            .enumerate()
            .filter(|(_, c)| c.retry_at <= now)
            .min_by_key(|(_, c)| c.range.start)
            .map(|(i, _)| i)
    }
    pub fn waiting_for_backoff(&self, now: Instant) -> bool {
        self.active.is_empty()
            && !self.retries.is_empty()
            && self.retries.iter().all(|c| c.retry_at > now)
            && self.cursor >= self.input.ordered_enqueued()
    }
    pub fn waiting_for_memory(&self) -> bool {
        self.active.is_empty()
            && !self.retries.is_empty()
            && self.retries.iter().all(|c| c.memory_retry)
            && (self.cursor == self.input.ordered_enqueued()
                || (self.streaming && self.buffered_result_bytes >= STREAM_BUFFER_WATERMARK))
    }
    pub fn blocked_reason(&self) -> Option<BlockedReason> {
        self.blocked_reason.filter(|_| self.active.is_empty())
    }
    pub fn retry_smaller(&mut self, mut chunk: Chunk, mid: usize) {
        let right = mid..chunk.range.end;
        let total = self.input.units(chunk.range.clone());
        let estimate =
            chunk.estimate * self.input.units(right.clone()) as f64 / total.max(1) as f64;
        chunk.range.end = mid;
        chunk.estimate -= estimate;
        let rejected_worker = chunk.avoid;
        chunk.resized();
        chunk.avoid = rejected_worker;
        self.retries.push(Chunk {
            range: right,
            chunk_id: mid as u64,
            estimate,
            ..chunk.clone()
        });
        self.retries.push(chunk);
    }
}
#[derive(Clone)]
pub(super) struct Attempt {
    pub observed_grant: Option<Instant>,
    pub batch_id: u64,
    pub kind: ComputeKind,
    pub cost_bucket: CostBucket,
    pub started_at: Instant,
    pub request_bytes: u64,
    pub run_epoch: i64,
    pub chunk: Chunk,
    pub tile: Option<correlation::Tile>,
    pub attempt_id: u64,
    pub worker: u64,
    pub session_id: String,
    pub req_id: u64,
    pub worker_limit_mb: u64,
    // The server releases the lease before handing the reply to Dispatch.
    pub requested_mb: u64,
    pub weight: f64,
    pub deadline: Instant,
    pub load: Load,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Occupancy {
    Shared,
    Serial,
    CpuTraining,
}

#[derive(Clone, Copy)]
pub(super) struct Load {
    pub estimate: f64,
    pub threads: usize,
    occupancy: Occupancy,
    pub report_seq: u64,
}
impl Load {
    fn remaining(self, n: &Node, req: u64) -> (f64, bool, bool) {
        let t = &n.telemetry;
        let elapsed = t
            .request_running_ms
            .get(&req)
            .filter(|_| t.report_seq > self.report_seq);
        let waiting = elapsed.is_some()
            && t.wait_reason.as_deref() == Some("memory")
            && (t.memory_waiters.is_empty() || t.memory_waiters.contains(&req));
        let Some(&ms) = elapsed else {
            return (self.estimate, false, false);
        };
        if waiting {
            return (self.estimate, false, true);
        }
        let active = t
            .request_running_ms
            .keys()
            .filter(|id| !t.memory_waiters.contains(id))
            .count();
        let share = if self.occupancy == Occupancy::CpuTraining {
            // Extrapolate this fixed request in wall time. Dividing the node
            // equally among peers would shorten its ETA when a peer arrives.
            self.threads as f64
        } else {
            (n.effective_threads() as f64 / active.max(1) as f64).min(self.threads as f64)
        };
        let consumed = ms as f64 * share / 1000.;
        let rem = estimate_remaining_core_secs(
            self.estimate,
            consumed,
            t.request_progress.get(&req).copied(),
            self.threads,
        );
        (rem, true, false)
    }
    // The broker holds a CPU training lease until the request returns, even
    // when a short or open-ended fold estimate has already been consumed.
    fn reservation(self, n: &Node, req: u64) -> usize {
        let t = &n.telemetry;
        if self.occupancy == Occupancy::CpuTraining
            && t.report_seq > self.report_seq
            && t.request_running_ms.len() == 1
            && t.request_running_ms.contains_key(&req)
            && t.request_progress.get(&req).is_some_and(|&f| f > 0.)
            && t.busy_threads > 0
        {
            // Only a lone, progressing request can own the entire busy count.
            return self.threads.min(t.busy_threads);
        }
        self.threads
    }
    fn reserve(self, remaining: f64) -> f64 {
        remaining.min(self.threads as f64 * WINDOW)
    }
}
impl Node {
    fn holds_attempt(&self, a: &Attempt) -> bool {
        self.hello.session_id == a.session_id
            && self
                .pending
                .get(&a.req_id)
                .is_some_and(|p| p.load.is_some())
    }
    fn assigned_waves(&self) -> usize {
        self.pending
            .values()
            .filter_map(|p| p.load)
            .map(|load| load.threads)
            .sum::<usize>()
            .div_ceil(self.effective_threads().max(1))
    }
    fn gap(&mut self) -> Option<(f64, f64)> {
        self.gap_with_threads().1
    }
    fn gap_with_threads(&mut self) -> (usize, Option<(f64, f64)>) {
        let threads_usize = self.effective_threads();
        let threads = threads_usize as f64;
        if !self.active() || threads == 0. {
            return (threads_usize, None);
        }
        let mut used = 0.;
        let mut count = 0;
        let mut training = false;
        for (&req, p) in &self.pending {
            if let Some(load) = p.load {
                count += 1;
                if load.occupancy == Occupancy::CpuTraining {
                    training = true;
                    used += load.reservation(self, req) as f64 * WINDOW;
                    continue;
                }
                used += load.reserve(if p.cancelled() {
                    load.estimate
                } else {
                    load.remaining(self, req).0
                });
            }
        }
        if count >= 32
            || (count > 0
                && (self.telemetry.memory_pressure
                    || self.telemetry.wait_reason.as_deref() == Some("memory")))
        {
            return (threads_usize, None);
        }
        let seconds = used / threads;
        if seconds < WORKER_REFILL_SECS || training {
            self.refilling = true;
        }
        if seconds >= WINDOW {
            self.refilling = false;
        }
        (
            threads_usize,
            self.refilling.then_some((threads * WINDOW - used, seconds)),
        )
    }
}
pub(super) struct ComputeScheduler {
    pub batches: BTreeMap<u64, ComputeBatch>,
    flows: HashMap<FlowKey, Flow>,
    costs: HashMap<String, ComputeCostStat>,
    forecasts: HashMap<(i64, String, ComputeDemandSpecKey), SupplyForecast>,
    pub(super) market_waits: HashMap<(i64, i64), usize>,
    stats: SchedulerDemandSnapshot,
    surplus: HashSet<u64>,
    cold_fetch_secs: f64,
    worker_perf: HashMap<u64, WorkerPerf>,
    pub leases: HashMap<u64, AttemptLease>,
    pub starvation_threshold: Duration,
    pub security_count_hint: usize,
    pub cloud_enabled: bool,
}
impl Default for ComputeScheduler {
    fn default() -> Self {
        Self {
            batches: BTreeMap::new(),
            flows: HashMap::new(),
            costs: HashMap::new(),
            forecasts: HashMap::new(),
            market_waits: HashMap::new(),
            stats: SchedulerDemandSnapshot::default(),
            surplus: HashSet::new(),
            cold_fetch_secs: 0.0,
            worker_perf: HashMap::new(),
            leases: HashMap::new(),
            starvation_threshold: Duration::from_secs(30),
            security_count_hint: 0,
            cloud_enabled: false,
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct NodeBudget {
    demand: ResourceDemand,
    current_mem_avail_mb: u64,
    idle_mem_limit_mb: u64,
    slots_avail: usize,
    idle_slots_limit: usize,
    scratch_known: bool,
    current_scratch_avail: u64,
    idle_scratch_limit: u64,
    mem_pressured: bool,
    report_complete: bool,
}

impl NodeBudget {
    fn idle_rejection(self) -> Option<observation::CandidateState> {
        #[cfg(test)]
        count_next(|c| c.idle_fits += 1);
        let d = self.demand;
        #[cfg(test)]
        count_next(|c| c.idle_mem_cmp += 1);
        if d.memory_mb > self.idle_mem_limit_mb {
            return Some(observation::CandidateState::ExcludedIdleMemory);
        }
        #[cfg(test)]
        count_next(|c| c.idle_slot_cmp += 1);
        if d.combine_slots > self.idle_slots_limit {
            return Some(observation::CandidateState::ExcludedIdleSlot);
        }
        if d.scratch_bytes > 0 && self.scratch_known {
            #[cfg(test)]
            count_next(|c| c.idle_scratch_cmp += 1);
            if d.scratch_bytes > self.idle_scratch_limit {
                return Some(observation::CandidateState::ExcludedIdleScratch);
            }
        }
        None
    }
    fn idle_fits(self) -> bool {
        self.idle_rejection().is_none()
    }
    fn now_rejection(self) -> Option<observation::GapOutcome> {
        #[cfg(test)]
        count_next(|c| c.now_fits += 1);
        if let Some(idle_rej) = self.idle_rejection() {
            return Some(match idle_rej {
                observation::CandidateState::ExcludedIdleMemory => {
                    observation::GapOutcome::ExcludedCurrentMemory
                }
                observation::CandidateState::ExcludedIdleSlot => {
                    observation::GapOutcome::ExcludedCurrentSlot
                }
                _ => observation::GapOutcome::ExcludedCurrentScratch,
            });
        }
        let d = self.demand;
        if d.memory_mb > 0 {
            #[cfg(test)]
            count_next(|c| c.current_mem_cmp += 1);
            if d.memory_mb > self.current_mem_avail_mb {
                return Some(observation::GapOutcome::ExcludedCurrentMemory);
            }
        }
        #[cfg(test)]
        count_next(|c| c.current_slot_cmp += 1);
        if d.combine_slots > self.slots_avail {
            return Some(observation::GapOutcome::ExcludedCurrentSlot);
        }
        if d.scratch_bytes > 0 {
            if !self.scratch_known {
                return Some(observation::GapOutcome::ExcludedCurrentScratch);
            }
            #[cfg(test)]
            count_next(|c| c.current_scratch_cmp += 1);
            if d.scratch_bytes > self.current_scratch_avail {
                return Some(observation::GapOutcome::ExcludedCurrentScratch);
            }
        }
        None
    }
    fn now_fits(self) -> bool {
        self.now_rejection().is_none()
    }
}

fn node_budget(
    id: u64,
    node: &Node,
    nodes: &BTreeMap<u64, Node>,
    leases: &HashMap<u64, AttemptLease>,
    demand: ResourceDemand,
) -> NodeBudget {
    let t = &node.telemetry;
    let effective_safe_mb = if t.memory_safe_limit_mb > 0 {
        t.memory_safe_limit_mb.min(node.hello.memory_limit_mb)
    } else {
        node.hello.memory_limit_mb
    };
    let unacked_mem_mb: u64 = leases
        .values()
        .filter(|l| {
            l.worker_id == id
                && l.session_id == node.hello.session_id
                && (l.report_seq_at_grant >= t.report_seq || l.cancelled)
        })
        .fold(0u64, |acc, l| acc.saturating_add(l.memory_mb));
    // A lone admitted request can ask the local guard to evict idle caches.
    // Never lend the same reclaimable bytes to a second in-flight request.
    let reclaimable = if node.pending.is_empty() && unacked_mem_mb == 0 {
        t.reclaimable_cache_mb
    } else {
        0
    };
    let current_mem_avail_mb = effective_safe_mb
        .saturating_sub(t.memory_used_mb.saturating_sub(reclaimable))
        .saturating_sub(t.memory_reserved_mb)
        .saturating_sub(unacked_mem_mb);
    let idle_mem_limit_mb = effective_safe_mb.saturating_sub(t.non_reclaimable_baseline_mb);

    let slots_total = node.hello.combine_slots.max(1);
    let active_slot_leases: usize = leases
        .values()
        .filter(|l| l.worker_id == id && l.session_id == node.hello.session_id)
        .fold(0usize, |acc, l| acc.saturating_add(l.combine_slots));
    let slots_used = active_slot_leases.max(t.combine_slots_used);
    let slots_avail = slots_total.saturating_sub(slots_used);

    let vol_id = t
        .scratch_volume_id
        .as_deref()
        .or(node.hello.scratch_volume_id.as_deref());
    let scratch_known = t.scratch_probe_ok;
    let (vol_reported_unwritten, vol_reported_written) = nodes
        .values()
        .filter(|n| {
            n.active()
                && match vol_id {
                    Some(v) => {
                        n.telemetry
                            .scratch_volume_id
                            .as_deref()
                            .or(n.hello.scratch_volume_id.as_deref())
                            == Some(v)
                    }
                    None => n.hello.session_id == node.hello.session_id,
                }
        })
        .fold((0u64, 0u64), |(u, w), n| {
            let unwritten = n
                .telemetry
                .scratch_reserved_bytes
                .saturating_sub(n.telemetry.scratch_written_bytes);
            (
                u.saturating_add(unwritten),
                w.saturating_add(n.telemetry.scratch_written_bytes),
            )
        });
    let vol_unacked_scratch: u64 = leases
        .values()
        .filter(|l| {
            let same_vol = match vol_id {
                Some(v) => l.volume_id.as_deref() == Some(v),
                None => l.worker_id == id && l.session_id == node.hello.session_id,
            };
            if !same_vol || l.scratch_bytes == 0 {
                return false;
            }
            if l.cancelled {
                return true;
            }
            nodes
                .get(&l.worker_id)
                .is_some_and(|grantor| l.report_seq_at_grant >= grantor.telemetry.report_seq)
        })
        .fold(0u64, |acc, l| acc.saturating_add(l.scratch_bytes));
    let reserve = if t.scratch_reserve_bytes > 0 {
        t.scratch_reserve_bytes
    } else {
        node.hello.scratch_reserve_bytes
    };
    let total = if t.scratch_total_bytes > 0 {
        t.scratch_total_bytes
    } else {
        node.hello.scratch_total_bytes
    };
    let current_scratch_avail = t
        .scratch_available_bytes
        .saturating_sub(reserve)
        .saturating_sub(vol_reported_unwritten)
        .saturating_sub(vol_unacked_scratch);
    let idle_scratch_limit = t
        .scratch_available_bytes
        .saturating_add(vol_reported_written)
        .saturating_sub(reserve)
        .min(total.saturating_sub(reserve));

    let mem_pressured = t.memory_pressure || t.wait_reason.as_deref() == Some("memory");
    let report_complete = t.report_seq > 0 && (demand.scratch_bytes == 0 || scratch_known);
    NodeBudget {
        demand,
        current_mem_avail_mb,
        idle_mem_limit_mb,
        slots_avail,
        idle_slots_limit: slots_total,
        scratch_known,
        current_scratch_avail,
        idle_scratch_limit,
        mem_pressured,
        report_complete,
    }
}

fn demand_for_batch(
    batch: &ComputeBatch,
    chunk: Option<&Chunk>,
    sec_hint: usize,
    threads: usize,
    safe_limit_bytes: u64,
) -> Result<ResourceDemand, ProtoError> {
    let min_scratch = chunk.map_or(0, |c| c.min_scratch_bytes);
    let idx = chunk.map_or(batch.cursor, |c| c.range.start);
    demand_for_batch_at(batch, idx, min_scratch, sec_hint, threads, safe_limit_bytes)
}

fn demand_for_batch_at(
    batch: &ComputeBatch,
    idx: usize,
    min_scratch: u64,
    sec_hint: usize,
    threads: usize,
    safe_limit_bytes: u64,
) -> Result<ResourceDemand, ProtoError> {
    if let Some(d) = batch.explicit_demand {
        return Ok(ResourceDemand {
            scratch_bytes: d.scratch_bytes.max(min_scratch),
            ..d
        });
    }
    let sec = if batch.market.securities == 0 {
        sec_hint
    } else {
        batch.market.securities
    };
    batch.input.with_memory_plan(idx, |req, memory_plan| {
        if let ComputeRequest::EvalGru(eval) = req {
            let days = batch.market.days(eval);
            let plan = batch.matrices.get(&idx);
            let projected = plan.map(|plan| plan.projected(req)).transpose()?;
            let (eval, attachments) = projected.as_ref().map_or((eval, 0), |(r, bytes)| (r, *bytes));
            let memory = memory_plan.estimate(eval, days, sec as u64, threads)?
                .saturating_add(attachments);
            let scratch = if matches!(&eval.task, GruEvalTask::CorrPairSpill { left, right } if left.0 != right.0) {
                corr_pair_scratch_bytes(days, sec as u64)?
            } else { 0 };
            return Ok(ResourceDemand {
                memory_mb: memory.div_ceil(1024 * 1024),
                scratch_bytes: scratch.max(min_scratch),
                combine_slots: 0,
                exact: false,
            });
        }
        Ok(request_demand(
            req,
            sec,
            batch.market.latest,
            min_scratch,
            safe_limit_bytes,
        ))
    }).unwrap_or_else(|| Ok(ResourceDemand::default()))
}

fn request_demand(
    req_ref: &ComputeRequest,
    sec_hint: usize,
    latest: Option<qsuite_core::TradeDate>,
    min_scratch: u64,
    safe_limit_bytes: u64,
) -> ResourceDemand {
    const MIB: u64 = 1024 * 1024;
    let training = |estimate: CombineResourceEstimate| ResourceDemand {
        memory_mb: estimate.private_bytes.div_ceil(MIB),
        scratch_bytes: estimate.scratch_bytes.max(min_scratch),
        combine_slots: estimate.combine_slots,
        exact: sec_hint > 0,
    };
    match req_ref {
        ComputeRequest::RunCombine(r) => {
            let days = estimate_trading_days(r.segment_start, r.segment_end, latest);
            training(r.estimate_resources(days, sec_hint, safe_limit_bytes))
        }
        ComputeRequest::RunCombineShard(r) => {
            training(r.estimate_resources(sec_hint, safe_limit_bytes))
        }
        ComputeRequest::FinalizeCombine(r) => {
            let mem_bytes = (r.blobs.len() as u64).saturating_mul(4);
            ResourceDemand {
                memory_mb: mem_bytes.div_ceil(MIB),
                scratch_bytes: min_scratch,
                combine_slots: 0,
                exact: false,
            }
        }
        ComputeRequest::PrepareCombine(_) => ResourceDemand {
            memory_mb: 0,
            scratch_bytes: min_scratch,
            combine_slots: 0,
            exact: false,
        },
        ComputeRequest::RunBacktest(r) => {
            let mem_bytes = estimate_backtest_memory_bytes(r, latest, sec_hint as u64);
            ResourceDemand {
                memory_mb: mem_bytes.div_ceil(MIB),
                scratch_bytes: min_scratch,
                combine_slots: 0,
                exact: false,
            }
        }
        ComputeRequest::ExportFactorScores(r) => {
            let mem_bytes = (r.blobs.len() as u64).saturating_add(64 * MIB);
            ResourceDemand {
                memory_mb: mem_bytes.div_ceil(MIB),
                scratch_bytes: min_scratch,
                combine_slots: 0,
                exact: false,
            }
        }
        ComputeRequest::ComputeMarketStats(_) => ResourceDemand {
            memory_mb: 64,
            scratch_bytes: min_scratch,
            combine_slots: 0,
            exact: false,
        },
        ComputeRequest::PrepareGru(_) => ResourceDemand {
            memory_mb: 0,
            scratch_bytes: min_scratch,
            combine_slots: 0,
            exact: false,
        },
        ComputeRequest::FinalizeGru(r) => {
            let mem_bytes = (r.blobs.len() as u64).saturating_mul(4);
            ResourceDemand {
                memory_mb: mem_bytes.div_ceil(MIB),
                scratch_bytes: min_scratch,
                combine_slots: 0,
                exact: false,
            }
        }
        ComputeRequest::RunGruTrain(r) => {
            let builtin = match r.gru_config.feature_set {
                qsuite_factor_types::gru::BuiltinFeatureSet::None => 0u64,
                qsuite_factor_types::gru::BuiltinFeatureSet::OhlcvBasic => 8,
                qsuite_factor_types::gru::BuiltinFeatureSet::PriceVolumeStd => 16,
            };
            let features = builtin.saturating_add(r.extra_factors.len() as u64).max(1);
            let autograd = (r.gru_config.gru.days_per_batch.max(1) as u64)
                .saturating_mul(sec_hint as u64)
                .saturating_mul(r.gru_config.seq_len.max(1) as u64)
                .saturating_mul(features)
                .saturating_mul(16);
            ResourceDemand {
                memory_mb: autograd.div_ceil(MIB),
                scratch_bytes: min_scratch,
                combine_slots: 0,
                exact: false,
            }
        }
        ComputeRequest::RunGruShard(r) => {
            let builtin = match r.gru_config.feature_set {
                qsuite_factor_types::gru::BuiltinFeatureSet::None => 0u64,
                qsuite_factor_types::gru::BuiltinFeatureSet::OhlcvBasic => 8,
                qsuite_factor_types::gru::BuiltinFeatureSet::PriceVolumeStd => 16,
            };
            let features = builtin.saturating_add(r.extra_factors.len() as u64).max(1);
            let autograd = (r.gru_config.gru.days_per_batch.max(1) as u64)
                .saturating_mul(sec_hint as u64)
                .saturating_mul(r.gru_config.seq_len.max(1) as u64)
                .saturating_mul(features)
                .saturating_mul(16);
            ResourceDemand {
                memory_mb: autograd.div_ceil(MIB),
                scratch_bytes: min_scratch,
                combine_slots: 0,
                exact: false,
            }
        }
        _ => ResourceDemand {
            memory_mb: 0,
            scratch_bytes: min_scratch,
            combine_slots: 0,
            exact: false,
        },
    }
}

fn hard_limit_error(demand: ResourceDemand, budgets: &[(u64, NodeBudget)]) -> ProtoError {
    let max_idle_mem = budgets
        .iter()
        .map(|(_, b)| b.idle_mem_limit_mb)
        .max()
        .unwrap_or(0);
    let max_idle_slots = budgets
        .iter()
        .map(|(_, b)| b.idle_slots_limit)
        .max()
        .unwrap_or(0);
    let max_idle_scratch = budgets
        .iter()
        .filter(|(_, b)| b.scratch_known)
        .map(|(_, b)| b.idle_scratch_limit)
        .max()
        .unwrap_or(0);
    let scratch_only = budgets.iter().all(|(_, b)| {
        b.demand.memory_mb <= b.idle_mem_limit_mb
            && b.demand.combine_slots <= b.idle_slots_limit
            && b.scratch_known
            && b.demand.scratch_bytes > b.idle_scratch_limit
    });
    let summary = format!(
        "no online node can jointly satisfy demand (mem={}MiB, slots={}, scratch={}B); \
         per-node idle max: mem={}MiB, slots={}, scratch={}B (nodes={})",
        demand.memory_mb,
        demand.combine_slots,
        demand.scratch_bytes,
        max_idle_mem,
        max_idle_slots,
        max_idle_scratch,
        budgets.len()
    );
    if scratch_only {
        ProtoError::InsufficientTemporaryDisk(summary)
    } else {
        ProtoError::ResourceLimitExceeded(summary)
    }
}

struct Choice {
    worker: u64,
    batch: u64,
    retry: Option<usize>,
    end: usize,
    estimate: f64,
    finish: f64,
    demand: ResourceDemand,
}

fn gru_batch_units(b: &ComputeBatch) -> Option<usize> {
    if b.input.is_ordered() {
        return None;
    }
    let ComputeRequest::RunGruTrain(r) = &b.input.payload else {
        return None;
    };
    if r.eval.end.is_some() {
        return None;
    }
    Some(gru_training_units_with_latest(
        &r.eval,
        &r.gru_config,
        b.market.latest,
    ))
}
fn pending_combine_shards(b: &ComputeBatch, is_ordered: bool, item_units: usize) -> Vec<usize> {
    if is_ordered && let Some(ordered) = &b.input.ordered {
        let guard = ordered.lock().unwrap();
        let mut shards = Vec::with_capacity(
            b.retries
                .len()
                .saturating_add(b.input.len().saturating_sub(b.cursor)),
        );
        for retry in &b.retries {
            let units = retry
                .range
                .clone()
                .filter_map(|i| guard.specs.get(i).map(|s| s.work_units.max(1)))
                .sum::<usize>()
                .max(1);
            shards.push(units);
        }
        for i in b.cursor..b.input.len() {
            if let Some(spec) = guard.specs.get(i) {
                shards.push(spec.work_units.max(1));
            }
        }
        if !shards.is_empty() {
            return shards;
        }
    }
    vec![item_units.max(1)]
}

fn aggregate_combine_finish(workers: &[(f64, f64)], pending_shards: &[usize]) -> f64 {
    let mut next_ready: Vec<(f64, f64)> = workers.to_vec();
    let mut finish = 0.0_f64;
    for &units in pending_shards {
        let u = units.max(1) as f64;
        let best = next_ready
            .iter_mut()
            .min_by(|a, b| (a.0 + u * a.1).total_cmp(&(b.0 + u * b.1)))
            .expect("non-empty workers");
        best.0 += u * best.1;
        finish = finish.max(best.0);
    }
    finish
}

impl ComputeScheduler {
    pub(super) fn forget_worker(&mut self, id: u64) {
        self.worker_perf.remove(&id);
    }
    fn observed_fetch_secs(&self, id: u64, session_id: &str) -> Option<f64> {
        self.worker_perf
            .get(&id)
            .filter(|p| p.session_id == session_id)
            .and_then(|p| p.fetch_secs)
    }
    fn observed_combine_fetch_secs(&self, id: u64, session_id: &str) -> Option<f64> {
        self.worker_perf
            .get(&id)
            .filter(|p| p.session_id == session_id)
            .and_then(|p| p.combine_fetch_secs.or(p.fetch_secs))
    }
    fn observed_combine_unit_wall(
        &self,
        id: u64,
        session_id: &str,
        bucket: CostBucket,
    ) -> Option<f64> {
        self.worker_perf
            .get(&id)
            .filter(|p| p.session_id == session_id)
            .and_then(|p| p.unit_wall_secs.get(&bucket).copied())
    }
    fn record_worker_perf(
        &mut self,
        worker_id: u64,
        session_id: &str,
        bucket: CostBucket,
        stats: ChunkExecStats,
        success: bool,
    ) {
        let entry = self
            .worker_perf
            .entry(worker_id)
            .or_insert_with(|| WorkerPerf {
                session_id: session_id.to_owned(),
                ..Default::default()
            });
        if entry.session_id != session_id {
            *entry = WorkerPerf {
                session_id: session_id.to_owned(),
                ..Default::default()
            };
        }
        let is_combine_train = matches!(
            bucket,
            CostBucket::CombineFoldSeed | CostBucket::CombineLinearFold
        );
        if stats.data_fetch_ms > 0 {
            let obs = (stats.data_fetch_ms as f64 / 1000.).clamp(0.01, 60.0);
            entry.fetch_secs = Some(match entry.fetch_secs {
                Some(prev) => 0.7 * prev + 0.3 * obs,
                None => obs,
            });
            // Keep combine training fetch EMA isolated from PrepareCombine (FieldSet::new()).
            if is_combine_train {
                entry.combine_fetch_secs = Some(match entry.combine_fetch_secs {
                    Some(prev) => 0.7 * prev + 0.3 * obs,
                    None => obs,
                });
            }
        }
        if success && is_combine_train && stats.completed_units > 0 && stats.worker_elapsed_ms > 0 {
            let compute_ms = stats
                .worker_elapsed_ms
                .saturating_sub(stats.data_fetch_ms)
                .saturating_sub(stats.memory_wait_ms)
                .saturating_sub(stats.queue_wait_ms);
            if compute_ms > 0 {
                let obs =
                    (compute_ms as f64 / 1000. / stats.completed_units as f64).clamp(0.001, 3600.0);
                entry
                    .unit_wall_secs
                    .entry(bucket)
                    .and_modify(|prev| *prev = 0.7 * *prev + 0.3 * obs)
                    .or_insert(obs);
            }
        }
    }
    fn fetch_secs(&self, b: &ComputeBatch, id: u64, n: &Node, is_combine: bool) -> f64 {
        self.fetch_secs_with_source(b, id, n, is_combine).0
    }
    fn fetch_secs_with_source(
        &self,
        b: &ComputeBatch,
        id: u64,
        n: &Node,
        is_combine: bool,
    ) -> (f64, observation::FetchSource) {
        // PrepareCombine registers panel_scope with FieldSet::new(), so warm_scopes
        // does not mean full combine factor panels are resident on the worker.
        if b.affinity == Some(id) {
            return (0., observation::FetchSource::WarmAffinity);
        }
        if !is_combine && n.telemetry.warm_scopes.contains(&b.scope) {
            return (0., observation::FetchSource::WarmScope);
        }
        let obs = if is_combine {
            self.observed_combine_fetch_secs(id, &n.hello.session_id)
        } else {
            self.observed_fetch_secs(id, &n.hello.session_id)
        };
        if let Some(obs) = obs {
            return (obs, observation::FetchSource::ObservedWorker);
        }
        let has_cold = self.cold_fetch_secs > 0.;
        let base = if has_cold { self.cold_fetch_secs } else { 0.05 };
        if !is_combine && !n.remote() {
            (
                base * 0.5,
                if has_cold {
                    observation::FetchSource::ColdGlobalLocalHalf
                } else {
                    observation::FetchSource::DefaultLocalHalf
                },
            )
        } else {
            (
                base,
                if has_cold {
                    observation::FetchSource::ColdGlobal
                } else {
                    observation::FetchSource::DefaultCold
                },
            )
        }
    }
    fn combine_unit_wall_secs(
        &self,
        id: u64,
        n: &Node,
        own_par: usize,
        bucket: CostBucket,
        unit_core_secs: f64,
        fallback_ref: Option<(f64, usize)>,
    ) -> f64 {
        if let Some(unit_wall) = self.observed_combine_unit_wall(id, &n.hello.session_id, bucket) {
            return unit_wall;
        }
        let own_par = own_par.max(1) as f64;
        if let Some((ref_unit_wall, ref_par)) = fallback_ref {
            return ref_unit_wall * (ref_par.max(1) as f64 / own_par);
        }
        unit_core_secs / own_par
    }
    #[expect(
        clippy::too_many_arguments,
        reason = "checks heterogeneous combine EFT against busy faster workers"
    )]
    fn should_wait_for_faster_combine_worker(
        &self,
        b: &ComputeBatch,
        item_idx: usize,
        is_ordered: bool,
        best: &Choice,
        best_queue: f64,
        best_fetch: f64,
        best_avoid_penalty: f64,
        idle_feasible: &[(u64, NodeBudget)],
        candidates_ids: &HashSet<u64>,
        nodes: &BTreeMap<u64, Node>,
        rejected: impl Fn(u64) -> Option<BlockedReason>,
        avoid: Option<u64>,
        reserved_for_starving: &HashMap<u64, u64>,
        bucket: CostBucket,
        unit_core_secs: f64,
    ) -> bool {
        if !b
            .input
            .with_request(item_idx, |req| combine_eft_parallelism(req, 1).is_some())
            .unwrap_or(false)
        {
            return false;
        }
        let item_units = if is_ordered {
            b.input.units(item_idx..item_idx + 1)
        } else {
            b.input.units(b.cursor..best.end)
        };
        let pending_shards = pending_combine_shards(b, is_ordered, item_units);
        let pending_units = pending_shards.iter().sum::<usize>().max(item_units.max(1));
        let par_for = |threads: usize| {
            b.input
                .with_request(item_idx, |req| combine_eft_parallelism(req, threads))
                .flatten()
                .unwrap_or(1)
        };
        let best_node = &nodes[&best.worker];
        let best_par = par_for(best_node.effective_threads());
        let best_obs =
            self.observed_combine_unit_wall(best.worker, &best_node.hello.session_id, bucket);

        let mut eligible = Vec::new();
        for &(fast_id, fast_budget) in idle_feasible {
            if fast_id == best.worker
                || candidates_ids.contains(&fast_id)
                || avoid == Some(fast_id)
                || rejected(fast_id).is_some()
                || reserved_for_starving
                    .get(&fast_id)
                    .is_some_and(|&owner| owner != b.batch_id)
            {
                continue;
            }
            let fast = &nodes[&fast_id];
            if !fast.active()
                || fast.telemetry.memory_pressure
                || fast.telemetry.wait_reason.as_deref() == Some("memory")
                || fast_budget.slots_avail >= fast_budget.demand.combine_slots
            {
                continue;
            }
            let fast_par = par_for(fast.effective_threads());
            let fast_obs = self.observed_combine_unit_wall(fast_id, &fast.hello.session_id, bucket);
            eligible.push((fast_id, fast, fast_par, fast_obs));
        }
        if eligible.is_empty() {
            return false;
        }
        let peer_ref = eligible
            .iter()
            .filter_map(|&(_, _, par, obs)| obs.map(|w| (par, w)))
            .max_by_key(|&(par, _)| par)
            .map(|(par, w)| (w, par));
        let best_fallback_ref = if best_obs.is_some() { None } else { peer_ref };
        let best_unit_wall = self.combine_unit_wall_secs(
            best.worker,
            best_node,
            best_par,
            bucket,
            unit_core_secs,
            best_fallback_ref,
        );
        let best_finish = best_queue
            + best_fetch
            + item_units.max(1) as f64 * best_unit_wall
            + best_avoid_penalty;
        let mut faster_workers = Vec::new();

        for (fast_id, fast, fast_par, fast_obs) in eligible {
            let fallback_ref = if fast_obs.is_some() {
                None
            } else {
                peer_ref.or_else(|| best_obs.map(|be| (be, best_par)))
            };
            let fast_unit_wall = self.combine_unit_wall_secs(
                fast_id,
                fast,
                fast_par,
                bucket,
                unit_core_secs,
                fallback_ref,
            );
            // Compute shortest remaining wall time until one tracked combine slot clears.
            let mut fast_wait: Option<f64> = None;
            let mut stalled = false;
            for lease in self.leases.values() {
                if lease.worker_id != fast_id
                    || lease.session_id != fast.hello.session_id
                    || lease.combine_slots == 0
                    || lease.cancelled
                {
                    continue;
                }
                let Some(p) = fast.pending.get(&lease.req_id) else {
                    continue;
                };
                let Some(load) = p.load else {
                    continue;
                };
                let active_match = self.batches.values().find_map(|ob| {
                    ob.active
                        .values()
                        .find(|a| a.worker == fast_id && a.req_id == lease.req_id)
                        .map(|a| (ob, a))
                });
                let inflight_dur = if let Some((ob, a)) = active_match {
                    if matches!(
                        a.cost_bucket,
                        CostBucket::CombineFoldSeed | CostBucket::CombineLinearFold
                    ) {
                        let a_units = ob.input.units(a.chunk.range.clone()).max(1);
                        let a_par = ob
                            .input
                            .with_request(a.chunk.range.start, |req| {
                                combine_eft_parallelism(req, fast.effective_threads())
                            })
                            .flatten()
                            .unwrap_or(fast_par);
                        let a_ref = if a.cost_bucket == bucket {
                            fallback_ref
                        } else {
                            None
                        };
                        a_units as f64
                            * self.combine_unit_wall_secs(
                                fast_id,
                                fast,
                                a_par,
                                a.cost_bucket,
                                a.chunk.estimate / a_units as f64,
                                a_ref,
                            )
                    } else {
                        load.estimate / load.threads.max(1) as f64
                    }
                } else {
                    load.estimate / load.threads.max(1) as f64
                };
                let t = &fast.telemetry;
                let elapsed = t
                    .request_running_ms
                    .get(&lease.req_id)
                    .filter(|_| t.report_seq > load.report_seq)
                    .map(|&ms| ms as f64 / 1000.);
                let rem = match elapsed {
                    None => inflight_dur,
                    Some(el) => {
                        let prog = t
                            .request_progress
                            .get(&lease.req_id)
                            .copied()
                            .filter(|v| v.is_finite() && *v > 0.);
                        if let Some(f) = prog {
                            estimate_remaining_core_secs(inflight_dur, el, Some(f), 1)
                        } else if el > inflight_dur * 2.0 {
                            stalled = true;
                            break;
                        } else {
                            (inflight_dur - el).max(inflight_dur.min(WORKER_REFILL_SECS * 0.5))
                        }
                    }
                };
                fast_wait = Some(fast_wait.map_or(rem, |prev| prev.min(rem)));
            }
            if stalled {
                continue;
            }
            let Some(fast_wait_secs) = fast_wait else {
                continue;
            };
            let fast_fetch = if b.active.values().any(|a| a.worker == fast_id) {
                0.
            } else {
                self.fetch_secs(b, fast_id, fast, true)
            };
            let fast_ready = fast_wait_secs + fast_fetch;
            if fast_ready + pending_units.max(1) as f64 * fast_unit_wall < best_finish {
                return true;
            }
            if fast_unit_wall < best_unit_wall {
                faster_workers.push((fast_ready, fast_unit_wall));
            }
        }
        faster_workers.len() >= 2
            && aggregate_combine_finish(&faster_workers, &pending_shards) < best_finish
    }
    pub fn load(pool: &SqlitePool) -> crate::Result<Self> {
        let mut db = pool.read();
        let tx = db.transaction()?;
        let costs = TaskStore::get_compute_cost_stats_in(&tx)?
            .into_iter()
            .filter(|r| {
                r.cost_version == VERSION
                    && r.ema_core_secs_per_unit.is_finite()
                    && r.ema_core_secs_per_unit > 0.
            })
            .map(|r| (r.compute_kind.clone(), r))
            .collect();
        Ok(Self {
            costs,
            ..Default::default()
        })
    }
    fn unit(&self, kind: impl Into<CostBucket>) -> f64 {
        let bucket = kind.into();
        self.costs
            .get(&bucket.key())
            .map_or_else(|| bucket.cold().1, |r| r.ema_core_secs_per_unit)
    }
    fn sample(&mut self, kind: impl Into<CostBucket>, stats: ChunkExecStats) -> bool {
        let bucket = kind.into();
        let actual = stats.compute_core_secs;
        if stats.completed_units == 0 || !actual.is_finite() || actual <= 0. {
            return false;
        }
        if bucket == CostBucket::Kind(ComputeKind::RunBacktest)
            && stats.completed_units < MIN_BACKTEST_EMA_DAYS
        {
            return false;
        }
        let key = bucket.key();
        let (unit, initial) = bucket.cold();
        let r = self
            .costs
            .entry(key.clone())
            .or_insert_with(|| ComputeCostStat {
                compute_kind: key,
                cost_version: VERSION,
                work_unit: unit.into(),
                sample_count: 0,
                ema_core_secs_per_unit: initial,
                updated_at: String::new(),
            });
        let mut observed = actual / stats.completed_units as f64;
        if bucket == CostBucket::Kind(ComputeKind::RunBacktest) && r.sample_count > 0 {
            let lo = r.ema_core_secs_per_unit / BACKTEST_OUTLIER_FACTOR;
            let hi = r.ema_core_secs_per_unit * BACKTEST_OUTLIER_FACTOR;
            observed = observed.clamp(lo, hi);
        }
        r.ema_core_secs_per_unit = 0.9 * r.ema_core_secs_per_unit + 0.1 * observed;
        r.updated_at = Utc::now().to_rfc3339();
        r.sample_count += 1;
        true
    }
    pub fn fits(&self, task: WorkloadId, bytes: usize, new: bool) -> bool {
        self.rejection(task, bytes, new).is_none()
    }
    pub fn rejection(&self, task: WorkloadId, bytes: usize, new: bool) -> Option<&'static str> {
        let mut total = bytes;
        let mut own = bytes;
        let mut count = 0;
        let mut screen_groups = HashSet::new();
        for b in self.batches.values() {
            total += b.bytes;
            if b.task_id == task {
                own += b.bytes;
                if let Some(g) = b.screen_group {
                    if screen_groups.insert(g) {
                        count += 1;
                    }
                } else {
                    count += 1;
                }
            }
        }
        if total > GLOBAL_BYTES || own > TASK_BYTES {
            Some("bytes")
        } else if new && (count >= PER_TASK || self.batches.len() >= GLOBAL) {
            Some("batches")
        } else {
            None
        }
    }
    pub fn debit_forecast_item(
        &mut self,
        task_id: WorkloadId,
        run_epoch: i64,
        kind: ComputeKind,
        units: usize,
        parallelism_delta: usize,
    ) {
        if let Some(id) = task_id.task_id() {
            let mut rem = units;
            for f in self.forecasts.values_mut() {
                if rem == 0 {
                    break;
                }
                if f.task_id == id && f.run_epoch == run_epoch && f.spec.kind == kind && f.units > 0
                {
                    let take = rem.min(f.units);
                    f.units = f.units.saturating_sub(take);
                    rem = rem.saturating_sub(take);
                    if matches!(
                        f.spec.kind,
                        ComputeKind::RunGruTrain
                            | ComputeKind::RunCombine
                            | ComputeKind::RunBacktest
                            | ComputeKind::EvalSingleFactor
                            | ComputeKind::EvalCombine
                            | ComputeKind::EvalGru
                            | ComputeKind::RankCorrelation
                    ) {
                        f.max_parallelism = f.max_parallelism.saturating_sub(parallelism_delta);
                    }
                }
            }
        }
    }
    pub fn submit(&mut self, b: ComputeBatch, priority: TaskPriority) {
        if !b.input.is_ordered()
            && let Some(id) = b.task_id.task_id()
        {
            let kind = b.input.payload.kind();
            let mut rem = gru_batch_units(&b).unwrap_or(b.input.work_units);
            for f in self.forecasts.values_mut() {
                if rem == 0 {
                    break;
                }
                if f.task_id == id
                    && f.run_epoch == b.run_epoch
                    && f.spec.kind == kind
                    && f.units > 0
                {
                    let take = rem.min(f.units);
                    f.units = f.units.saturating_sub(take);
                    rem = rem.saturating_sub(take);
                    if matches!(
                        kind,
                        ComputeKind::RunGruTrain
                            | ComputeKind::RunCombine
                            | ComputeKind::RunBacktest
                            | ComputeKind::EvalSingleFactor
                            | ComputeKind::EvalCombine
                            | ComputeKind::EvalGru
                            | ComputeKind::RankCorrelation
                    ) {
                        f.max_parallelism = f.max_parallelism.saturating_sub(1);
                    }
                }
            }
        }
        self.flows.entry(b.task_id.flow_key()).or_default().weight = weight(priority);
        self.batches.insert(b.batch_id, b);
    }
    /// Use the worker's pool size, not the number of nodes, for the peak
    /// concurrent projections. Recompute after each bisection until a node
    /// fits. A full cluster should finish its current work before spilling.
    fn budgets(
        &mut self,
        bid: u64,
        retry: Option<usize>,
        eligible: &[u64],
        nodes: &BTreeMap<u64, Node>,
        now: Instant,
    ) -> Result<Vec<(u64, NodeBudget)>, ProtoError> {
        let batch = self.batches.get_mut(&bid).unwrap();
        let idx = retry.map_or(batch.cursor, |i| batch.retries[i].range.start);
        // Reconsider this pair when capacity changes. The only available
        // disk might be full while another node can hold both panels.
        let mut reconsider = batch.spilling(idx) && !eligible.is_empty();
        let mut ram_fallback = None;
        let training =
            batch.input.kind() == ComputeKind::RunCombine && batch.explicit_demand.is_none();
        if reconsider {
            batch.matrices.get_mut(&idx).unwrap().set_spill(false);
        }
        loop {
            let chunk = retry.map(|i| &batch.retries[i]);
            let mut budgets = Vec::with_capacity(eligible.len());
            let mut sizes = HashMap::new();
            for &id in eligible {
                let node = &nodes[&id];
                let threads = node.hello.compute_threads.max(1);
                // Only combination training varies with the worker's spill threshold.
                let safe = if training {
                    node.hello.static_safe_limit_bytes()
                } else {
                    0
                };
                let demand = match sizes.entry((threads, safe)) {
                    std::collections::hash_map::Entry::Occupied(e) => *e.get(),
                    std::collections::hash_map::Entry::Vacant(e) => *e.insert(demand_for_batch(
                        batch,
                        chunk,
                        self.security_count_hint,
                        threads,
                        safe,
                    )?),
                };
                let mut budget = node_budget(id, node, nodes, &self.leases, demand);
                if let Some(cap) = batch
                    .matrices
                    .get(&idx)
                    .and_then(|p| p.tile_limit(id, &node.hello.session_id))
                {
                    budget.idle_mem_limit_mb = budget.idle_mem_limit_mb.min(cap);
                    budget.current_mem_avail_mb = budget.current_mem_avail_mb.min(cap);
                }
                budgets.push((id, budget));
            }
            if let Some(ram) = ram_fallback {
                if budgets.iter().any(|(id, b)| {
                    b.now_fits()
                        && chunk.is_none_or(|c| c.blocked(*id, &nodes[id], now, true).is_none())
                }) {
                    return Ok(budgets);
                }
                batch.matrices.get_mut(&idx).unwrap().set_spill(false);
                return Ok(ram);
            }
            if reconsider {
                reconsider = false;
                if !budgets.iter().any(|(id, b)| {
                    b.now_fits()
                        && chunk.is_none_or(|c| c.blocked(*id, &nodes[id], now, false).is_none())
                }) {
                    batch.matrices.get_mut(&idx).unwrap().set_spill(true);
                    continue;
                }
            }
            if budgets.is_empty() {
                return Ok(budgets);
            }
            if budgets.iter().any(|(_, b)| b.now_fits()) {
                // Don't make every sibling pay for the same failed load.
                // Try scratch first only if all eligible sessions declined
                // a similar singleton and a disk-backed tile is possible.
                if batch.matrices.get(&idx).is_some_and(|plan| {
                    budgets.iter().all(|(id, b)| {
                        plan.prefers_spill(*id, &nodes[id].hello.session_id, b.demand.memory_mb)
                    })
                }) && batch.shrink_matrix(idx, true)
                {
                    ram_fallback = Some(budgets);
                    continue;
                }
                return Ok(budgets);
            }
            let no_idle_fit = budgets.iter().all(|(_, b)| !b.idle_fits());
            let idle_memory_shortage = budgets.iter().any(|(id, b)| {
                nodes[id].pending.is_empty() && b.current_mem_avail_mb < b.demand.memory_mb
            });
            // A worker can be otherwise idle yet below its theoretical idle
            // limit because of non-evictable allocations. Do not wait forever
            // for those bytes when a disk-backed pair would already fit.
            if !(no_idle_fit || idle_memory_shortage) || !batch.shrink_matrix(idx, true) {
                return Ok(budgets);
            }
        }
    }

    #[cfg(test)]
    fn next(
        &mut self,
        nodes: &mut BTreeMap<u64, Node>,
        local: bool,
        now: Instant,
    ) -> Result<Option<Choice>, ProtoError> {
        self.next_observed(nodes, local, now, None)
    }

    fn next_observed(
        &mut self,
        nodes: &mut BTreeMap<u64, Node>,
        local: bool,
        now: Instant,
        mut rank_obs: Option<&mut observation::RankPlacementCapture>,
    ) -> Result<Option<Choice>, ProtoError> {
        if let Some(cap) = rank_obs.as_deref_mut() {
            cap.reset_gap_threads();
        }
        let gaps: BTreeMap<_, _> = nodes
            .iter_mut()
            .filter(|(_, n)| local || n.remote())
            .filter_map(|(&id, n)| {
                #[cfg(test)]
                count_next(|c| c.gap += 1);
                let (threads, gap) = n.gap_with_threads();
                if let Some(cap) = rank_obs.as_deref_mut() {
                    cap.push_gap_threads(id, threads.min(u32::MAX as usize) as u32);
                }
                gap.map(|g| (id, g))
            })
            .collect();
        let mut choices: HashMap<FlowKey, Choice> = HashMap::new();
        // Reserve in wait order. Draining a worker can free memory or scratch,
        // but withholding unrelated work cannot free an occupied training slot.
        let mut reserved_for_starving: HashMap<u64, u64> = HashMap::new();
        let mut starving: Vec<(Instant, u64)> = self
            .batches
            .values()
            .filter_map(|b| {
                if b.prefetch
                    || b.backpressure_paused
                    || b.hard_error.is_some()
                    || !b.active.is_empty()
                {
                    return None;
                }
                let since = b.wait_started_at?;
                (now.saturating_duration_since(since) >= self.starvation_threshold)
                    .then_some((since, b.batch_id))
            })
            .collect();
        starving.sort_by_key(|&(t, id)| (t, id));
        for (_, bid) in starving {
            let b = &self.batches[&bid];
            let retry = b.retry(now);
            if retry.is_none() && !b.can_advance_cursor(b.input.ordered_enqueued()) {
                continue;
            }
            let c = retry.map(|i| &b.retries[i]);
            let is_ordered = b.input.is_ordered();
            let ordered_spec = is_ordered
                .then(|| {
                    let idx = c.map_or(b.cursor, |chunk| chunk.range.start);
                    b.input.ordered_spec(idx)
                })
                .flatten();
            let candidate_node = nodes
                .iter()
                .filter(|(id, n)| {
                    !reserved_for_starving.contains_key(*id)
                        && c.is_none_or(|c| {
                            c.blocked(**id, n, now, b.spilling(c.range.start)).is_none()
                        })
                        && n.usable(local)
                        && b.pinned_worker.is_none_or(|target| **id == target)
                        && if let Some(spec) = &ordered_spec {
                            n.hello.capabilities.supports_ordered_item(spec)
                        } else {
                            n.hello.capabilities.supports(&b.input.payload)
                        }
                })
                .filter_map(|(id, n)| {
                    let demand = demand_for_batch(
                        b,
                        c,
                        self.security_count_hint,
                        n.hello.compute_threads,
                        n.hello.static_safe_limit_bytes(),
                    )
                    .ok()?;
                    Some((*id, node_budget(*id, n, nodes, &self.leases, demand)))
                })
                .filter(|(_, budget)| {
                    budget.idle_fits() && budget.slots_avail >= budget.demand.combine_slots
                })
                // Claim a slot we can dispatch to before draining another node.
                .min_by_key(|(id, budget)| {
                    (
                        !budget.now_fits(),
                        self.surplus.contains(id),
                        !gaps.contains_key(id),
                    )
                });
            if let Some((wid, _)) = candidate_node {
                reserved_for_starving.insert(wid, bid);
            }
        }
        // Within a flow, use spare capacity for prefetch only after checking
        // foreground batches. The flow's service weight and accounting are unchanged.
        // Prioritize non-streaming nested child batches (e.g. CurateScreen submitted inside
        // CurateInspect's on_chunk callback) over outer streaming batches of the same flow,
        // and skip any streaming batch currently blocked on channel backpressure.
        let mut batch_ids: Vec<u64> = {
            let mut refs: Vec<&ComputeBatch> = self.batches.values().collect();
            refs.sort_by_key(|b| (b.prefetch, b.streaming, b.batch_id));
            refs.into_iter().map(|b| b.batch_id).collect()
        };
        let cloud_enabled = self.cloud_enabled;
        let mut traced_choice = false;
        for bid in batch_ids.drain(..) {
            let b = &self.batches[&bid];
            let obs_this = rank_obs.as_ref().is_some_and(|c| c.target_batch == bid);
            if let Some(s) = &b.scan {
                s.first.get_or_init(Instant::now);
            }
            if b.backpressure_paused || b.hard_error.is_some() {
                if obs_this && let Some(cap) = rank_obs.as_deref_mut() {
                    cap.captured = true;
                    cap.is_ordered = b.input.is_ordered();
                    cap.batch_len = b.input.len();
                    cap.local_enabled = local;
                    cap.cold_fetch_secs = self.cold_fetch_secs;
                    cap.outcome = if b.hard_error.is_some() {
                        observation::RankFrameOutcome::HardError
                    } else {
                        observation::RankFrameOutcome::Paused
                    };
                }
                continue;
            }
            let flow_key = b.task_id.flow_key();
            if choices.contains_key(&flow_key) {
                if let Some(s) = &b.scan {
                    s.same.fetch_add(1, Ordering::Relaxed);
                }
                if obs_this && let Some(cap) = rank_obs.as_deref_mut() {
                    cap.captured = true;
                    cap.is_ordered = b.input.is_ordered();
                    cap.batch_len = b.input.len();
                    cap.local_enabled = local;
                    cap.cold_fetch_secs = self.cold_fetch_secs;
                    cap.outcome = observation::RankFrameOutcome::SameFlow;
                }
                continue;
            }
            let retry = b.retry(now);
            let is_ordered = b.input.is_ordered();
            if retry.is_none() {
                let enqueued = b.input.ordered_enqueued();
                if !b.can_advance_cursor(enqueued) {
                    // retry(None) already established that no retry is due.
                    // Reuse the cursor check's queue snapshot under this lock.
                    if let Some(s) = &b.scan
                        && b.active.is_empty()
                        && !b.retries.is_empty()
                        && b.cursor >= enqueued
                    {
                        s.backoff.fetch_add(1, Ordering::Relaxed);
                    }
                    if obs_this && let Some(cap) = rank_obs.as_deref_mut() {
                        cap.captured = true;
                        cap.is_ordered = is_ordered;
                        cap.batch_len = b.input.len();
                        cap.local_enabled = local;
                        cap.cold_fetch_secs = self.cold_fetch_secs;
                        if !b.retries.is_empty() && b.cursor >= enqueued {
                            cap.outcome = observation::RankFrameOutcome::Backoff;
                            cap.is_retry = Some(true);
                            if b.retries.len() == 1 {
                                let ch = &b.retries[0];
                                cap.chunk_id = Some(ch.chunk_id);
                                cap.range_start = Some(ch.range.start);
                                cap.range_end = Some(ch.range.end);
                                cap.memory_retry = Some(ch.memory_retry);
                                cap.busy_retries = Some(ch.busy_retries);
                                cap.avoid_worker = ch.avoid;
                            } else {
                                cap.chunk_id = None;
                                cap.range_start = None;
                                cap.range_end = None;
                                cap.memory_retry = None;
                                cap.busy_retries = None;
                                cap.avoid_worker = None;
                            }
                        } else if b.cursor >= enqueued {
                            cap.outcome = observation::RankFrameOutcome::NoReadyItem;
                            cap.is_retry = Some(false);
                            cap.chunk_id = None;
                            cap.range_start = None;
                            cap.range_end = None;
                            cap.memory_retry = None;
                            cap.busy_retries = None;
                            cap.avoid_worker = None;
                        } else {
                            cap.outcome = observation::RankFrameOutcome::BufferWatermark;
                            cap.is_retry = Some(false);
                            cap.memory_retry = Some(false);
                            cap.busy_retries = Some(0);
                            cap.avoid_worker = None;
                            cap.chunk_id = Some(b.cursor as u64);
                            cap.range_start = Some(b.cursor);
                            cap.range_end = is_ordered.then(|| b.cursor.saturating_add(1));
                        }
                    }
                    continue;
                }
            }
            let c = retry.map(|i| &b.retries[i]);
            let ordered_spec = is_ordered
                .then(|| {
                    let idx = c.map_or(b.cursor, |chunk| chunk.range.start);
                    b.input.ordered_spec(idx)
                })
                .flatten();
            if is_ordered && ordered_spec.is_none() {
                if obs_this && let Some(cap) = rank_obs.as_deref_mut() {
                    cap.captured = true;
                    cap.is_ordered = is_ordered;
                    cap.batch_len = b.input.len();
                    cap.local_enabled = local;
                    cap.cold_fetch_secs = self.cold_fetch_secs;
                    cap.outcome = observation::RankFrameOutcome::MissingSpec;
                }
                continue;
            }
            if obs_this && let Some(cap) = rank_obs.as_deref_mut() {
                cap.captured = true;
                cap.is_ordered = is_ordered;
                cap.batch_len = b.input.len();
                cap.local_enabled = local;
                cap.cold_fetch_secs = self.cold_fetch_secs;
                cap.is_retry = Some(c.is_some());
                cap.memory_retry = Some(c.is_some_and(|ch| ch.memory_retry));
                cap.busy_retries = Some(c.map_or(0, |ch| ch.busy_retries));
                cap.avoid_worker = c.and_then(|ch| ch.avoid);
                let idx = c.map_or(b.cursor, |ch| ch.range.start);
                cap.chunk_id = Some(c.map_or(b.cursor as u64, |ch| ch.chunk_id));
                cap.range_start = Some(idx);
                cap.range_end = Some(c.map_or(b.cursor.saturating_add(1), |ch| ch.range.end));
                cap.tile = None;
                cap.reset_eval_buffers();
            }
            let eligible_ids: Vec<_> = nodes
                .iter()
                .filter_map(|(&id, n)| {
                    #[cfg(test)]
                    count_next(|c| c.capable += 1);
                    let capable = ordered_spec.as_ref().map_or_else(
                        || n.hello.capabilities.supports(&b.input.payload),
                        |spec| n.hello.capabilities.supports_ordered_item(spec),
                    );
                    #[cfg(test)]
                    count_next(|c| c.usable += 1);
                    let active = n.active();
                    let usable = active && (local || n.remote());
                    let mut ineligible = None;
                    let eligible = if !usable {
                        ineligible = Some(if !active {
                            observation::CandidateState::IneligibleDraining
                        } else {
                            observation::CandidateState::IneligibleLocalDisabled
                        });
                        false
                    } else {
                        #[cfg(test)]
                        count_next(|c| c.pinned_check += 1);
                        if !b.pinned_worker.is_none_or(|target| id == target) {
                            ineligible = Some(observation::CandidateState::IneligiblePinned);
                            false
                        } else if !capable {
                            ineligible = Some(observation::CandidateState::IneligibleCapability);
                            false
                        } else {
                            true
                        }
                    };
                    if obs_this && let Some(cap) = rank_obs.as_deref_mut() {
                        cap.push_node(observation::NodeScalar {
                            worker_id: id,
                            kind: n.hello.kind,
                            state: ineligible
                                .unwrap_or(observation::CandidateState::EligiblePendingBudget),
                        });
                    }
                    eligible.then_some(id)
                })
                .collect();
            let eligible_budgets = match self.budgets(bid, retry, &eligible_ids, nodes, now) {
                Ok(budgets) => budgets,
                Err(error) => {
                    if obs_this && let Some(cap) = rank_obs.as_deref_mut() {
                        cap.outcome = observation::RankFrameOutcome::HardError;
                    }
                    self.batches.get_mut(&bid).unwrap().hard_error = Some(error);
                    continue;
                }
            };
            let b = &self.batches[&bid];
            let c = retry.map(|i| &b.retries[i]);
            let rejected = |id| {
                #[cfg(test)]
                count_next(|c| c.rejected += 1);
                c.and_then(|chunk| {
                    chunk.blocked(id, &nodes[&id], now, b.spilling(chunk.range.start))
                })
            };
            let idle_feasible: Vec<_> = eligible_budgets
                .iter()
                .copied()
                .filter(|&(id, budget)| {
                    let excluded_idle = budget.idle_rejection();
                    let fits = excluded_idle.is_none();
                    if obs_this && let Some(cap) = rank_obs.as_deref_mut() {
                        cap.push_budget(observation::BudgetScalar {
                            worker_id: id,
                            demand_memory_mb: budget.demand.memory_mb,
                            current_mem_avail_mb: budget.current_mem_avail_mb,
                            idle_mem_limit_mb: budget.idle_mem_limit_mb,
                            mem_pressured: budget.mem_pressured,
                            excluded_idle,
                        });
                    }
                    fits
                })
                .collect();
            let memory_retry = c.is_some_and(|c| c.memory_retry);
            let exact = !is_ordered && matches!(b.input.payload, ComputeRequest::ExactDedup(_));
            let check_admit = |id: u64, budget: NodeBudget| -> observation::GapOutcome {
                #[cfg(test)]
                count_next(|c| c.can_admit += 1);
                if let Some(rej) = budget.now_rejection() {
                    return rej;
                }
                if let Some(reason) = rejected(id) {
                    return match reason {
                        BlockedReason::Memory => observation::GapOutcome::ExcludedRejectedMemory,
                        BlockedReason::TemporaryDisk => {
                            observation::GapOutcome::ExcludedRejectedDisk
                        }
                        BlockedReason::Slot => observation::GapOutcome::ExcludedRejectedSlot,
                        BlockedReason::Worker => observation::GapOutcome::ExcludedRejectedWorker,
                    };
                }
                #[cfg(test)]
                count_next(|c| c.starving_check += 1);
                if reserved_for_starving
                    .get(&id)
                    .is_none_or(|&owner| owner == bid)
                {
                    observation::GapOutcome::Admitted
                } else {
                    observation::GapOutcome::ExcludedStarvingReserved
                }
            };
            let can_admit = |id: u64, budget: NodeBudget| {
                check_admit(id, budget) == observation::GapOutcome::Admitted
            };
            // Unrelated long requests can keep a retained node's refill window
            // closed despite enough free memory. Keep bursts concentrated while
            // a retained node can take work or is already advancing this batch,
            // except when an indivisible multi-core mounted backtest or combine
            // task/shard can run wider on an already-online idle surplus worker
            // (letting EFT pick).
            let item_idx = c.map_or(b.cursor, |chunk| chunk.range.start);
            let is_combine = b
                .input
                .with_request(item_idx, |req| combine_eft_parallelism(req, 1).is_some())
                .unwrap_or(false);
            let wider_par_for = |threads: usize| -> Option<usize> {
                if !is_ordered
                    && matches!(&b.input.payload, ComputeRequest::RunBacktest(r) if r.estimated_parallelism() > 1)
                {
                    return Some(threads.min(b.input.max_parallelism));
                }
                b.input
                    .with_request(item_idx, |req| combine_eft_parallelism(req, threads))
                    .flatten()
            };
            let surplus_wider = !self.surplus.is_empty() && {
                let best_retained_par = idle_feasible
                    .iter()
                    .filter(|(id, budget)| {
                        !self.surplus.contains(id)
                            && can_admit(*id, *budget)
                            && gaps.contains_key(id)
                    })
                    .filter_map(|(id, _)| wider_par_for(nodes[id].effective_threads()))
                    .max()
                    .unwrap_or(0);
                self.surplus.iter().any(|id| {
                    gaps.contains_key(id)
                        && idle_feasible
                            .iter()
                            .any(|(fid, budget)| fid == id && can_admit(*fid, *budget))
                        && wider_par_for(nodes[id].effective_threads())
                            .is_some_and(|p| p > best_retained_par)
                })
            };
            let concentrate = !memory_retry
                && !exact
                && !surplus_wider
                && !self.surplus.is_empty()
                && idle_feasible.iter().any(|(id, budget)| {
                    !self.surplus.contains(id)
                        && can_admit(*id, *budget)
                        && (gaps.contains_key(id) || b.active.values().any(|a| a.worker == *id))
                });
            let in_dispatch_pool = |id: &u64| {
                #[cfg(test)]
                count_next(|c| c.in_dispatch_pool += 1);
                !concentrate || !self.surplus.contains(id)
            };
            if obs_this && let Some(cap) = rank_obs.as_deref_mut() {
                cap.concentrate = Some(concentrate);
                cap.gaps_scanned = true;
            }
            let mut candidates: Vec<_> = gaps
                .iter()
                .filter(|&(id, &(gap, queue))| {
                    let in_pool = in_dispatch_pool(id);
                    let mut outcome = if in_pool {
                        observation::GapOutcome::NotIdleFeasible
                    } else {
                        observation::GapOutcome::ExcludedSurplusConcentrated
                    };
                    let keep = in_pool
                        && idle_feasible.iter().any(|(fid, budget)| {
                            #[cfg(test)]
                            count_next(|c| c.any_budget_elem_cmp += 1);
                            if fid != id {
                                return false;
                            }
                            let o = check_admit(*fid, *budget);
                            outcome = o;
                            o == observation::GapOutcome::Admitted
                        });
                    if obs_this && let Some(cap) = rank_obs.as_deref_mut() {
                        cap.push_gap_visit(observation::GapVisitScalar {
                            worker_id: *id,
                            gap_secs: gap,
                            queue_secs: queue,
                            in_dispatch_pool: in_pool,
                            outcome,
                        });
                    }
                    keep
                })
                .collect();
            if candidates.is_empty() {
                if let Some(s) = &b.scan {
                    let counter = if eligible_ids.is_empty() {
                        &s.empty
                    } else {
                        &s.busy
                    };
                    counter.fetch_add(1, Ordering::Relaxed);
                }
                if obs_this && let Some(cap) = rank_obs.as_deref_mut() {
                    cap.outcome = if eligible_ids.is_empty() {
                        observation::RankFrameOutcome::NoEligibleNodes
                    } else {
                        observation::RankFrameOutcome::NoCandidate
                    };
                }
                if !eligible_budgets.is_empty() {
                    let demand = eligible_budgets
                        .iter()
                        .map(|(_, bg)| bg.demand)
                        .min_by_key(|d| d.memory_mb)
                        .unwrap();
                    // A pinned history frame is owned by the outer shard loop.
                    // Let it bisect or choose another replica instead of waiting
                    // here for a particular worker while holding the frame.
                    if b.screen_group.is_some()
                        && b.pinned_worker.is_some()
                        && eligible_budgets.iter().all(|(_, bg)| {
                            bg.current_mem_avail_mb < bg.demand.memory_mb || !bg.idle_fits()
                        })
                    {
                        self.batches.get_mut(&bid).unwrap().hard_error =
                            Some(ProtoError::InsufficientMemory(
                                "screen frame exceeds worker capacity".into(),
                            ));
                        continue;
                    }
                    let all_complete = eligible_budgets.iter().all(|(_, bg)| bg.report_complete);
                    let chunk_range = c.map_or(b.cursor..b.cursor + 1, |ch| ch.range.clone());
                    let splittable = b.input.split_point(&chunk_range).is_some();
                    if idle_feasible.is_empty()
                        && all_complete
                        && !cloud_enabled
                        && !splittable
                        && (b.task_id.task_id().is_none() || b.pinned_worker.is_some())
                    {
                        let err = hard_limit_error(demand, &eligible_budgets);
                        if obs_this && let Some(cap) = rank_obs.as_deref_mut() {
                            cap.outcome = observation::RankFrameOutcome::HardError;
                        }
                        let bm = self.batches.get_mut(&bid).unwrap();
                        bm.hard_error = Some(err);
                        bm.blocked_reason = None;
                        bm.wait_started_at = None;
                        continue;
                    }
                    let check_set = if idle_feasible.is_empty() {
                        &eligible_budgets
                    } else {
                        &idle_feasible
                    };
                    let declined = check_set
                        .iter()
                        .filter(|(_, bg)| bg.now_fits())
                        .find_map(|(id, _)| rejected(*id));
                    let mut scratch_candidates = check_set
                        .iter()
                        .filter(|(_, bg)| {
                            bg.slots_avail >= bg.demand.combine_slots
                                && bg.current_mem_avail_mb >= bg.demand.memory_mb
                        })
                        .peekable();
                    let blocked = if declined.is_some() {
                        declined
                    } else if demand.combine_slots > 0
                        && check_set
                            .iter()
                            .all(|(_, bg)| bg.slots_avail < demand.combine_slots)
                    {
                        Some(BlockedReason::Slot)
                    } else if (demand.scratch_bytes > 0 || demand.combine_slots > 0)
                        && scratch_candidates.peek().is_some()
                        && scratch_candidates.all(|(_, bg)| {
                            bg.demand.scratch_bytes > 0
                                && (!bg.scratch_known
                                    || bg.current_scratch_avail < bg.demand.scratch_bytes)
                        })
                    {
                        Some(BlockedReason::TemporaryDisk)
                    } else if idle_feasible.is_empty()
                        || (demand.memory_mb > 0
                            && check_set.iter().all(|(_, bg)| {
                                bg.current_mem_avail_mb < bg.demand.memory_mb || bg.mem_pressured
                            }))
                        || (!idle_feasible.is_empty()
                            && check_set.iter().all(|(_, bg)| bg.mem_pressured))
                    {
                        Some(BlockedReason::Memory)
                    } else {
                        Some(BlockedReason::Worker)
                    };
                    if obs_this && let Some(cap) = rank_obs.as_deref_mut() {
                        cap.blocked_reason = blocked.map(BlockedReason::as_str);
                    }
                    let bm = self.batches.get_mut(&bid).unwrap();
                    bm.blocked_reason = blocked;
                    bm.shortage = blocked
                        .filter(|reason| *reason != BlockedReason::Worker)
                        .map(|_| demand);
                    if blocked.is_some() {
                        bm.wait_started_at.get_or_insert(now);
                    }
                }
                continue;
            }
            let eligible_slots_for_ordered =
                if is_ordered && retry.is_none() && b.cursor > b.delivered {
                    Some(
                        nodes
                            .iter()
                            .filter(|(id, n)| {
                                in_dispatch_pool(id) && n.usable(local) && eligible_ids.contains(id)
                            })
                            .map(|(_, n)| n.effective_threads())
                            .sum::<usize>(),
                    )
                } else {
                    None
                };
            {
                let bm = self.batches.get_mut(&bid).unwrap();
                bm.blocked_reason = None;
                bm.shortage = None;
                bm.hard_error = None;
            }
            let b = &self.batches[&bid];
            let c = retry.map(|i| &b.retries[i]);
            if let Some(eligible_slots) = eligible_slots_for_ordered {
                let lookahead_cap = eligible_slots.saturating_mul(2).max(2);
                if b.active.len().saturating_add(b.buffered_result_count) >= lookahead_cap {
                    if obs_this && let Some(cap) = rank_obs.as_deref_mut() {
                        cap.outcome = observation::RankFrameOutcome::LookaheadCap;
                    }
                    continue;
                }
            }
            if exact && b.pinned_worker.is_none() && !memory_retry {
                let available = dedup_workers(nodes, local, ComputeKind::ExactDedup);
                candidates.retain(|(id, _)| available(&nodes[id]));
                let Some(minimum) = candidates
                    .iter()
                    .map(|(id, _)| nodes[id].assigned_waves())
                    .min()
                else {
                    continue;
                };
                if minimum >= MAX_EXACT_WAVES {
                    continue;
                }
                candidates.retain(|(id, _)| nodes[id].assigned_waves() == minimum);
            }
            if memory_retry {
                let score = |id: u64| {
                    #[cfg(test)]
                    count_next(|c| c.memory_retry_score += 1);
                    let n = &nodes[&id];
                    let t = &n.telemetry;
                    let limit = if t.memory_safe_limit_mb == 0 {
                        n.hello.memory_limit_mb
                    } else {
                        t.memory_safe_limit_mb.min(n.hello.memory_limit_mb)
                    };
                    (
                        !t.memory_pressure && t.wait_reason.as_deref() != Some("memory"),
                        c.is_none_or(|c| c.avoid != Some(id)),
                        n.pending.is_empty(),
                        limit
                            .saturating_sub(t.memory_used_mb)
                            .saturating_sub(t.memory_reserved_mb),
                    )
                };
                if let Some(best) = candidates.iter().map(|(id, _)| score(**id)).max() {
                    candidates.retain(|(id, _)| {
                        let keep = score(**id) == best;
                        if !keep
                            && obs_this
                            && let Some(cap) = rank_obs.as_deref_mut()
                        {
                            cap.push_memory_retry_excluded(**id);
                        }
                        keep
                    });
                }
            }
            use qsuite_factor_types::gru::{DevicePreference, GruBackendCapability};
            let device_pref = if let Some(spec) = &ordered_spec {
                (spec.kind == ComputeKind::RunGruTrain)
                    .then_some(spec.device_preference)
                    .flatten()
            } else {
                match &b.input.payload {
                    ComputeRequest::RunGruTrain(req) => Some(req.device_preference),
                    ComputeRequest::RunGruShard(req) => Some(req.device_preference),
                    _ => None,
                }
            };
            if device_pref == Some(DevicePreference::Auto) {
                let rank = |id: &u64, queue: f64| {
                    if queue > 0. || c.is_some_and(|retry| retry.avoid == Some(*id)) {
                        return 0;
                    }
                    match nodes[id].hello.capabilities.gru_backend {
                        GruBackendCapability::Cuda => 3,
                        GruBackendCapability::Metal => 2,
                        GruBackendCapability::Cpu => 1,
                    }
                };
                if let Some(best) = candidates.iter().map(|(id, (_, q))| rank(id, *q)).max() {
                    candidates.retain(|(id, (_, q))| rank(id, *q) == best);
                }
            }
            let idle = candidates
                .iter()
                .filter(|(_, (_, queue))| *queue == 0.)
                .count();
            let mut best: Option<(Choice, f64, f64, f64)> = None;
            let cost_bucket = b
                .input
                .with_request(item_idx, |req| CostBucket::from(req))
                .unwrap_or_else(|| {
                    ordered_spec
                        .as_ref()
                        .map_or_else(|| b.input.kind().into(), |s| s.kind.into())
                });
            let unit = if is_combine {
                self.unit(cost_bucket)
            } else if let Some(spec) = &ordered_spec {
                self.unit(spec.kind)
            } else {
                self.unit(&b.input.payload)
            };
            if obs_this && let Some(cap) = rank_obs.as_deref_mut() {
                cap.unit_core_secs = Some(unit);
            }
            let combine_fallback_ref = is_combine
                .then(|| {
                    candidates
                        .iter()
                        .filter_map(|&(&id, _)| {
                            let n = &nodes[&id];
                            let obs = self.observed_combine_unit_wall(
                                id,
                                &n.hello.session_id,
                                cost_bucket,
                            )?;
                            let par = b
                                .input
                                .with_request(item_idx, |req| {
                                    combine_eft_parallelism(req, n.effective_threads())
                                })
                                .flatten()
                                .unwrap_or(1);
                            Some((par, obs))
                        })
                        .max_by_key(|&(par, _)| par)
                        .map(|(par, obs)| (obs, par))
                })
                .flatten();
            for &(&id, &(gap, queue)) in &candidates {
                let n = &nodes[&id];
                let threads = n.effective_threads();
                let (end, units, estimate) = if let Some(c) = c {
                    let units = b.input.units(c.range.clone());
                    (c.range.end, units, c.estimate)
                } else if is_ordered {
                    let end = b.cursor + 1;
                    let units = b.input.units(b.cursor..end);
                    (end, units, units as f64 * unit)
                } else {
                    let left = b.input.len() - b.cursor;
                    let target = ((gap / unit).floor() as usize).max(1);
                    let share = left.div_ceil(idle.max(1));
                    let share = if exact {
                        share.min(threads.max(4))
                    } else {
                        share
                    };
                    let end = b.input.end(b.cursor, target.min(share))?;
                    let units = gru_batch_units(b).unwrap_or_else(|| b.input.units(b.cursor..end));
                    (end, units, units as f64 * unit)
                };
                #[cfg(test)]
                count_next(|c| c.matrices_get += 1);
                let matrix_plan = b.matrices.get(&c.map_or(b.cursor, |c| c.range.start));
                let tile_eval = matrix_plan.map(|p| {
                    let tile = p.tile();
                    (tile, tile.units())
                });
                let estimate =
                    tile_eval.map_or(estimate, |(_, tile_units)| tile_units as f64 * unit);
                let open_ended_gru_uses_gpu = device_pref.is_some_and(|p| {
                    matches!(p, DevicePreference::Cuda | DevicePreference::Metal)
                        || (p == DevicePreference::Auto
                            && n.hello.capabilities.gru_backend != GruBackendCapability::Cpu)
                });
                #[cfg(test)]
                count_next(|c| c.fetch_secs += 1);
                let (fetch, fetch_source) = self.fetch_secs_with_source(b, id, n, is_combine);
                #[cfg(test)]
                count_next(|c| c.avoid_check += 1);
                let is_avoid = c.is_some_and(|c| c.avoid == Some(id));
                let avoid_penalty = if is_avoid { WINDOW } else { 0. };
                let mut obs_item_max_par = None;
                let mut obs_scoring_par = None;
                let compute_secs = if is_combine {
                    let own_par = b
                        .input
                        .with_request(item_idx, |req| combine_eft_parallelism(req, threads))
                        .flatten()
                        .unwrap_or(1);
                    units.max(1) as f64
                        * self.combine_unit_wall_secs(
                            id,
                            n,
                            own_par,
                            cost_bucket,
                            estimate / units.max(1) as f64,
                            combine_fallback_ref,
                        )
                } else {
                    let item_max_par = ordered_spec.as_ref().map_or_else(
                        || match gru_batch_units(b) {
                            Some(_) if open_ended_gru_uses_gpu => 1,
                            Some(_) => threads,
                            None => b.input.max_parallelism,
                        },
                        |s| s.max_parallelism,
                    );
                    let parallel = item_max_par.min(threads).min(if b.input.len() > 1 {
                        c.map_or_else(|| end - b.cursor, |x| x.range.len())
                    } else {
                        usize::MAX
                    });
                    obs_item_max_par = Some(item_max_par.min(u32::MAX as usize) as u32);
                    obs_scoring_par = Some(parallel.max(1).min(u32::MAX as usize) as u32);
                    estimate / parallel.max(1) as f64
                };
                let finish = queue + fetch + compute_secs + avoid_penalty;
                let is_best = best.as_ref().is_none_or(|(v, ..)| finish < v.finish);
                let scored_snap = (obs_this
                    && (is_best
                        || rank_obs
                            .as_ref()
                            .is_some_and(|cap| cap.in_recorded_range(id))))
                .then(|| observation::ScoredScalar {
                    worker_id: id,
                    effective_threads: threads.min(u32::MAX as usize) as u32,
                    avoid: is_avoid,
                    gap_secs: gap,
                    queue_secs: queue,
                    fetch_secs: fetch,
                    fetch_source: Some(fetch_source),
                    estimate_core_secs: estimate,
                    compute_secs,
                    avoid_penalty_secs: avoid_penalty,
                    finish_secs: finish,
                    item_max_parallelism: obs_item_max_par,
                    scoring_parallelism: obs_scoring_par,
                    units: units.min(u32::MAX as usize) as u32,
                });
                if obs_this
                    && let Some(cap) = rank_obs.as_deref_mut()
                    && let Some(snap) = scored_snap
                    && cap.in_recorded_range(id)
                {
                    cap.push_scored(snap);
                }
                if is_best {
                    #[cfg(test)]
                    count_next(|c| c.idle_feasible_find += 1);
                    let budget = idle_feasible
                        .iter()
                        .find(|(wid, _)| {
                            #[cfg(test)]
                            count_next(|c| c.find_budget_elem_cmp += 1);
                            *wid == id
                        })
                        .unwrap()
                        .1;
                    if obs_this
                        && let Some(cap) = rank_obs.as_deref_mut()
                        && let Some(scored) = scored_snap
                    {
                        if cap.tile.is_none() {
                            cap.tile = tile_eval
                                .map(|(tile, tile_units)| tile.identity_from_units(tile_units));
                        }
                        cap.winner_candidate = Some(observation::WinnerDetail {
                            worker_id: id,
                            kind: n.hello.kind,
                            effective_threads: threads.min(u32::MAX as usize) as u32,
                            mem_pressured: budget.mem_pressured,
                            demand_memory_mb: budget.demand.memory_mb,
                            current_mem_avail_mb: budget.current_mem_avail_mb,
                            idle_mem_limit_mb: budget.idle_mem_limit_mb,
                            scored,
                        });
                        cap.range_end = Some(end);
                    }
                    best = Some((
                        Choice {
                            worker: id,
                            batch: b.batch_id,
                            retry,
                            end,
                            estimate,
                            finish,
                            demand: budget.demand,
                        },
                        queue,
                        fetch,
                        avoid_penalty,
                    ));
                }
            }
            if let Some((choice, best_queue, best_fetch, best_avoid_penalty)) = best {
                if is_combine {
                    let candidate_ids: HashSet<u64> =
                        candidates.iter().map(|(id, _)| **id).collect();
                    let rejected_after = |id| {
                        c.and_then(|chunk| {
                            chunk.blocked(id, &nodes[&id], now, b.spilling(chunk.range.start))
                        })
                    };
                    if self.should_wait_for_faster_combine_worker(
                        b,
                        item_idx,
                        is_ordered,
                        &choice,
                        best_queue,
                        best_fetch,
                        best_avoid_penalty,
                        &idle_feasible,
                        &candidate_ids,
                        nodes,
                        rejected_after,
                        c.and_then(|chunk| chunk.avoid),
                        &reserved_for_starving,
                        cost_bucket,
                        unit,
                    ) {
                        let bm = self.batches.get_mut(&bid).unwrap();
                        bm.blocked_reason = Some(BlockedReason::Worker);
                        bm.shortage = None;
                        bm.wait_started_at.get_or_insert(now);
                        continue;
                    }
                }
                if let Some(s) = &b.scan {
                    traced_choice = true;
                    s.candidate.get_or_init(Instant::now);
                }
                if obs_this && let Some(cap) = rank_obs.as_deref_mut() {
                    cap.entered_cross_flow = true;
                }
                choices.insert(flow_key, choice);
            }
        }
        let floor = choices
            .keys()
            .filter_map(|id| {
                let f = &self.flows[id];
                f.ready.then_some(f.service)
            })
            .reduce(f64::min)
            .unwrap_or_default();
        for id in choices.keys() {
            let f = self.flows.get_mut(id).unwrap();
            if !f.ready {
                f.service = f.service.max(floor);
                f.ready = true;
            }
        }
        Ok(choices
            .into_iter()
            .min_by(|(a, x), (b, y)| {
                let order = self.flows[a]
                    .service
                    .total_cmp(&self.flows[b].service)
                    .then_with(|| {
                        self.batches[&x.batch]
                            .submitted_at
                            .cmp(&self.batches[&y.batch].submitted_at)
                    })
                    .then(x.batch.cmp(&y.batch));
                let loser = if order.is_gt() { x } else { y };
                if traced_choice && let Some(s) = &self.batches[&loser.batch].scan {
                    s.cross.fetch_add(1, Ordering::Relaxed);
                }
                order
            })
            .map(|(_, c)| c))
    }

    fn charge(
        &mut self,
        choice: Choice,
        n: &Node,
        attempt_id: u64,
        req_id: u64,
        now: Instant,
    ) -> Attempt {
        let b = self.batches.get_mut(&choice.batch).unwrap();
        // Other batches also probe next(). Only an actual grant ends our turn.
        b.wait_started_at = None;
        let chunk = if let Some(i) = choice.retry {
            let mut chunk = b.retries.remove(i);
            chunk.estimate = choice.estimate;
            chunk
        } else {
            let start = std::mem::replace(&mut b.cursor, choice.end);
            Chunk {
                chunk_id: start as u64,
                range: start..choice.end,
                estimate: choice.estimate,
                retry_at: now,
                memory_retry: false,
                min_memory_mb: 0,
                min_scratch_bytes: 0,
                busy_retries: 0,
                rejected: HashMap::new(),
                avoid: None,
            }
        };
        let flow = self.flows.get_mut(&b.task_id.flow_key()).unwrap();
        flow.service += chunk.estimate / flow.weight;
        let item_spec = b.input.ordered_spec(chunk.range.start);
        let demand = choice.demand;
        let volume_id = n
            .telemetry
            .scratch_volume_id
            .clone()
            .or_else(|| n.hello.scratch_volume_id.clone());
        let lease = AttemptLease {
            req_id,
            worker_id: choice.worker,
            session_id: n.hello.session_id.clone(),
            memory_mb: demand.memory_mb,
            scratch_bytes: demand.scratch_bytes,
            volume_id,
            combine_slots: demand.combine_slots,
            report_seq_at_grant: n.telemetry.report_seq,
            cancelled: false,
        };
        self.leases.insert(attempt_id, lease);
        let item_kind = item_spec
            .as_ref()
            .map_or_else(|| b.input.payload.kind(), |s| s.kind);
        let max_par = item_spec
            .as_ref()
            .map_or(b.input.max_parallelism, |s| s.max_parallelism);
        let gru_uses_gpu = {
            use qsuite_factor_types::gru::{DevicePreference, GruBackendCapability};
            let pref = if b.input.is_ordered() {
                (item_kind == ComputeKind::RunGruTrain)
                    .then(|| item_spec.as_ref().and_then(|s| s.device_preference))
                    .flatten()
            } else {
                match &b.input.payload {
                    ComputeRequest::RunGruTrain(r) => Some(r.device_preference),
                    ComputeRequest::RunGruShard(r) => Some(r.device_preference),
                    ComputeRequest::RunCryptoGru(r) => Some(r.gru_config.gru.device),
                    _ => None,
                }
            };
            pref.is_some_and(|p| {
                matches!(p, DevicePreference::Cuda | DevicePreference::Metal)
                    || (p == DevicePreference::Auto
                        && n.hello.capabilities.gru_backend != GruBackendCapability::Cpu)
            })
        };
        let training = matches!(
            item_kind,
            ComputeKind::RunGruTrain | ComputeKind::RunCryptoGru
        );
        let open_ended_cpu_gru = !gru_uses_gpu && gru_batch_units(b).is_some();
        let threads = if training && gru_uses_gpu {
            1
        } else if open_ended_cpu_gru {
            n.effective_threads().max(1)
        } else if b.input.is_ordered() {
            max_par.min(n.effective_threads()).max(1)
        } else {
            max_par
                .min(n.effective_threads())
                .min(if b.input.len() > 1 {
                    chunk.range.len()
                } else {
                    usize::MAX
                })
        };
        let serial = if b.input.is_ordered() {
            matches!(
                item_kind,
                ComputeKind::RunBacktest
                    | ComputeKind::ExportFactorScores
                    | ComputeKind::MarketStats
                    | ComputeKind::EvalSingleFactor
                    | ComputeKind::CompileStrategy
                    | ComputeKind::PrepareCombine
                    | ComputeKind::FinalizeCombine
                    | ComputeKind::PrepareGru
                    | ComputeKind::FinalizeGru
            )
        } else {
            matches!(
                b.input.payload,
                ComputeRequest::RunBacktest(_)
                    | ComputeRequest::ExportFactorScores(_)
                    | ComputeRequest::ComputeMarketStats(_)
                    | ComputeRequest::EvalSingleFactor(_)
                    | ComputeRequest::CompileStrategy(_)
                    | ComputeRequest::PrepareCombine(_)
                    | ComputeRequest::FinalizeCombine(_)
                    | ComputeRequest::PrepareGru(_)
                    | ComputeRequest::FinalizeGru(_)
            ) || matches!(
                &b.input.payload,
                ComputeRequest::EvalGru(r)
                    if matches!(r.task, GruEvalTask::Prepare | GruEvalTask::Evaluate(_))
            )
        };
        let mounted_parallel_backtest = matches!(
            &b.input.payload,
            ComputeRequest::RunBacktest(r) if r.estimated_parallelism() > 1
        );
        // Match the worker's external lease budget: RunGruShard and closed-end
        // RunGruTrain cap at fold*seed parallelism; open-ended RunGruTrain and
        // RunCryptoGru lease the full effective CPU budget. Mounted multi-core
        // RunBacktest holds its capped parallel factor-gen budget until the
        // lone single-threaded strategy phase reports progress > 0.
        let (occupancy, reserved) = if training && !gru_uses_gpu {
            let capped_to_units = item_kind == ComputeKind::RunGruTrain
                && (b.input.is_ordered()
                    || matches!(
                        &b.input.payload,
                        ComputeRequest::RunGruTrain(r) if r.eval.end.is_some()
                    ));
            let lease_threads = if capped_to_units {
                threads
            } else {
                n.effective_threads()
            };
            (Occupancy::CpuTraining, lease_threads)
        } else if mounted_parallel_backtest {
            (Occupancy::CpuTraining, threads)
        } else if serial || gru_uses_gpu {
            (Occupancy::Serial, threads)
        } else {
            (Occupancy::Shared, threads)
        };
        let load = Load {
            estimate: chunk.estimate,
            threads: reserved,
            occupancy,
            report_seq: n.telemetry.report_seq,
        };
        let (min_deadline, max_deadline) = match item_kind {
            ComputeKind::RunGruTrain => (7200., 86400.),
            ComputeKind::RunCombine
            | ComputeKind::RunBacktest
            | ComputeKind::ExportFactorScores
            | ComputeKind::MarketStats => (3600., 86400.),
            ComputeKind::RankCorrelation => (
                rank_correlation_min_deadline_secs(b, &chunk),
                RANK_CORR_MAX_DEADLINE_SECS,
            ),
            _ => (300., 86400.),
        };
        let raw_deadline_secs = chunk.estimate * 10. / threads.max(1) as f64;
        let bounded_deadline_secs = if raw_deadline_secs.is_finite() {
            raw_deadline_secs.clamp(min_deadline, max_deadline)
        } else {
            min_deadline
        };
        let deadline = now + Duration::from_secs_f64(bounded_deadline_secs);
        let cost_bucket = b
            .input
            .with_request(chunk.range.start, |req| CostBucket::from(req))
            .unwrap_or_else(|| item_kind.into());
        let attempt = Attempt {
            observed_grant: None,
            batch_id: b.batch_id,
            kind: item_kind,
            cost_bucket,
            started_at: now,
            request_bytes: 0,
            run_epoch: b.run_epoch,
            tile: b
                .matrices
                .get(&chunk.range.start)
                .map(|plan| plan.tile().clone()),
            chunk,
            attempt_id,
            worker: choice.worker,
            session_id: n.hello.session_id.clone(),
            req_id,
            worker_limit_mb: n.hello.memory_limit_mb,
            requested_mb: demand.memory_mb,
            weight: flow.weight,
            deadline,
            load,
        };
        b.active.insert(attempt_id, attempt.clone());
        attempt
    }
    pub fn settle(
        &mut self,
        a: &Attempt,
        stats: ChunkExecStats,
        success: bool,
        release_lease: bool,
    ) -> bool {
        let Some(b) = self.batches.get_mut(&a.batch_id) else {
            return false;
        };
        if b.run_epoch != a.run_epoch
            || !b.active.get(&a.attempt_id).is_some_and(|p| {
                p.req_id == a.req_id
                    && p.session_id == a.session_id
                    && p.chunk.chunk_id == a.chunk.chunk_id
            })
        {
            return false;
        }
        b.active.remove(&a.attempt_id);
        if release_lease {
            self.leases.remove(&a.attempt_id);
        } else if let Some(lease) = self.leases.get_mut(&a.attempt_id) {
            lease.cancelled = true;
        }
        let actual = if stats.compute_core_secs.is_finite() {
            stats.compute_core_secs.max(0.)
        } else {
            0.
        };
        self.flows.get_mut(&b.task_id.flow_key()).unwrap().service +=
            (actual - a.chunk.estimate) / a.weight;
        self.stats.compute_core_secs += actual;
        if !success {
            self.stats.retry_core_secs += actual;
        }
        if stats.data_fetch_ms > 0 {
            let observed = (stats.data_fetch_ms as f64 / 1000.).clamp(0.01, 15.0);
            self.cold_fetch_secs = if self.cold_fetch_secs <= 0. {
                observed
            } else {
                0.8 * self.cold_fetch_secs + 0.2 * observed
            };
        }
        self.stats.data_fetch_ms = self.stats.data_fetch_ms.saturating_add(stats.data_fetch_ms);
        self.stats.queue_wait_ms = self.stats.queue_wait_ms.saturating_add(stats.queue_wait_ms);
        self.stats.memory_wait_ms = self
            .stats
            .memory_wait_ms
            .saturating_add(stats.memory_wait_ms);
        self.record_worker_perf(a.worker, &a.session_id, a.cost_bucket, stats, success);
        true
    }
    fn snapshot(
        &self,
        nodes: &BTreeMap<u64, Node>,
        local: bool,
        now: Instant,
    ) -> SchedulerDemandSnapshot {
        self.snapshot_with_cancellations(nodes, local, now, &cancelled_requests(nodes))
    }
    fn snapshot_with_cancellations(
        &self,
        nodes: &BTreeMap<u64, Node>,
        local: bool,
        now: Instant,
        cancelled: &HashSet<(u64, u64)>,
    ) -> SchedulerDemandSnapshot {
        let mut s = self.stats.clone();
        s.starvation_threshold_secs = self.starvation_threshold.as_secs_f64();
        // Collect nominal requested memory for every active attempt across all batches
        // (both Shared and non-Shared Serial/Exclusive/CpuTraining) so per-host budgets
        // align strictly with `node_budget` / `allocate()` without ever inflating above
        // telemetry `reserved` or returning constant `used` when individual attempts finish.
        let mut attempt_req_mb: HashMap<(u64, u64), u64> = HashMap::new();
        let mut live_shared_reqs: HashMap<u64, Vec<(u64, u64)>> = HashMap::new();
        for b in self.batches.values() {
            const MIN_POSITIVE_LIMIT_BYTES: u64 = 1;
            let base_mem_mb = demand_for_batch(
                b,
                None,
                self.security_count_hint,
                1,
                MIN_POSITIVE_LIMIT_BYTES,
            )
            .unwrap_or_default()
            .memory_mb;
            for a in b.active.values() {
                let Some(n) = nodes.get(&a.worker) else {
                    continue;
                };
                if !n.holds_attempt(a) {
                    continue;
                }
                let req_mb = a.chunk.min_memory_mb.max(a.requested_mb).max(base_mem_mb);
                attempt_req_mb.insert((a.worker, a.req_id), req_mb);
                if a.load.occupancy == Occupancy::Shared
                    && !cancelled.contains(&(a.worker, a.req_id))
                {
                    let (_, running, waiting) = a.load.remaining(n, a.req_id);
                    if running && !waiting {
                        live_shared_reqs
                            .entry(a.worker)
                            .or_default()
                            .push((a.req_id, req_mb));
                    }
                }
            }
        }
        let mut attempt_releasable_mb: HashMap<(u64, u64), u64> = HashMap::new();
        for (&id, n) in nodes {
            let active = n.active();
            if (!active && n.pending.is_empty()) || (!local && !n.remote()) {
                continue;
            }
            // A CPU training request can receive a partial lease alongside
            // earlier work. Account fixed reservations first, in stable order.
            let mut fixed = Vec::new();
            for (&req, p) in &n.pending {
                let Some(load) = p.load else { continue };
                let held = cancelled.contains(&(id, req));
                if load.occupancy == Occupancy::Shared && !held {
                    continue;
                }
                let (remaining, running, _) = load.remaining(n, req);
                if running || held {
                    fixed.push((
                        load.occupancy == Occupancy::CpuTraining,
                        req,
                        load,
                        remaining,
                    ));
                }
            }
            fixed.sort_unstable_by_key(|&(training, req, ..)| (training, req));
            let mut free = n.effective_threads();
            let mut fixed_slots: Vec<(u64, usize, f64, u64)> = Vec::new();
            for (_, req, load, remaining) in fixed {
                if free == 0 {
                    break;
                }
                let reserved = load.reservation(n, req).min(free);
                free -= reserved;
                let ready_secs = remaining / load.threads.max(1) as f64;
                let req_mb = attempt_req_mb.get(&(id, req)).copied().unwrap_or(0);
                fixed_slots.push((req, reserved, ready_secs, req_mb));
                if active {
                    s.releases
                        .entry(id)
                        .or_default()
                        .push((reserved, ready_secs));
                    if load.occupancy == Occupancy::Serial {
                        s.serial_threads += 1;
                    }
                }
            }
            if active {
                s.available_threads += free;
            }

            let t = &n.telemetry;
            let effective_safe_mb = if t.memory_safe_limit_mb > 0 {
                t.memory_safe_limit_mb.min(n.hello.memory_limit_mb)
            } else {
                n.hello.memory_limit_mb
            };
            let idle_mem_limit_mb = effective_safe_mb.saturating_sub(t.non_reclaimable_baseline_mb);
            let unacked_mem_mb: u64 = self
                .leases
                .values()
                .filter(|l| {
                    l.worker_id == id
                        && l.session_id == n.hello.session_id
                        && (l.report_seq_at_grant >= t.report_seq || l.cancelled)
                })
                .fold(0u64, |acc, l| acc.saturating_add(l.memory_mb));
            let used_mb = t.memory_used_mb;
            let raw_total_reserved_mb = t.memory_reserved_mb.saturating_add(unacked_mem_mb);
            let memory_pressure = t.memory_pressure || t.wait_reason.as_deref() == Some("memory");

            let mut running_reqs: Vec<(u64, u64)> =
                live_shared_reqs.remove(&id).unwrap_or_default();
            let mut tracked_req_ids: HashSet<u64> =
                running_reqs.iter().map(|&(req, _)| req).collect();
            for &(req, _, _, req_mb) in &fixed_slots {
                tracked_req_ids.insert(req);
                if req_mb > 0 {
                    running_reqs.push((req, req_mb));
                }
            }
            // Align with `node_budget()`: reclaimable_cache_mb can only be reclaimed once
            // all tracked attempts complete AND there are no untracked pending replies or
            // persistent unacked/cancelled leases keeping the host non-idle.
            let has_untracked_pending = n.pending.keys().any(|req| !tracked_req_ids.contains(req));
            let has_persistent_unacked_lease = self.leases.values().any(|l| {
                l.worker_id == id
                    && l.session_id == n.hello.session_id
                    && l.memory_mb > 0
                    && (l.cancelled
                        || (l.report_seq_at_grant >= t.report_seq
                            && !tracked_req_ids.contains(&l.req_id)))
            });
            let reclaimable_cache_mb = if !has_untracked_pending && !has_persistent_unacked_lease {
                t.reclaimable_cache_mb.min(t.memory_used_mb)
            } else {
                0
            };
            running_reqs.sort_unstable_by_key(|&(req, _)| req);
            let sum_req_mb: u64 = running_reqs
                .iter()
                .fold(0u64, |acc, &(_, m)| acc.saturating_add(m));

            let resident_mem_mb = if sum_req_mb == 0 {
                used_mb.saturating_add(raw_total_reserved_mb)
            } else if t.report_seq == 0 && raw_total_reserved_mb == 0 {
                for &(req, req_mb) in &running_reqs {
                    attempt_releasable_mb.insert((id, req), req_mb);
                }
                used_mb
            } else if raw_total_reserved_mb >= sum_req_mb {
                for &(req, req_mb) in &running_reqs {
                    attempt_releasable_mb.insert((id, req), req_mb);
                }
                let unattributed_reserved = raw_total_reserved_mb - sum_req_mb;
                used_mb.saturating_add(unattributed_reserved)
            } else {
                // Node telemetry reports less reserved memory than the sum of nominal
                // requests: scale each running attempt down proportionally so the sum
                // matches `raw_total_reserved_mb` exactly (never inflating past real reserved).
                let total_u128 = raw_total_reserved_mb as u128;
                let sum_u128 = sum_req_mb as u128;
                let mut scaled: Vec<(u64, u64, u128)> = running_reqs
                    .iter()
                    .map(|&(req, req_mb)| {
                        let num = req_mb as u128 * total_u128;
                        (req, (num / sum_u128) as u64, num % sum_u128)
                    })
                    .collect();
                let assigned: u64 = scaled
                    .iter()
                    .fold(0u64, |acc, &(_, v, _)| acc.saturating_add(v));
                let mut leftover = raw_total_reserved_mb.saturating_sub(assigned);
                scaled.sort_by(|a, b| b.2.cmp(&a.2).then_with(|| a.0.cmp(&b.0)));
                for item in &mut scaled {
                    if leftover == 0 {
                        break;
                    }
                    item.1 += 1;
                    leftover -= 1;
                }
                for (req, val, _) in scaled {
                    attempt_releasable_mb.insert((id, req), val);
                }
                used_mb
            };

            let host_releases = fixed_slots
                .into_iter()
                .map(|(req, threads, ready_secs, _)| HostRelease {
                    threads,
                    ready_secs,
                    reserved_mem_mb: attempt_releasable_mb.get(&(id, req)).copied().unwrap_or(0),
                })
                .collect();
            s.host_budgets.insert(
                id,
                HostBudgetSnapshot {
                    effective_safe_mb,
                    idle_mem_limit_mb,
                    resident_mem_mb,
                    reclaimable_cache_mb,
                    memory_pressure,
                    releases: host_releases,
                },
            );
        }
        let active_nodes: Vec<(u64, usize, u64)> = nodes
            .iter()
            .filter(|(_, n)| n.active() && (local || n.remote()))
            .map(|(&id, n)| {
                (
                    id,
                    n.hello.compute_threads.max(1),
                    n.hello.static_safe_limit_bytes(),
                )
            })
            .collect();
        let default_threads = active_nodes
            .iter()
            .map(|&(_, threads, _)| threads)
            .min()
            .unwrap_or(1);
        for b in self.batches.values() {
            let is_ordered = b.input.is_ordered();
            let batch_kind = b.input.kind();
            let ordered_first = is_ordered.then(|| b.input.ordered_spec(b.cursor)).flatten();
            let required_gru_backend = if let Some(spec) = &ordered_first {
                spec.required_gru_backend
            } else {
                match &b.input.payload {
                    ComputeRequest::RunGruTrain(r) => match r.device_preference {
                        qsuite_factor_types::gru::DevicePreference::Cuda => {
                            Some(GruBackendCapability::Cuda)
                        }
                        qsuite_factor_types::gru::DevicePreference::Metal => {
                            Some(GruBackendCapability::Metal)
                        }
                        _ => None,
                    },
                    ComputeRequest::RunGruShard(r) => match r.device_preference {
                        qsuite_factor_types::gru::DevicePreference::Cuda => {
                            Some(GruBackendCapability::Cuda)
                        }
                        qsuite_factor_types::gru::DevicePreference::Metal => {
                            Some(GruBackendCapability::Metal)
                        }
                        _ => None,
                    },
                    _ => None,
                }
            };
            let required_target_abi = if let Some(spec) = &ordered_first {
                spec.required_target_abi.clone()
            } else {
                match &b.input.payload {
                    ComputeRequest::RunBacktest(r) => Some(r.plugin_target_abi.clone()),
                    ComputeRequest::CompileStrategy(r) => Some(r.target_abi.clone()),
                    _ => None,
                }
            };
            let requires_lightgbm = ordered_first.as_ref().map_or_else(
                || b.input.payload.requires_lightgbm(),
                |s| s.requires_lightgbm,
            );
            // Align per-item admission memory with `ComputeScheduler::budgets()`
            // (`node.hello.compute_threads.max(1)` + `static_safe_limit_bytes` for training).
            const MIN_POSITIVE_LIMIT_BYTES: u64 = 1;
            let training = b.input.kind() == ComputeKind::RunCombine && b.explicit_demand.is_none();
            let shortage_mem_mb = b.shortage.map_or(0, |d| d.memory_mb);
            let item_mem_profile = |idx: usize, apply_shortage: bool| -> (u64, Vec<(u64, u64)>) {
                let extra = if apply_shortage { shortage_mem_mb } else { 0 };
                let default_mem = demand_for_batch_at(
                    b,
                    idx,
                    0,
                    self.security_count_hint,
                    default_threads,
                    MIN_POSITIVE_LIMIT_BYTES,
                )
                .unwrap_or_default()
                .memory_mb
                .max(extra);
                let mut host_mem_mb = Vec::new();
                for &(wid, threads, safe) in &active_nodes {
                    let host_safe = if training { safe } else { 0 };
                    let mem = demand_for_batch_at(
                        b,
                        idx,
                        0,
                        self.security_count_hint,
                        threads,
                        host_safe,
                    )
                    .unwrap_or_default()
                    .memory_mb
                    .max(extra);
                    if mem != default_mem {
                        host_mem_mb.push((wid, mem));
                    }
                }
                (default_mem, host_mem_mb)
            };
            let wait_secs = |since: Instant| {
                let secs = now.saturating_duration_since(since).as_secs_f64();
                if secs >= 1. { secs } else { 0. }
            };
            let batch_wait_secs = b.wait_started_at.map(wait_secs).unwrap_or_else(|| {
                if b.active.is_empty() {
                    wait_secs(b.submitted_at)
                } else {
                    0.
                }
            });
            let slice = |core_secs,
                         parallelism: usize,
                         min_memory_mb: u64,
                         host_mem_mb: Vec<(u64, u64)>,
                         queue_wait_secs: f64,
                         in_flight: bool,
                         host_worker_id: Option<u64>,
                         single_host: bool| DemandSlice {
                task_id: b.task_id.task_id(),
                kind: batch_kind,
                lightgbm: requires_lightgbm,
                required_gru_backend,
                required_target_abi: required_target_abi.clone(),
                min_memory_mb,
                core_secs,
                parallelism: parallelism.max(1),
                source: crate::DemandSource::Actual,
                stage: None,
                queue_wait_secs,
                in_flight,
                host_worker_id,
                batch_id: Some(b.batch_id),
                single_host,
                host_mem_mb,
                chunked: None,
                ordered_runs: Vec::new(),
            };
            let enqueued = b.input.ordered_enqueued();
            let head_retry_idx = b.retry(now);
            if b.input.is_ordered() {
                // Unify ready retries (`c.retry_at <= now`, ordered by `c.range.start ASC`
                // matching `ComputeBatch::retry()`) and remaining ordered items (`b.cursor..enqueued`)
                // into one lossless run-length-encoded FIFO queue (`ordered_runs`) with zero
                // 32-item cutoff, exact per-item parallelism (`ordered_spec.max_parallelism`),
                // exact per-host thread-aligned memory, and shortage owned strictly by the
                // single head blocked candidate.
                let mut ready_retries: Vec<(usize, &Chunk)> = Vec::new();
                let mut backoff_retries: Vec<(usize, &Chunk)> = Vec::new();
                for (r_idx, c) in b.retries.iter().enumerate() {
                    if c.retry_at <= now {
                        ready_retries.push((r_idx, c));
                    } else {
                        backoff_retries.push((r_idx, c));
                    }
                }
                ready_retries.sort_by_key(|&(_, c)| c.range.start);
                backoff_retries.sort_by_key(|&(_, c)| c.range.start);

                if !ready_retries.is_empty() || b.cursor < enqueued {
                    let mut total_w = 0.;
                    let mut total_par = 0usize;
                    let mut max_item_mem = 0u64;
                    let mut max_host_mem: BTreeMap<u64, u64> = BTreeMap::new();
                    let mut ordered_runs: Vec<crate::OrderedItemRun> = Vec::new();
                    let mut push_run =
                        |item_w: f64,
                         item_par: usize,
                         item_mem_mb: u64,
                         item_host_mem: Vec<(u64, u64)>| {
                            total_w += item_w;
                            total_par = total_par.saturating_add(item_par);
                            max_item_mem = max_item_mem.max(item_mem_mb);
                            for &(wid, mem) in &item_host_mem {
                                max_host_mem
                                    .entry(wid)
                                    .and_modify(|cur| *cur = (*cur).max(mem))
                                    .or_insert(mem);
                            }
                            let run = crate::OrderedItemRun {
                                count: 1,
                                core_secs: item_w,
                                parallelism: item_par,
                                min_memory_mb: item_mem_mb,
                                host_mem_mb: item_host_mem,
                            };
                            if let Some(last) = ordered_runs.last_mut()
                                && last.same_shape(&run)
                            {
                                last.count += 1;
                            } else {
                                ordered_runs.push(run);
                            }
                        };
                    for (r_idx, c) in ready_retries {
                        let spec = b.input.ordered_spec(c.range.start);
                        let item_kind = spec.as_ref().map_or(batch_kind, |sp| sp.kind);
                        let item_w = b.matrices.get(&c.range.start).map_or(c.estimate, |p| {
                            p.remaining_units() as f64 * self.unit(item_kind)
                        });
                        let item_par = spec
                            .as_ref()
                            .map_or(b.input.max_parallelism, |sp| sp.max_parallelism)
                            .max(1);
                        let (base_mem, host_mem) =
                            item_mem_profile(c.range.start, head_retry_idx == Some(r_idx));
                        let item_mem_mb = c.min_memory_mb.max(base_mem);
                        let item_host_mem: Vec<(u64, u64)> = host_mem
                            .into_iter()
                            .map(|(wid, m)| (wid, m.max(c.min_memory_mb)))
                            .filter(|&(_, m)| m != item_mem_mb)
                            .collect();
                        push_run(item_w, item_par, item_mem_mb, item_host_mem);
                    }
                    for idx in b.cursor..enqueued {
                        let spec = b.input.ordered_spec(idx);
                        let item_kind = spec.as_ref().map_or(batch_kind, |sp| sp.kind);
                        let item_units = b.input.units(idx..idx + 1);
                        let item_w = item_units as f64 * self.unit(item_kind);
                        let item_par = spec.as_ref().map_or(1, |sp| sp.max_parallelism.max(1));
                        let apply_shortage = head_retry_idx.is_none() && idx == b.cursor;
                        let (item_mem_mb, item_host_mem) = item_mem_profile(idx, apply_shortage);
                        push_run(item_w, item_par, item_mem_mb, item_host_mem);
                    }
                    let agg_host_mem: Vec<(u64, u64)> = max_host_mem
                        .into_iter()
                        .filter(|&(_, mem)| mem != max_item_mem)
                        .collect();
                    s.unassigned += total_w;
                    let mut aggregated = slice(
                        total_w,
                        total_par.max(1),
                        max_item_mem,
                        agg_host_mem,
                        batch_wait_secs,
                        false,
                        None,
                        false,
                    );
                    aggregated.ordered_runs = ordered_runs;
                    s.work.push(aggregated);
                }
                for (_, c) in backoff_retries {
                    let spec = b.input.ordered_spec(c.range.start);
                    let item_kind = spec.as_ref().map_or(batch_kind, |sp| sp.kind);
                    let w = b.matrices.get(&c.range.start).map_or(c.estimate, |p| {
                        p.remaining_units() as f64 * self.unit(item_kind)
                    });
                    let retry_par = spec
                        .as_ref()
                        .map_or(b.input.max_parallelism, |sp| sp.max_parallelism)
                        .max(1);
                    let (base_retry_mem, host_mem) = item_mem_profile(c.range.start, false);
                    let retry_mem = c.min_memory_mb.max(base_retry_mem);
                    let retry_host_mem: Vec<(u64, u64)> = host_mem
                        .into_iter()
                        .map(|(wid, m)| (wid, m.max(c.min_memory_mb)))
                        .filter(|&(_, m)| m != retry_mem)
                        .collect();
                    s.unassigned += w;
                    s.work.push(slice(
                        w,
                        retry_par,
                        retry_mem,
                        retry_host_mem,
                        batch_wait_secs,
                        false,
                        None,
                        true,
                    ));
                }
            } else {
                if b.cursor < enqueued {
                    let remaining_items = enqueued - b.cursor;
                    let open_gru_units = gru_batch_units(b);
                    let units = open_gru_units.unwrap_or_else(|| b.input.units(b.cursor..enqueued));
                    let unit = self.unit(batch_kind);
                    let w = units as f64 * unit;
                    s.unassigned += w;
                    let limit = if b.input.len() > 1 {
                        remaining_items
                    } else {
                        units
                    };
                    let open_cpu_gru = open_gru_units.is_some()
                        && !matches!(
                            &b.input.payload,
                            ComputeRequest::RunGruTrain(r)
                                if matches!(
                                    r.device_preference,
                                    qsuite_factor_types::gru::DevicePreference::Cuda
                                        | qsuite_factor_types::gru::DevicePreference::Metal
                                )
                        );
                    let par = if open_cpu_gru {
                        limit.max(1)
                    } else {
                        b.input.max_parallelism.min(limit)
                    };
                    let (mem_mb, host_mem_mb) =
                        item_mem_profile(b.cursor, head_retry_idx.is_none());
                    let is_multi_chunk = !open_cpu_gru && b.input.len() > 1 && remaining_items > 1;
                    let mut queued_slice = slice(
                        w,
                        par,
                        mem_mb,
                        host_mem_mb,
                        batch_wait_secs,
                        false,
                        None,
                        !is_multi_chunk && !open_cpu_gru,
                    );
                    if is_multi_chunk {
                        queued_slice.chunked = Some(crate::ChunkedRequestSpec {
                            unit_core_secs: unit,
                            remaining_items,
                            max_chunk_items: b.input.max_chunk_items(),
                            max_threads_per_request: None,
                        });
                    }
                    s.work.push(queued_slice);
                }
                let mut retry_order: Vec<(usize, &Chunk)> = b.retries.iter().enumerate().collect();
                retry_order.sort_by_key(|&(_, c)| c.range.start);
                for (r_idx, c) in retry_order {
                    let w = b.matrices.get(&c.range.start).map_or(c.estimate, |p| {
                        p.remaining_units() as f64 * self.unit(batch_kind)
                    });
                    s.unassigned += w;
                    let retry_par = if b.input.len() > 1 {
                        c.range.len().min(b.input.max_parallelism).max(1)
                    } else {
                        b.input.max_parallelism.max(1)
                    };
                    let (base_retry_mem, host_mem) =
                        item_mem_profile(c.range.start, head_retry_idx == Some(r_idx));
                    let retry_mem = c.min_memory_mb.max(base_retry_mem);
                    let retry_host_mem: Vec<(u64, u64)> = host_mem
                        .into_iter()
                        .map(|(wid, m)| (wid, m.max(c.min_memory_mb)))
                        .filter(|&(_, m)| m != retry_mem)
                        .collect();
                    s.work.push(slice(
                        w,
                        retry_par,
                        retry_mem,
                        retry_host_mem,
                        batch_wait_secs,
                        false,
                        None,
                        true,
                    ));
                }
            }
            for a in b.active.values() {
                if let Some(p) = b.matrices.get(&a.chunk.range.start) {
                    let tail = p.remaining_units() - p.tile().units();
                    if tail > 0 {
                        let w = tail as f64 * self.unit(batch_kind);
                        s.unassigned += w;
                        let (tail_mem, tail_host_mem) =
                            item_mem_profile(a.chunk.range.start, false);
                        s.work.push(slice(
                            w,
                            1,
                            tail_mem,
                            tail_host_mem,
                            batch_wait_secs,
                            false,
                            None,
                            true,
                        ));
                    }
                }
                let Some(n) = nodes.get(&a.worker) else {
                    s.unassigned += a.chunk.estimate;
                    s.work.push(slice(
                        a.chunk.estimate,
                        a.load.threads,
                        a.chunk.min_memory_mb.max(a.requested_mb),
                        Vec::new(),
                        wait_secs(a.started_at),
                        false,
                        None,
                        true,
                    ));
                    continue;
                };
                if !n.holds_attempt(a) || cancelled.contains(&(a.worker, a.req_id)) {
                    continue;
                }
                let (remaining, running, waiting) = a.load.remaining(n, a.req_id);
                let (item_base_mem, item_host_mem) = item_mem_profile(a.chunk.range.start, false);
                let req_mb = a.chunk.min_memory_mb.max(a.requested_mb).max(item_base_mem);
                if waiting {
                    s.memory_wait_core_secs += remaining;
                    s.work.push(slice(
                        remaining,
                        a.load.threads,
                        req_mb.max(shortage_mem_mb),
                        item_host_mem,
                        wait_secs(a.started_at),
                        false,
                        None,
                        true,
                    ));
                } else if !running {
                    s.worker_queued += remaining;
                    s.work.push(slice(
                        remaining,
                        a.load.threads,
                        req_mb.max(shortage_mem_mb),
                        item_host_mem,
                        wait_secs(a.started_at),
                        false,
                        None,
                        true,
                    ));
                } else if a.load.occupancy == Occupancy::Shared {
                    let attempt_mem_mb = attempt_releasable_mb
                        .get(&(a.worker, a.req_id))
                        .copied()
                        .unwrap_or(req_mb);
                    s.in_flight_remaining += remaining;
                    s.work.push(slice(
                        remaining,
                        a.load.threads,
                        attempt_mem_mb,
                        Vec::new(),
                        0.,
                        true,
                        Some(a.worker),
                        true,
                    ));
                }
            }
        }
        for f in self.forecasts.values().filter(|f| {
            f.expires_at > now
                && f.units > 0
                && f.max_parallelism > 0
                && !self.market_waits.contains_key(&(f.task_id, f.run_epoch))
        }) {
            let w = f.units as f64 * self.unit(f.spec.kind);
            s.work.push(DemandSlice {
                task_id: Some(f.task_id),
                kind: f.spec.kind,
                lightgbm: f.spec.requires_lightgbm,
                required_gru_backend: f.spec.required_gru_backend,
                required_target_abi: f.spec.required_target_abi.clone(),
                min_memory_mb: f.spec.min_memory_mb,
                core_secs: w,
                parallelism: f.max_parallelism.min(f.units),
                source: crate::DemandSource::Forecast,
                stage: Some(f.stage.clone()),
                queue_wait_secs: 0.,
                in_flight: false,
                host_worker_id: None,
                batch_id: None,
                single_host: false,
                host_mem_mb: Vec::new(),
                chunked: None,
                ordered_runs: Vec::new(),
            });
            s.forecast_core_secs += w;
            s.forecast_parallelism += f.max_parallelism.min(f.units);
        }
        s
    }
}
type AllocatedAttempt = (
    Attempt,
    oneshot::Receiver<Reply>,
    Option<observation::PendingRankPlacement>,
);

impl WorkerCluster {
    pub(crate) fn scaling_snapshot(
        &self,
    ) -> (
        SchedulerDemandSnapshot,
        ClusterStatusSnapshot,
        Option<Capacity>,
    ) {
        let scheduler = self.scheduler.lock().unwrap();
        let nodes = self.nodes.lock().unwrap();
        let local = self.local_enabled();
        let now = Instant::now();
        #[cfg(test)]
        let now = self.scaling_time.lock().unwrap().unwrap_or(now);
        let cancelled = cancelled_requests(&nodes);
        let demand = scheduler.snapshot_with_cancellations(&nodes, local, now, &cancelled);
        let worker = *self.worker.lock().unwrap();
        let boot = (local
            && !self.local_failed.load(Ordering::Acquire)
            && !nodes
                .values()
                .any(|n| !n.remote() && (n.active() || n.manual))
            && (demand.unassigned > 0. || demand.forecast_core_secs > 0.))
            .then(|| {
                Capacity::host(
                    worker.compute_threads.unwrap_or_else(|| {
                        std::thread::available_parallelism().map_or(1, usize::from)
                    }),
                    1.,
                    worker.memory_limit_mb.unwrap_or(u64::MAX),
                    self.local_capabilities.clone(),
                )
            });
        (demand, self.worker_status(&nodes, &cancelled), boot)
    }
    pub(crate) fn concentrate(&self, surplus: HashSet<u64>) {
        let mut scheduler = self.scheduler.lock().unwrap();
        if scheduler.surplus != surplus {
            scheduler.surplus = surplus;
            self.updates.send_replace(());
        }
    }
    pub(crate) fn demand_snapshot(&self) -> SchedulerDemandSnapshot {
        self.scheduler.lock().unwrap().snapshot(
            &self.nodes.lock().unwrap(),
            self.local_enabled(),
            Instant::now(),
        )
    }
    pub(crate) fn forecast(&self, f: SupplyForecast) {
        let mut scheduler = self.scheduler.lock().unwrap();
        let now = Instant::now();
        scheduler
            .forecasts
            .retain(|_, v| v.expires_at > now && v.units > 0);
        let key = (f.task_id, f.stage.clone(), f.spec.key());
        if let Some(old) = scheduler.forecasts.get(&key) {
            if f.run_epoch < old.run_epoch {
                return;
            }
            if f.run_epoch == old.run_epoch && f.seq > 0 && old.seq > 0 && f.seq < old.seq {
                return;
            }
        }
        if f.units == 0 || f.max_parallelism == 0 {
            if scheduler
                .forecasts
                .get(&key)
                .is_some_and(|old| old.run_epoch <= f.run_epoch)
            {
                scheduler.forecasts.remove(&key);
            }
            self.scale_wake.notify_one();
        } else if f.spec.kind != ComputeKind::FinalizeRound && f.expires_at > now {
            scheduler.forecasts.insert(key, f);
            self.scale_wake.notify_one();
        }
    }
    pub(crate) fn end_epoch(&self, id: i64, epoch: i64) {
        let mut s = self.scheduler.lock().unwrap();
        let before = s.forecasts.len();
        s.forecasts
            .retain(|_, f| f.task_id != id || f.run_epoch != epoch);
        if s.forecasts.len() != before {
            self.scale_wake.notify_one();
        }
        if !s.batches.values().any(|b| b.task_id.task_id() == Some(id)) {
            s.flows.retain(|k, _| k.task_id() != Some(id));
        }
    }
    pub(crate) fn set_priority(&self, id: i64, p: TaskPriority) {
        for (task, flow) in &mut self.scheduler.lock().unwrap().flows {
            if task.task_id() == Some(id) {
                flow.weight = weight(p);
            }
        }
        self.updates.send_replace(());
    }
    pub(super) fn record(
        &self,
        kind: impl Into<CostBucket>,
        samples: &[ChunkExecStats],
        task: Option<&backend::accounting::TaskMetrics>,
        core_secs: f64,
    ) {
        let task = task.filter(|t| !t.is_empty() || core_secs > 0.);
        if samples.is_empty() && task.is_none() {
            return;
        }
        let bucket = kind.into();
        let _writer = self.cost_writer.lock().unwrap();
        let row = if samples.is_empty() {
            None
        } else {
            let mut scheduler = self.scheduler.lock().unwrap();
            let mut updated = false;
            for &stats in samples {
                updated |= scheduler.sample(bucket, stats);
            }
            updated
                .then(|| scheduler.costs.get(&bucket.key()).cloned())
                .flatten()
        };
        if let Err(e) = self.pool.write_tx(|tx| -> qsuite_storage::Result<()> {
            if let Some(row) = row {
                TaskStore::upsert_compute_cost_stat_in(tx, &row)?;
            }
            if let Some(task) = task {
                task.persist_in(tx, core_secs, &Utc::now().to_rfc3339())?;
            }
            Ok(())
        }) {
            tracing::warn!(error=%e,"compute cost persistence failed");
        }
    }
    #[cfg(test)]
    pub(super) fn allocate(
        &self,
        batch: u64,
        progress_tx: Option<mpsc::UnboundedSender<KernelProgress>>,
    ) -> Result<Option<(Attempt, oneshot::Receiver<Reply>)>, ProtoError> {
        Ok(self
            .allocate_observed(batch, progress_tx)?
            .map(|(a, rx, _pending)| (a, rx)))
    }
    pub(super) fn allocate_observed(
        &self,
        batch: u64,
        progress_tx: Option<mpsc::UnboundedSender<KernelProgress>>,
    ) -> Result<Option<AllocatedAttempt>, ProtoError> {
        #[cfg(test)]
        let _post_drop_guard = PostDropGuard::new();
        let sec_hint = self.security_count_hint();
        let locking = observe::enabled().then(Instant::now);
        let mut rank_cap = locking
            .is_some()
            .then(|| Box::new(observation::RankPlacementCapture::for_batch(batch)));
        let mut scheduler = self.scheduler.lock().unwrap();
        let mut nodes = self.nodes.lock().unwrap();
        let local = self.local_enabled();
        let now = Instant::now();
        scheduler.security_count_hint = sec_hint;
        scheduler.cloud_enabled = self.cloud_enabled.load(Ordering::Acquire);
        let (capture_rank, rank_scan) = if let Some(b) = scheduler.batches.get(&batch) {
            if let Some(s) = b.scan.as_ref() {
                if let Some(start) = locking {
                    let _ = s.locking.set(start);
                }
                let _ = s.call.set(now);
            }
            if rank_cap.is_some() && b.input.kind() == ComputeKind::RankCorrelation {
                if let Some(scan) = b.scan.as_ref() {
                    (true, Some(scan.clone()))
                } else {
                    (false, None)
                }
            } else {
                (false, None)
            }
        } else {
            (false, None)
        };
        let finish_failed =
            |nodes: std::sync::MutexGuard<'_, BTreeMap<u64, Node>>,
             scheduler: std::sync::MutexGuard<'_, ComputeScheduler>,
             rank_cap: Option<Box<observation::RankPlacementCapture>>,
             rank_scan: Option<Arc<observation::Scan>>,
             override_outcome: Option<(observation::RankFrameOutcome, Option<u64>)>| {
                drop(nodes);
                drop(scheduler);
                #[cfg(test)]
                set_allocate_post_drop(true);
                if let (Some(mut cap), Some(scan)) = (rank_cap, rank_scan)
                    && cap.captured
                {
                    if let Some((outcome, winner_batch)) = override_outcome {
                        if outcome == observation::RankFrameOutcome::LostCrossFlow {
                            if cap.entered_cross_flow {
                                cap.outcome = outcome;
                            }
                        } else if cap.outcome == observation::RankFrameOutcome::None {
                            cap.outcome = outcome;
                        }
                        if winner_batch.is_some() {
                            cap.winning_other_batch_id = winner_batch;
                        }
                    }
                    cap.emit_outside_lock(&scan, None);
                }
            };
        let next = match scheduler.next_observed(
            &mut nodes,
            local,
            now,
            if capture_rank {
                rank_cap.as_deref_mut()
            } else {
                None
            },
        ) {
            Ok(next) => next,
            Err(err) => {
                finish_failed(
                    nodes,
                    scheduler,
                    rank_cap,
                    rank_scan,
                    Some((observation::RankFrameOutcome::HardError, None)),
                );
                return Err(err);
            }
        };
        if let Some(err) = scheduler
            .batches
            .get_mut(&batch)
            .and_then(|b| b.hard_error.take())
        {
            finish_failed(
                nodes,
                scheduler,
                rank_cap,
                rank_scan,
                Some((observation::RankFrameOutcome::HardError, None)),
            );
            return Err(err);
        }
        let Some(c) = next else {
            finish_failed(nodes, scheduler, rank_cap, rank_scan, None);
            return Ok(None);
        };
        if c.batch != batch {
            finish_failed(
                nodes,
                scheduler,
                rank_cap,
                rank_scan,
                Some((observation::RankFrameOutcome::LostCrossFlow, Some(c.batch))),
            );
            return Ok(None);
        }
        let n = nodes.get_mut(&c.worker).unwrap();
        let mut a = scheduler.charge(c, n, self.next_id(), self.next_id(), now);
        let (reply, rx) = oneshot::channel();
        let workload = scheduler.batches[&batch].task_id;
        if let Some(s) = &scheduler.batches[&batch].scan {
            let granted = Instant::now();
            let _ = s.grant.set(granted);
            a.observed_grant = Some(granted);
        }
        n.pending.insert(
            a.req_id,
            Pending {
                cancel_requested: false,
                sampled: false,
                workload,
                progress_tx,
                reply,
                load: Some(a.load),
            },
        );
        n.gap();
        self.updates.send_replace(());
        drop(nodes);
        drop(scheduler);
        #[cfg(test)]
        set_allocate_post_drop(true);
        let pending = match (capture_rank, rank_cap, rank_scan) {
            (true, Some(mut cap), Some(scan)) if cap.captured => {
                debug_assert_eq!(cap.tile.is_some(), a.tile.is_some());
                cap.outcome = observation::RankFrameOutcome::Granted;
                cap.attempt_id = a.attempt_id;
                cap.req_id = a.req_id;
                cap.winner_worker_id = a.worker;
                cap.run_epoch = a.run_epoch;
                cap.reserved_threads = a.load.threads.min(u32::MAX as usize) as u32;
                cap.occupancy = match a.load.occupancy {
                    Occupancy::Shared => observation::OccupancyKind::Shared,
                    Occupancy::Serial => observation::OccupancyKind::Serial,
                    Occupancy::CpuTraining => observation::OccupancyKind::CpuTraining,
                };
                cap.requested_mb = a.requested_mb;
                cap.chunk_id = Some(a.chunk.chunk_id);
                cap.range_start = Some(a.chunk.range.start);
                cap.range_end = Some(a.chunk.range.end);
                cap.deadline_ms = a.deadline.saturating_duration_since(now).as_millis() as u64;
                Some(observation::PendingRankPlacement::new(cap, scan))
            }
            _ => None,
        };
        Ok(Some((a, rx, pending)))
    }
    pub(super) fn set_backpressure(&self, batch: u64, paused: bool) {
        let mut s = self.scheduler.lock().unwrap();
        if let Some(b) = s.batches.get_mut(&batch)
            && b.backpressure_paused != paused
        {
            b.backpressure_paused = paused;
            self.updates.send_replace(());
        }
    }
    pub(super) fn release_batch(&self, batch: u64) {
        let mut s = self.scheduler.lock().unwrap();
        if let Some(b) = s.batches.remove(&batch) {
            self.scale_wake.notify_one();
            let mut nodes = self.nodes.lock().unwrap();
            let flow_key = b.task_id.flow_key();
            for a in b.active.values() {
                s.flows.get_mut(&flow_key).unwrap().service -= a.chunk.estimate / a.weight;
                let pending_on_worker = nodes
                    .get_mut(&a.worker)
                    .is_some_and(|n| n.cancel_pending(&a.session_id, a.req_id));
                if pending_on_worker {
                    if let Some(lease) = s.leases.get_mut(&a.attempt_id) {
                        lease.cancelled = true;
                    }
                } else {
                    s.leases.remove(&a.attempt_id);
                }
            }
            if !s
                .batches
                .values()
                .any(|other| other.task_id.flow_key() == flow_key)
            {
                s.flows.get_mut(&flow_key).unwrap().ready = false;
            }
        }
        self.updates.send_replace(());
    }
}
