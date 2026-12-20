#![allow(
    clippy::float_arithmetic,
    reason = "WFQ, EFT and EMA operate on estimated core-seconds"
)]
#[cfg(test)]
mod tests;

use super::batch::Input;
use super::*;
use crate::{Capacity, DemandSlice};
use qsuite_storage::{
    sqlite::SqlitePool,
    tasks::{ComputeCostStat, TaskPriority, TaskStore},
};
use std::{ops::Range, time::Instant};

const VERSION: i64 = 3;
const PER_TASK: usize = 8;
pub(super) const MAX_EXACT_WAVES: usize = 6;
const GLOBAL: usize = 128;
const TASK_BYTES: usize = 4 * MAX_MESSAGE_BYTES;
pub(super) const STREAM_BUFFER_WATERMARK: usize = TASK_BYTES / 2;
const GLOBAL_BYTES: usize = 16 * MAX_MESSAGE_BYTES;
const WINDOW: f64 = 10.;
const REFILL: f64 = 5.;

#[derive(Clone, Debug, Default, Serialize)]
pub struct SchedulerDemandSnapshot {
    pub work: Vec<DemandSlice>,
    #[serde(skip)]
    pub releases: HashMap<u64, Vec<(usize, f64)>>,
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
        self.unassigned + self.worker_queued + self.in_flight_remaining + self.forecast_core_secs
    }
}

#[derive(Clone, Copy)]
pub struct SupplyForecast {
    pub task_id: i64,
    pub run_epoch: i64,
    pub kind: ComputeKind,
    pub units: usize,
    pub max_parallelism: usize,
    pub expires_at: Instant,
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum CostBucket {
    Kind(ComputeKind),
    GruPrepare,
    GruEvaluate,
    GruScreen,
    GruExact,
    LgbmFold,
}

impl From<ComputeKind> for CostBucket {
    fn from(kind: ComputeKind) -> Self {
        match kind {
            ComputeKind::EvalLgbm => Self::LgbmFold,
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
                GruEvalTask::Exact { .. } => Self::GruExact,
            },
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
            Self::LgbmFold => "EvalLgbm.Fold".into(),
        }
    }
    fn cold(self) -> (&'static str, f64) {
        match self {
            Self::Kind(kind) => cold(kind),
            Self::GruPrepare | Self::GruEvaluate => cold(ComputeKind::EvalGru),
            Self::GruScreen | Self::GruExact => cold(ComputeKind::ExactDedup),
            Self::LgbmFold => ("fold", cold(ComputeKind::EvalLgbm).1),
        }
    }
}

fn cold(kind: ComputeKind) -> (&'static str, f64) {
    use ComputeKind::*;
    match kind {
        RunBacktest => ("trading_day", 0.05),
        CompileStrategy => ("build", 15.),
        RunGruTrain => ("fold_seed", 60.),
        EvalGru => ("segment", 5.),
        RunCombine => ("fold", 30.),
        EvalSingleFactor | EvalLgbm => ("segment", 3.),
        ExactDedup | CurateScreen => ("comparison", 0.001),
        EvalCandidates | EvalSeeds => ("factor", 0.5),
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
#[derive(Clone, Debug)]
pub(super) struct Chunk {
    pub chunk_id: u64,
    pub range: Range<usize>,
    pub estimate: f64,
    pub failures: u32,
    pub retry_at: Instant,
    pub memory_retry: bool,
    pub min_memory_mb: u64,
    pub avoid: Option<u64>,
}
pub(super) struct ComputeBatch {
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
}
impl ComputeBatch {
    pub fn pending(&self) -> bool {
        self.cursor < self.input.ordered_enqueued() || !self.retries.is_empty()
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
    pub fn retry_smaller(&mut self, mut chunk: Chunk, mid: usize) {
        let right = mid..chunk.range.end;
        let total = self.input.units(chunk.range.clone());
        let estimate =
            chunk.estimate * self.input.units(right.clone()) as f64 / total.max(1) as f64;
        chunk.range.end = mid;
        chunk.estimate -= estimate;
        chunk.failures = 0;
        chunk.retry_at = Instant::now();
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
    pub batch_id: u64,
    pub run_epoch: i64,
    pub chunk: Chunk,
    pub attempt_id: u64,
    pub worker: u64,
    pub session_id: String,
    pub req_id: u64,
    pub memory: u64,
    pub weight: f64,
    pub deadline: Instant,
    pub load: Load,
}
#[derive(Clone, Copy)]
pub(super) struct Load {
    pub estimate: f64,
    pub threads: usize,
    pub serial: bool,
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
        let share = (n.effective_threads() as f64 / active.max(1) as f64).min(self.threads as f64);
        let floor = self.estimate.min(0.001);
        let time_remaining = (self.estimate - ms as f64 * share / 1000.).max(floor);
        let progress_remaining = t
            .request_progress
            .get(&req)
            .copied()
            .filter(|f| f.is_finite())
            .map_or(time_remaining, |f| {
                (self.estimate * (1.0 - f.clamp(0.0, 1.0))).max(floor)
            });
        (time_remaining.min(progress_remaining), true, false)
    }
    fn reserve(self, remaining: f64) -> f64 {
        remaining.min(self.threads as f64 * WINDOW)
    }
}
impl Node {
    fn assigned_waves(&self) -> usize {
        self.pending
            .values()
            .filter_map(|p| p.load)
            .map(|load| load.threads)
            .sum::<usize>()
            .div_ceil(self.effective_threads().max(1))
    }
    fn gap(&mut self) -> Option<(f64, f64)> {
        let threads = self.effective_threads() as f64;
        if !self.active() || threads == 0. {
            return None;
        }
        let mut used = 0.;
        let mut count = 0;
        for (&req, p) in &self.pending {
            if let Some(load) = p.load {
                count += 1;
                used += load.reserve(if p.reply.is_closed() {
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
            return None;
        }
        let seconds = used / threads;
        if seconds < REFILL {
            self.refilling = true;
        }
        if seconds >= WINDOW {
            self.refilling = false;
        }
        self.refilling.then_some((threads * WINDOW - used, seconds))
    }
}
#[derive(Default)]
pub(super) struct ComputeScheduler {
    pub batches: BTreeMap<u64, ComputeBatch>,
    flows: HashMap<FlowKey, Flow>,
    costs: HashMap<String, ComputeCostStat>,
    forecasts: HashMap<(i64, ComputeKind), SupplyForecast>,
    stats: SchedulerDemandSnapshot,
    surplus: HashSet<u64>,
    cold_fetch_secs: f64,
}
struct Choice {
    worker: u64,
    batch: u64,
    retry: Option<usize>,
    end: usize,
    estimate: f64,
    finish: f64,
}
impl ComputeScheduler {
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
        total <= GLOBAL_BYTES
            && own <= TASK_BYTES
            && (!new || (count < PER_TASK && self.batches.len() < GLOBAL))
    }
    pub fn debit_forecast_item(
        &mut self,
        task_id: WorkloadId,
        run_epoch: i64,
        kind: ComputeKind,
        units: usize,
        parallelism_delta: usize,
    ) {
        if let Some(id) = task_id.task_id()
            && let Some(f) = self.forecasts.get_mut(&(id, kind))
            && f.run_epoch == run_epoch
        {
            f.units = f.units.saturating_sub(units);
            if f.kind == ComputeKind::RunGruTrain {
                f.max_parallelism = f.max_parallelism.saturating_sub(parallelism_delta);
            }
        }
    }
    pub fn submit(&mut self, b: ComputeBatch, priority: TaskPriority) {
        if !b.input.is_ordered()
            && let Some(id) = b.task_id.task_id()
            && let Some(f) = self.forecasts.get_mut(&(id, b.input.payload.kind()))
            && f.run_epoch == b.run_epoch
        {
            f.units = f.units.saturating_sub(b.input.work_units);
            if f.kind == ComputeKind::RunGruTrain {
                f.max_parallelism = f.max_parallelism.saturating_sub(1);
            }
        }
        self.flows.entry(b.task_id.flow_key()).or_default().weight = weight(priority);
        self.batches.insert(b.batch_id, b);
    }
    fn next(
        &mut self,
        nodes: &mut BTreeMap<u64, Node>,
        local: bool,
        now: Instant,
    ) -> Result<Option<Choice>, ProtoError> {
        let gaps: BTreeMap<_, _> = nodes
            .iter_mut()
            .filter(|(_, n)| local || n.remote())
            .filter_map(|(&id, n)| n.gap().map(|g| (id, g)))
            .collect();
        let mut choices: HashMap<FlowKey, Choice> = HashMap::new();
        // Prioritize non-streaming nested child batches (e.g. CurateScreen submitted inside
        // CurateInspect's on_chunk callback) over outer streaming batches of the same flow,
        // and skip any streaming batch currently blocked on channel backpressure.
        let mut ordered_batches: Vec<&ComputeBatch> = self.batches.values().collect();
        ordered_batches.sort_by_key(|b| (b.streaming, b.batch_id));
        for b in ordered_batches {
            if b.backpressure_paused {
                continue;
            }
            let flow_key = b.task_id.flow_key();
            if choices.contains_key(&flow_key) {
                continue;
            }
            let retry = b.retry(now);
            let is_ordered = b.input.is_ordered();
            let enqueued = b.input.ordered_enqueued();
            if retry.is_none() {
                if b.cursor >= enqueued {
                    continue;
                }
                let at_head = is_ordered && b.cursor == b.delivered;
                if !at_head && b.streaming && b.buffered_result_bytes >= STREAM_BUFFER_WATERMARK {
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
                continue;
            }
            let eligible = |id: u64, n: &Node| {
                b.pinned_worker.is_none_or(|target| id == target)
                    && if let Some(spec) = &ordered_spec {
                        n.hello.capabilities.supports_ordered_item(spec)
                    } else {
                        n.hello.capabilities.supports(&b.input.payload)
                    }
            };
            let memory_retry = c.is_some_and(|c| c.memory_retry);
            let exact = !is_ordered && matches!(b.input.payload, ComputeRequest::ExactDedup(_));
            let retained_capable = !memory_retry
                && !exact
                && !self.surplus.is_empty()
                && nodes.iter().any(|(id, n)| {
                    !self.surplus.contains(id) && n.usable(local) && eligible(*id, n)
                });
            let mut candidates: Vec<_> = gaps
                .iter()
                .filter(|(id, _)| {
                    (!retained_capable || !self.surplus.contains(id)) && eligible(**id, &nodes[id])
                })
                .collect();
            if is_ordered && retry.is_none() && b.cursor > b.delivered {
                let eligible_slots = nodes
                    .iter()
                    .filter(|(id, n)| {
                        (!retained_capable || !self.surplus.contains(id))
                            && n.usable(local)
                            && eligible(**id, n)
                    })
                    .map(|(_, n)| n.effective_threads())
                    .sum::<usize>();
                let lookahead_cap = eligible_slots.saturating_mul(2).max(2);
                if b.active.len().saturating_add(b.buffered_result_count) >= lookahead_cap {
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
                    candidates.retain(|(id, _)| score(**id) == best);
                }
            }
            use qsuite_factor_types::gru::{DevicePreference, GruBackendCapability};
            let device_pref = if let Some(spec) = &ordered_spec {
                (spec.kind == ComputeKind::RunGruTrain)
                    .then_some(spec.device_preference)
                    .flatten()
            } else if let ComputeRequest::RunGruTrain(req) = &b.input.payload {
                Some(req.device_preference)
            } else {
                None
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
            let mut best: Option<Choice> = None;
            let unit = if let Some(spec) = &ordered_spec {
                self.unit(spec.kind)
            } else {
                self.unit(&b.input.payload)
            };
            for (&id, &(gap, queue)) in candidates {
                let n = &nodes[&id];
                let threads = n.effective_threads();
                let (end, estimate) = if let Some(c) = c {
                    (c.range.end, c.estimate)
                } else if is_ordered {
                    let end = b.cursor + 1;
                    (end, b.input.units(b.cursor..end) as f64 * unit)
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
                    (end, b.input.units(b.cursor..end) as f64 * unit)
                };
                let item_max_par = ordered_spec
                    .as_ref()
                    .map_or(b.input.max_parallelism, |s| s.max_parallelism);
                let parallel = item_max_par.min(threads).min(if b.input.len() > 1 {
                    c.map_or_else(|| end - b.cursor, |x| x.range.len())
                } else {
                    usize::MAX
                });
                let warm = b.affinity == Some(id) || n.telemetry.warm_scopes.contains(&b.scope);
                let fetch = if warm {
                    0.
                } else {
                    let base = if self.cold_fetch_secs > 0. {
                        self.cold_fetch_secs
                    } else {
                        0.05
                    };
                    if n.remote() { base } else { base * 0.5 }
                };
                let finish = queue
                    + fetch
                    + estimate / parallel.max(1) as f64
                    + if c.is_some_and(|c| c.avoid == Some(id)) {
                        WINDOW
                    } else {
                        0.
                    };
                if best.as_ref().is_none_or(|v| finish < v.finish) {
                    best = Some(Choice {
                        worker: id,
                        batch: b.batch_id,
                        retry,
                        end,
                        estimate,
                        finish,
                    });
                }
            }
            if let Some(choice) = best {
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
                self.flows[a]
                    .service
                    .total_cmp(&self.flows[b].service)
                    .then_with(|| {
                        self.batches[&x.batch]
                            .submitted_at
                            .cmp(&self.batches[&y.batch].submitted_at)
                    })
                    .then(x.batch.cmp(&y.batch))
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
        let chunk = if let Some(i) = choice.retry {
            b.retries.remove(i)
        } else {
            let start = std::mem::replace(&mut b.cursor, choice.end);
            Chunk {
                chunk_id: start as u64,
                range: start..choice.end,
                estimate: choice.estimate,
                failures: 0,
                retry_at: now,
                memory_retry: false,
                min_memory_mb: 0,
                avoid: None,
            }
        };
        let flow = self.flows.get_mut(&b.task_id.flow_key()).unwrap();
        flow.service += chunk.estimate / flow.weight;
        let item_spec = b.input.ordered_spec(chunk.range.start);
        let item_kind = item_spec
            .as_ref()
            .map_or_else(|| b.input.payload.kind(), |s| s.kind);
        let max_par = item_spec
            .as_ref()
            .map_or(b.input.max_parallelism, |s| s.max_parallelism);
        let threads = max_par
            .min(n.effective_threads())
            .min(if b.input.len() > 1 {
                chunk.range.len()
            } else {
                usize::MAX
            });
        let serial = if b.input.is_ordered() {
            matches!(
                item_kind,
                ComputeKind::RunBacktest
                    | ComputeKind::RunGruTrain
                    | ComputeKind::EvalSingleFactor
                    | ComputeKind::CompileStrategy
            )
        } else {
            matches!(
                b.input.payload,
                ComputeRequest::RunBacktest(_)
                    | ComputeRequest::RunGruTrain(_)
                    | ComputeRequest::EvalSingleFactor(_)
                    | ComputeRequest::CompileStrategy(_)
            ) || matches!(
                &b.input.payload,
                ComputeRequest::EvalGru(r)
                    if matches!(r.task, GruEvalTask::Prepare | GruEvalTask::Evaluate(_))
            )
        };
        let load = Load {
            estimate: chunk.estimate,
            threads,
            serial,
            report_seq: n.telemetry.report_seq,
        };
        let min_deadline = match item_kind {
            ComputeKind::RunGruTrain => 7200.,
            ComputeKind::RunCombine | ComputeKind::RunBacktest => 3600.,
            _ => 300.,
        };
        let deadline = now
            + Duration::from_secs_f64(
                (chunk.estimate * 10. / threads.max(1) as f64).clamp(min_deadline, 86400.),
            );
        let attempt = Attempt {
            batch_id: b.batch_id,
            run_epoch: b.run_epoch,
            chunk,
            attempt_id,
            worker: choice.worker,
            session_id: n.hello.session_id.clone(),
            req_id,
            memory: n.hello.memory_limit_mb,
            weight: flow.weight,
            deadline,
            load,
        };
        b.active.insert(attempt_id, attempt.clone());
        attempt
    }
    pub fn settle(&mut self, a: &Attempt, stats: ChunkExecStats, success: bool) -> bool {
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
        true
    }
    fn snapshot(
        &self,
        nodes: &BTreeMap<u64, Node>,
        local: bool,
        now: Instant,
    ) -> SchedulerDemandSnapshot {
        let mut s = self.stats.clone();
        for (&id, n) in nodes {
            if !n.active() || (!local && !n.remote()) {
                continue;
            }
            let mut reserved = 0;
            for (&req, p) in &n.pending {
                if let Some(load) = p.load
                    && (p.reply.is_closed() || (load.serial && load.remaining(n, req).1))
                {
                    reserved += load.threads;
                    s.releases.entry(id).or_default().push((
                        load.threads,
                        load.remaining(n, req).0 / load.threads.max(1) as f64,
                    ));
                    if load.serial {
                        s.serial_threads += 1;
                    }
                }
            }
            s.available_threads += n.effective_threads().saturating_sub(reserved);
        }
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
            let slice = |core_secs, parallelism: usize, min_memory_mb: u64| DemandSlice {
                task_id: b.task_id.task_id(),
                kind: batch_kind,
                lightgbm: requires_lightgbm,
                required_gru_backend,
                required_target_abi: required_target_abi.clone(),
                min_memory_mb,
                core_secs,
                parallelism: parallelism.max(1),
            };
            let enqueued = b.input.ordered_enqueued();
            if b.cursor < enqueued {
                let w = b.input.units(b.cursor..enqueued) as f64 * self.unit(batch_kind);
                s.unassigned += w;
                let limit = if b.input.len() > 1 {
                    enqueued - b.cursor
                } else {
                    b.input.work_units
                };
                s.work.push(slice(w, b.input.max_parallelism.min(limit), 0));
            }
            for c in &b.retries {
                s.unassigned += c.estimate;
                s.work.push(slice(
                    c.estimate,
                    c.range.len().min(b.input.max_parallelism),
                    c.min_memory_mb,
                ));
            }
            for a in b.active.values() {
                let Some(n) = nodes.get(&a.worker) else {
                    s.unassigned += a.chunk.estimate;
                    s.work.push(slice(
                        a.chunk.estimate,
                        a.load.threads,
                        a.chunk.min_memory_mb,
                    ));
                    continue;
                };
                if !n.pending.contains_key(&a.req_id) {
                    continue;
                }
                let (remaining, running, waiting) = a.load.remaining(n, a.req_id);
                if !waiting && (!running || !a.load.serial) {
                    s.work
                        .push(slice(remaining, a.load.threads, a.chunk.min_memory_mb));
                }
                if waiting {
                    s.memory_wait_core_secs += remaining;
                } else if !running {
                    s.worker_queued += remaining;
                } else if !a.load.serial {
                    s.in_flight_remaining += remaining;
                }
            }
        }
        for f in self
            .forecasts
            .values()
            .filter(|f| f.expires_at > now && f.units > 0 && f.max_parallelism > 0)
        {
            let w = f.units as f64 * self.unit(f.kind);
            s.work.push(DemandSlice {
                task_id: Some(f.task_id),
                kind: f.kind,
                lightgbm: matches!(f.kind, ComputeKind::RunCombine | ComputeKind::EvalLgbm),
                required_gru_backend: None,
                required_target_abi: None,
                min_memory_mb: 0,
                core_secs: w,
                parallelism: f.max_parallelism.min(f.units),
            });
            s.forecast_core_secs += w;
            s.forecast_parallelism += f.max_parallelism.min(f.units);
        }
        s
    }
}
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
        let local = self.local_limit() > 0;
        let demand = scheduler.snapshot(&nodes, local, Instant::now());
        let worker = *self.worker.lock().unwrap();
        let boot = (local
            && !self.local_failed.load(Ordering::Acquire)
            && !nodes
                .values()
                .any(|n| !n.remote() && (n.active() || n.manual))
            && (demand.unassigned > 0. || demand.forecast_core_secs > 0.))
            .then(|| Capacity {
                ready_secs: 1.,
                threads: worker
                    .compute_threads
                    .unwrap_or_else(|| std::thread::available_parallelism().map_or(1, usize::from)),
                memory_mb: worker.memory_limit_mb.unwrap_or(u64::MAX),
                capabilities: WorkerCapabilities::new(true),
            });
        (demand, self.snapshot_locked(&nodes), boot)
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
            self.local_limit() > 0,
            Instant::now(),
        )
    }
    pub(crate) fn forecast(&self, f: SupplyForecast) {
        let mut scheduler = self.scheduler.lock().unwrap();
        let now = Instant::now();
        scheduler
            .forecasts
            .retain(|_, v| v.expires_at > now && v.units > 0);
        let key = (f.task_id, f.kind);
        if f.units == 0 || f.max_parallelism == 0 {
            if scheduler
                .forecasts
                .get(&key)
                .is_some_and(|old| old.run_epoch == f.run_epoch)
            {
                scheduler.forecasts.remove(&key);
            }
            self.scale_wake.notify_one();
        } else if f.kind != ComputeKind::FinalizeRound && f.expires_at > now {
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
        task: Option<(i64, i64)>,
        core_secs: f64,
    ) {
        let task = task.filter(|_| core_secs > 0.);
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
            if let Some((task_id, run_epoch)) = task {
                TaskStore::add_task_core_secs_in(
                    tx,
                    task_id,
                    run_epoch,
                    core_secs,
                    &Utc::now().to_rfc3339(),
                )?;
            }
            Ok(())
        }) {
            tracing::warn!(error=%e,"compute cost persistence failed");
        }
    }
    pub(super) fn allocate(
        &self,
        batch: u64,
        progress_tx: Option<mpsc::UnboundedSender<KernelProgress>>,
    ) -> Result<Option<(Attempt, oneshot::Receiver<Reply>)>, ProtoError> {
        let mut scheduler = self.scheduler.lock().unwrap();
        let mut nodes = self.nodes.lock().unwrap();
        let local = self.local_limit() > 0;
        let now = Instant::now();
        let Some(c) = scheduler.next(&mut nodes, local, now)? else {
            return Ok(None);
        };
        if c.batch != batch {
            return Ok(None);
        }
        let n = nodes.get_mut(&c.worker).unwrap();
        let a = scheduler.charge(c, n, self.next_id(), self.next_id(), now);
        let (reply, rx) = oneshot::channel();
        let workload = scheduler.batches[&batch].task_id;
        n.pending.insert(
            a.req_id,
            Pending {
                workload,
                progress_tx,
                reply,
                load: Some(a.load),
            },
        );
        n.gap();
        self.updates.send_replace(());
        Ok(Some((a, rx)))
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
                if let Some(n) = nodes.get_mut(&a.worker)
                    && let Some(p) = n.pending.get_mut(&a.req_id)
                {
                    p.progress_tx = None;
                    n.send(MasterToWorker::Cancel { req_id: a.req_id });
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
