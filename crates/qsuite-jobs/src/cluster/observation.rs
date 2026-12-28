//! Scheduler critical sections only touch counters and monotonic instants.
use super::*;
use observe::{Action, Key, Scope, Winner, event, offset, us};
use serde_json::json;
use std::{
    sync::{OnceLock, atomic::Ordering::Relaxed},
    time::Instant,
};

impl WorkloadId {
    pub(super) fn observable(self) -> bool {
        matches!(
            self,
            Self::FactorEval(_)
                | Self::BacktestTask(_)
                | Self::FactorSetBuild(_)
                | Self::GruRun(_)
                | Self::CombineRun(_)
                | Self::SegmentLgbmEval(..)
        )
    }
}

#[derive(Default)]
pub(super) struct Scan {
    pub scope: Scope,
    pub batch_id: u64,
    pub first: OnceLock<Instant>,
    pub call: OnceLock<Instant>,
    pub locking: OnceLock<Instant>,
    pub ready: OnceLock<(Instant, Instant)>,
    pub collect: OnceLock<(Instant, Instant)>,
    pub candidate: OnceLock<Instant>,
    pub grant: OnceLock<Instant>,
    pub same: AtomicU64,
    pub cross: AtomicU64,
    pub backoff: AtomicU64,
    pub empty: AtomicU64,
    pub busy: AtomicU64,
    pub wait: AtomicU64,
    pub admitted: OnceLock<Instant>,
    pub rejected: OnceLock<(Instant, &'static str)>,
    pub admission_wait: AtomicU64,
    pub winner: OnceLock<Winner>,
    pub accepted: AtomicU64,
    pub attempts: AtomicU64,
    pub local_start: OnceLock<Instant>,
    pub child: OnceLock<Instant>,
    pub drained: OnceLock<Instant>,
    pub registering: OnceLock<Instant>,
    pub local_end: OnceLock<Instant>,
    pub widths: [AtomicU64; 6],
    pub expressions: [AtomicU64; 6],
    pub core_us: [AtomicU64; 6],
    pub rank_granted_frames: AtomicU64,
    pub rank_failed_frames: AtomicU64,
    pub rank_failed_emitted: AtomicU64,
    pub rank_failed_suppressed: AtomicU64,
    pub rank_failed_suppressed_pending: AtomicU64,
    pub rank_failed_last_sig: AtomicU64,
    pub rank_truncated_frames: AtomicU64,
}
impl Scan {
    pub fn report(&self) {
        let at = |v: &OnceLock<Instant>| v.get().copied().and_then(offset);
        let counts = |v: &[AtomicU64; 6]| v.each_ref().map(|n| n.load(Relaxed));
        let rank_granted = self.rank_granted_frames.load(Relaxed);
        let rank_failed = self.rank_failed_frames.load(Relaxed);
        let rank_summary = (rank_granted > 0 || rank_failed > 0).then(|| {
            json!({
                "granted_frames": rank_granted,
                "failed_frames": rank_failed,
                "failed_emitted": self.rank_failed_emitted.load(Relaxed),
                "failed_suppressed": self.rank_failed_suppressed.load(Relaxed),
                "failed_suppressed_pending": self.rank_failed_suppressed_pending.load(Relaxed),
                "truncated_frames": self.rank_truncated_frames.load(Relaxed),
            })
        });
        event("batch", || {
            let mut obj = json!({"scope":self.scope,"batch_id":self.batch_id,
          "admitted_us":at(&self.admitted),"reject_us":self.rejected.get().and_then(|(t,_)|offset(*t)),
          "reject":self.rejected.get().map(|(_,r)|r),"admission_wait_us":self.admission_wait.load(Relaxed),
          "ready":self.ready.get().map(|&(a,b)| [offset(a), offset(b)]),
          "locking_us":at(&self.locking),"collect":self.collect.get().map(|&(a,b)| [offset(a), offset(b)]),
          "call_us":at(&self.call),"scan_us":at(&self.first),"candidate_us":at(&self.candidate),"grant_us":at(&self.grant),
          "same_flow":self.same.load(Relaxed),"cross_flow":self.cross.load(Relaxed),"backoff":self.backoff.load(Relaxed),
          "ineligible":self.empty.load(Relaxed),"resources":self.busy.load(Relaxed),"wait_us":self.wait.load(Relaxed),
          "local_start_us":at(&self.local_start),"child_lock_us":at(&self.child),"drained_us":at(&self.drained),
          "register_us":at(&self.registering),"local_end_us":at(&self.local_end),
          "attempts":self.attempts.load(Relaxed),"accepted":self.accepted.load(Relaxed),
          "widths":counts(&self.widths),"expressions":counts(&self.expressions),"core_us":counts(&self.core_us)});
            if let Some(summary) = rank_summary
                && let Some(map) = obj.as_object_mut()
            {
                map.insert("rank_placement".into(), summary);
            }
            obj
        });
    }
    #[expect(
        clippy::float_arithmetic,
        reason = "convert existing per-chunk core seconds into microseconds for diagnostic buckets"
    )]
    fn count(&self, action: &Action, width: usize, stats: ChunkExecStats) {
        self.accepted.fetch_add(1, Relaxed);
        if action.expressions == Some(width) && width as u64 == stats.completed_units {
            let bucket = [1, 8, 32, 128, 256].partition_point(|n| *n < width);
            self.widths[bucket].fetch_add(1, Relaxed);
            self.expressions[bucket].fetch_add(width as u64, Relaxed);
            self.core_us[bucket].fetch_add((stats.compute_core_secs * 1_000_000.) as u64, Relaxed);
        }
    }
}

#[derive(Default)]
pub(super) struct Handoff {
    pub submit: Option<Instant>,
    pub pending: Option<Instant>,
    pub poll: Option<Instant>,
    pub received: Option<Instant>,
    pub ready: Option<Instant>,
    pub taken: Option<Instant>,
    pub branch: Option<&'static str>,
}

impl Handoff {
    fn fields(&self) -> serde_json::Value {
        json!({"submit_us":self.submit.and_then(offset),
            "last_pending_us":self.pending.and_then(offset),"poll_us":self.poll.and_then(offset),
            "received_us":self.received.and_then(offset),"ready_us":self.ready.and_then(offset),
            "taken_us":self.taken.and_then(offset),"branch":self.branch})
    }
}

pub(super) struct Trace {
    pub handoff: Handoff,
    pub scan: Arc<Scan>,
    pub key: Key,
    pub identifiable: bool,
    pub worker: u64,
    pub chunk: u64,
    pub attempt: u64,
    pub range: std::ops::Range<usize>,
    pub action: Option<Action>,
    pub model: Option<usize>,
    pub decision: Instant,
    pub post_accept: Option<(Instant, Instant)>,
    pub granted: Option<Instant>,
    pub allocated: Instant,
    pub cleared: Option<Instant>,
    pub rtt: Option<Instant>,
    pub encoded: Option<Instant>,
    pub enqueued: Option<Instant>,
    pub resumed: Option<Instant>,
    pub joined: Option<Instant>,
    pub accept: Option<Instant>,
    pub validated: Option<Instant>,
    pub settle_return: Option<Instant>,
    pub inserted: Option<Instant>,
    pub settled: Option<bool>,
    pub stats: Option<ChunkExecStats>,
    pub status: &'static str,
    pub error: Option<ErrorKind>,
    pub disposition: &'static str,
    pub sampled: bool,
}
impl Trace {
    pub fn start(scan: &Option<Arc<Scan>>, a: &scheduler::Attempt) -> Option<Box<Self>> {
        let scan = scan.as_ref()?;
        let allocated = Instant::now();
        let key = Key::new(&a.session_id, a.req_id);
        scan.attempts.fetch_add(1, Relaxed);
        Some(Box::new(Self {
            handoff: Handoff::default(),
            scan: scan.clone(),
            key,
            identifiable: !a.session_id.is_empty()
                && a.req_id > 0
                && a.worker > 0
                && scan.scope.task_id.is_some()
                && scan.scope.run_epoch == Some(a.run_epoch),
            worker: a.worker,
            chunk: a.chunk.chunk_id,
            attempt: a.attempt_id,
            range: a.chunk.range.clone(),
            action: None,
            model: None,
            // charge() records the granting pass's lock-acquired time.
            // send() will reuse started_at for the existing RPC metric.
            decision: a.started_at,
            post_accept: None,
            granted: a.observed_grant,
            allocated,
            cleared: None,
            rtt: None,
            encoded: None,
            enqueued: None,
            resumed: None,
            joined: None,
            accept: None,
            validated: None,
            settle_return: None,
            inserted: None,
            settled: None,
            stats: None,
            status: "unsent",
            error: None,
            disposition: "abandoned",
            sampled: false,
        }))
    }
    pub fn scope(&self) -> Scope {
        Scope {
            model: self.model.or(self.scan.scope.model),
            ..self.scan.scope
        }
    }
    pub fn accepted(&mut self, stats: ChunkExecStats) {
        self.inserted = Some(Instant::now());
        self.disposition = "inserted";
        if let Some(action) = &self.action {
            self.scan.count(action, self.range.len(), stats);
            if self.identifiable
                && self.settled == Some(true)
                && self.enqueued.is_some()
                && matches!(
                    action.kind,
                    ComputeKind::RunBacktest | ComputeKind::RunCryptoBacktest
                )
            {
                let _ = self.scan.winner.set(Winner {
                    scope: self.scan.scope,
                    key: self.key.clone(),
                    batch_id: self.scan.batch_id,
                    attempt_id: self.attempt,
                    worker_id: self.worker,
                });
            }
        }
    }
}
impl Drop for Trace {
    fn drop(&mut self) {
        if !self.sampled && self.disposition == "inserted" {
            return;
        }
        let scope = self.scope();
        event("attempt", || {
            json!({"scope":scope,"key":self.key,"batch_id":self.scan.batch_id,
            "handoff":self.sampled.then(|| self.handoff.fields()),"worker_id":self.worker,"chunk_id":self.chunk,"attempt_id":self.attempt,"range":self.range,
            "decision_us":offset(self.decision),"post_accept":self.post_accept.map(|(a,b)| [offset(a),offset(b)]),
            "request":self.action,"identifiable":self.identifiable,"grant_us":self.granted.and_then(offset),"allocated_us":offset(self.allocated),"cleared_us":self.cleared.and_then(offset),
            "send":if self.enqueued.is_some(){"enqueued"}else{"unsent"},
            "rtt_start_us":self.rtt.and_then(offset),"encoded_us":self.encoded.and_then(offset),
            "enqueued_us":self.enqueued.and_then(offset),"resumed_us":self.resumed.and_then(offset),
            "rtt_us":self.rtt.zip(self.resumed).map(|(t,end)|us(end.saturating_duration_since(t))),
            "joined_us":self.joined.and_then(offset),"accept_us":self.accept.and_then(offset),
            "validated_us":self.validated.and_then(offset),"settle_return_us":self.settle_return.and_then(offset),
            "inserted_us":self.inserted.and_then(offset),"settled":self.settled,"status":self.status,
            "error":self.error,"disposition":self.disposition,"stats":self.stats,"sampled":self.sampled})
        });
    }
}

pub(super) const MAX_RANK_CANDIDATES: usize = 32;
pub(super) const MAX_RANK_FAILED_FRAMES_PER_BATCH: u64 = 32;
static RANK_FRAME_SEQ: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
#[repr(u8)]
pub(super) enum CandidateState {
    #[default]
    EligiblePendingBudget,
    Admitted,
    Scored,
    IneligibleDraining,
    IneligibleLocalDisabled,
    IneligiblePinned,
    IneligibleCapability,
    ExcludedIdleMemory,
    ExcludedIdleScratch,
    ExcludedIdleSlot,
    ExcludedCurrentMemory,
    ExcludedCurrentScratch,
    ExcludedCurrentSlot,
    ExcludedRejectedMemory,
    ExcludedRejectedDisk,
    ExcludedRejectedSlot,
    ExcludedRejectedWorker,
    ExcludedStarvingReserved,
    ExcludedSurplusConcentrated,
    ExcludedNoGap,
    ExcludedMemoryRetry,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(u8)]
pub(super) enum GapOutcome {
    #[default]
    NotIdleFeasible,
    Admitted,
    ExcludedCurrentMemory,
    ExcludedCurrentScratch,
    ExcludedCurrentSlot,
    ExcludedRejectedMemory,
    ExcludedRejectedDisk,
    ExcludedRejectedSlot,
    ExcludedRejectedWorker,
    ExcludedStarvingReserved,
    ExcludedSurplusConcentrated,
}

impl GapOutcome {
    fn excluded_state(self) -> Option<CandidateState> {
        match self {
            Self::NotIdleFeasible => None,
            Self::Admitted => Some(CandidateState::Admitted),
            Self::ExcludedCurrentMemory => Some(CandidateState::ExcludedCurrentMemory),
            Self::ExcludedCurrentScratch => Some(CandidateState::ExcludedCurrentScratch),
            Self::ExcludedCurrentSlot => Some(CandidateState::ExcludedCurrentSlot),
            Self::ExcludedRejectedMemory => Some(CandidateState::ExcludedRejectedMemory),
            Self::ExcludedRejectedDisk => Some(CandidateState::ExcludedRejectedDisk),
            Self::ExcludedRejectedSlot => Some(CandidateState::ExcludedRejectedSlot),
            Self::ExcludedRejectedWorker => Some(CandidateState::ExcludedRejectedWorker),
            Self::ExcludedStarvingReserved => Some(CandidateState::ExcludedStarvingReserved),
            Self::ExcludedSurplusConcentrated => Some(CandidateState::ExcludedSurplusConcentrated),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
#[repr(u8)]
pub(super) enum FetchSource {
    WarmAffinity,
    WarmScope,
    ObservedWorker,
    ColdGlobal,
    ColdGlobalLocalHalf,
    DefaultCold,
    DefaultLocalHalf,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
#[repr(u8)]
pub(super) enum RankFrameOutcome {
    #[default]
    #[serde(rename = "no_candidate")]
    None,
    Granted,
    LostCrossFlow,
    NoEligibleNodes,
    NoCandidate,
    LookaheadCap,
    SameFlow,
    Backoff,
    NoReadyItem,
    BufferWatermark,
    Paused,
    HardError,
    MissingSpec,
    SendFailed,
    NotDispatched,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
#[repr(u8)]
pub(super) enum OccupancyKind {
    #[default]
    Shared,
    Serial,
    CpuTraining,
}

#[derive(Clone, Copy)]
pub(super) struct NodeScalar {
    pub worker_id: u64,
    pub kind: qsuite_worker_proto::WorkerKind,
    pub state: CandidateState,
}

impl Default for NodeScalar {
    fn default() -> Self {
        Self {
            worker_id: 0,
            kind: qsuite_worker_proto::WorkerKind::Local,
            state: CandidateState::default(),
        }
    }
}

#[derive(Clone, Copy, Default)]
pub(super) struct GapThreadScalar {
    pub worker_id: u64,
    pub effective_threads: u32,
}

#[derive(Clone, Copy, Default)]
pub(super) struct BudgetScalar {
    pub worker_id: u64,
    pub demand_memory_mb: u64,
    pub current_mem_avail_mb: u64,
    pub idle_mem_limit_mb: u64,
    pub mem_pressured: bool,
    pub excluded_idle: Option<CandidateState>,
}

#[derive(Clone, Copy, Default)]
pub(super) struct GapVisitScalar {
    pub worker_id: u64,
    pub gap_secs: f64,
    pub queue_secs: f64,
    pub in_dispatch_pool: bool,
    pub outcome: GapOutcome,
}

#[derive(Clone, Copy, Default)]
pub(super) struct ScoredScalar {
    pub worker_id: u64,
    pub effective_threads: u32,
    pub avoid: bool,
    pub gap_secs: f64,
    pub queue_secs: f64,
    pub fetch_secs: f64,
    pub fetch_source: Option<FetchSource>,
    pub estimate_core_secs: f64,
    pub compute_secs: f64,
    pub avoid_penalty_secs: f64,
    pub finish_secs: f64,
    pub item_max_parallelism: Option<u32>,
    pub scoring_parallelism: Option<u32>,
    pub units: u32,
}

#[derive(Clone, Copy)]
pub(super) struct WinnerDetail {
    pub worker_id: u64,
    pub kind: qsuite_worker_proto::WorkerKind,
    pub effective_threads: u32,
    pub mem_pressured: bool,
    pub demand_memory_mb: u64,
    pub current_mem_avail_mb: u64,
    pub idle_mem_limit_mb: u64,
    pub scored: ScoredScalar,
}

impl Default for WinnerDetail {
    fn default() -> Self {
        Self {
            worker_id: 0,
            kind: qsuite_worker_proto::WorkerKind::Local,
            effective_threads: 0,
            mem_pressured: false,
            demand_memory_mb: 0,
            current_mem_avail_mb: 0,
            idle_mem_limit_mb: 0,
            scored: ScoredScalar::default(),
        }
    }
}

/// Materialized outside locks by merging the bounded, sorted append-only stage arrays.
/// Any field whose stage was not evaluated for this node remains explicitly `None`.
#[derive(Clone, Copy, Debug)]
pub(super) struct CandidateView {
    pub worker_id: u64,
    pub remote: bool,
    pub effective_threads: Option<u32>,
    pub state: CandidateState,
    pub scored: bool,
    pub in_dispatch_pool: Option<bool>,
    pub has_gap: Option<bool>,
    pub mem_pressured: Option<bool>,
    pub avoid: Option<bool>,
    pub demand_memory_mb: Option<u64>,
    pub current_mem_avail_mb: Option<u64>,
    pub idle_mem_limit_mb: Option<u64>,
    pub gap_secs: Option<f64>,
    pub queue_secs: Option<f64>,
    pub fetch_secs: Option<f64>,
    pub fetch_source: Option<FetchSource>,
    pub estimate_core_secs: Option<f64>,
    pub compute_secs: Option<f64>,
    pub avoid_penalty_secs: Option<f64>,
    pub finish_secs: Option<f64>,
    pub item_max_parallelism: Option<u32>,
    pub scoring_parallelism: Option<u32>,
    pub units: Option<u32>,
}

impl CandidateView {
    fn from_node(n: NodeScalar) -> Self {
        Self {
            worker_id: n.worker_id,
            remote: n.kind == qsuite_worker_proto::WorkerKind::Remote,
            effective_threads: None,
            state: n.state,
            scored: false,
            in_dispatch_pool: None,
            has_gap: None,
            mem_pressured: None,
            avoid: None,
            demand_memory_mb: None,
            current_mem_avail_mb: None,
            idle_mem_limit_mb: None,
            gap_secs: None,
            queue_secs: None,
            fetch_secs: None,
            fetch_source: None,
            estimate_core_secs: None,
            compute_secs: None,
            avoid_penalty_secs: None,
            finish_secs: None,
            item_max_parallelism: None,
            scoring_parallelism: None,
            units: None,
        }
    }

    fn from_winner(w: WinnerDetail) -> Self {
        let s = w.scored;
        Self {
            worker_id: w.worker_id,
            remote: w.kind == qsuite_worker_proto::WorkerKind::Remote,
            effective_threads: Some(w.effective_threads),
            state: CandidateState::Scored,
            scored: true,
            in_dispatch_pool: Some(true),
            has_gap: Some(true),
            mem_pressured: Some(w.mem_pressured),
            avoid: Some(s.avoid),
            demand_memory_mb: Some(w.demand_memory_mb),
            current_mem_avail_mb: Some(w.current_mem_avail_mb),
            idle_mem_limit_mb: Some(w.idle_mem_limit_mb),
            gap_secs: Some(s.gap_secs),
            queue_secs: Some(s.queue_secs),
            fetch_secs: Some(s.fetch_secs),
            fetch_source: s.fetch_source,
            estimate_core_secs: Some(s.estimate_core_secs),
            compute_secs: Some(s.compute_secs),
            avoid_penalty_secs: Some(s.avoid_penalty_secs),
            finish_secs: Some(s.finish_secs),
            item_max_parallelism: s.item_max_parallelism,
            scoring_parallelism: s.scoring_parallelism,
            units: Some(s.units),
        }
    }
}

fn finite(v: f64) -> Option<f64> {
    v.is_finite().then_some(v)
}

fn tile_json(tile: Option<correlation::TileIdentity>) -> serde_json::Value {
    match tile {
        Some(t) => json!({
            "rows": [t.rows_start, t.rows_end],
            "cols": [t.cols_start, t.cols_end],
            "spill": t.spill,
            "units": t.units,
        }),
        None => serde_json::Value::Null,
    }
}

fn candidate_json(c: &CandidateView) -> serde_json::Value {
    let mut obj = json!({
        "worker_id": c.worker_id,
        "remote": c.remote,
        "effective_threads": c.effective_threads,
        "state": c.state,
        "scored": c.scored,
        "in_dispatch_pool": c.in_dispatch_pool,
        "has_gap": c.has_gap,
        "mem_pressured": c.mem_pressured,
        "avoid": c.avoid,
        "demand_memory_mb": c.demand_memory_mb,
        "current_mem_avail_mb": c.current_mem_avail_mb,
        "idle_mem_limit_mb": c.idle_mem_limit_mb,
    });
    if c.scored
        && let Some(map) = obj.as_object_mut()
    {
        map.insert("gap_secs".into(), json!(c.gap_secs.and_then(finite)));
        map.insert("queue_secs".into(), json!(c.queue_secs.and_then(finite)));
        map.insert("fetch_secs".into(), json!(c.fetch_secs.and_then(finite)));
        map.insert("fetch_source".into(), json!(c.fetch_source));
        map.insert(
            "estimate_core_secs".into(),
            json!(c.estimate_core_secs.and_then(finite)),
        );
        map.insert(
            "compute_secs".into(),
            json!(c.compute_secs.and_then(finite)),
        );
        map.insert(
            "avoid_penalty_secs".into(),
            json!(c.avoid_penalty_secs.and_then(finite)),
        );
        map.insert("finish_secs".into(), json!(c.finish_secs.and_then(finite)));
        map.insert("item_max_parallelism".into(), json!(c.item_max_parallelism));
        map.insert("scoring_parallelism".into(), json!(c.scoring_parallelism));
        map.insert("units".into(), json!(c.units));
    }
    obj
}

fn fnv1a_byte(hash: u64, byte: u8) -> u64 {
    (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
}

fn fnv1a_u64(mut hash: u64, value: u64) -> u64 {
    for byte in value.to_le_bytes() {
        hash = fnv1a_byte(hash, byte);
    }
    hash
}

#[derive(Clone, Copy)]
pub(super) struct RankPlacementCapture {
    pub target_batch: u64,
    pub captured: bool,
    pub outcome: RankFrameOutcome,
    pub is_ordered: bool,
    pub batch_len: usize,
    pub local_enabled: bool,
    pub concentrate: Option<bool>,
    pub is_retry: Option<bool>,
    pub memory_retry: Option<bool>,
    pub busy_retries: Option<u32>,
    pub avoid_worker: Option<u64>,
    pub chunk_id: Option<u64>,
    pub range_start: Option<usize>,
    pub range_end: Option<usize>,
    pub tile: Option<correlation::TileIdentity>,
    pub blocked_reason: Option<&'static str>,
    pub unit_core_secs: Option<f64>,
    pub cold_fetch_secs: f64,
    pub total_nodes: u32,
    pub recorded_nodes: u16,
    pub truncated_nodes: u32,
    max_recorded_id: u64,
    gap_threads: [GapThreadScalar; MAX_RANK_CANDIDATES],
    gap_threads_count: u8,
    nodes: [NodeScalar; MAX_RANK_CANDIDATES],
    budgets: [BudgetScalar; MAX_RANK_CANDIDATES],
    budget_count: u16,
    gap_visits: [GapVisitScalar; MAX_RANK_CANDIDATES],
    gap_visit_count: u16,
    pub gaps_scanned: bool,
    mem_retry_excluded: [u64; MAX_RANK_CANDIDATES],
    mem_retry_excluded_count: u16,
    scored: [ScoredScalar; MAX_RANK_CANDIDATES],
    scored_count: u16,
    pub winner_candidate: Option<WinnerDetail>,
    pub attempt_id: u64,
    pub req_id: u64,
    pub winner_worker_id: u64,
    pub run_epoch: i64,
    pub reserved_threads: u32,
    pub occupancy: OccupancyKind,
    pub requested_mb: u64,
    pub deadline_ms: u64,
    pub winning_other_batch_id: Option<u64>,
    pub entered_cross_flow: bool,
}

impl RankPlacementCapture {
    pub(super) fn for_batch(target_batch: u64) -> Self {
        Self {
            target_batch,
            captured: false,
            outcome: RankFrameOutcome::None,
            is_ordered: false,
            batch_len: 0,
            local_enabled: false,
            concentrate: None,
            is_retry: None,
            memory_retry: None,
            busy_retries: None,
            avoid_worker: None,
            chunk_id: None,
            range_start: None,
            range_end: None,
            tile: None,
            blocked_reason: None,
            unit_core_secs: None,
            cold_fetch_secs: 0.,
            total_nodes: 0,
            recorded_nodes: 0,
            truncated_nodes: 0,
            max_recorded_id: 0,
            gap_threads: [GapThreadScalar::default(); MAX_RANK_CANDIDATES],
            gap_threads_count: 0,
            nodes: [NodeScalar::default(); MAX_RANK_CANDIDATES],
            budgets: [BudgetScalar::default(); MAX_RANK_CANDIDATES],
            budget_count: 0,
            gap_visits: [GapVisitScalar::default(); MAX_RANK_CANDIDATES],
            gap_visit_count: 0,
            gaps_scanned: false,
            mem_retry_excluded: [0; MAX_RANK_CANDIDATES],
            mem_retry_excluded_count: 0,
            scored: [ScoredScalar::default(); MAX_RANK_CANDIDATES],
            scored_count: 0,
            winner_candidate: None,
            attempt_id: 0,
            req_id: 0,
            winner_worker_id: 0,
            run_epoch: 0,
            reserved_threads: 0,
            occupancy: OccupancyKind::Shared,
            requested_mb: 0,
            deadline_ms: 0,
            winning_other_batch_id: None,
            entered_cross_flow: false,
        }
    }

    pub(super) fn reset_eval_buffers(&mut self) {
        self.blocked_reason = None;
        self.concentrate = None;
        self.unit_core_secs = None;
        self.entered_cross_flow = false;
        self.total_nodes = 0;
        self.recorded_nodes = 0;
        self.truncated_nodes = 0;
        self.max_recorded_id = 0;
        self.budget_count = 0;
        self.gap_visit_count = 0;
        self.gaps_scanned = false;
        self.mem_retry_excluded_count = 0;
        self.scored_count = 0;
        self.winner_candidate = None;
    }

    #[inline]
    pub(super) fn reset_gap_threads(&mut self) {
        self.gap_threads_count = 0;
    }

    #[inline]
    pub(super) fn push_gap_threads(&mut self, worker_id: u64, effective_threads: u32) {
        let idx = usize::from(self.gap_threads_count);
        if idx < MAX_RANK_CANDIDATES {
            self.gap_threads[idx] = GapThreadScalar {
                worker_id,
                effective_threads,
            };
            self.gap_threads_count = self.gap_threads_count.saturating_add(1);
        }
    }

    #[inline]
    pub(super) fn in_recorded_range(&self, worker_id: u64) -> bool {
        self.recorded_nodes > 0 && worker_id <= self.max_recorded_id
    }

    #[inline]
    pub(super) fn push_node(&mut self, node: NodeScalar) {
        self.total_nodes = self.total_nodes.saturating_add(1);
        let idx = usize::from(self.recorded_nodes);
        if idx < MAX_RANK_CANDIDATES {
            self.nodes[idx] = node;
            self.recorded_nodes = self.recorded_nodes.saturating_add(1);
            self.max_recorded_id = node.worker_id;
        } else {
            self.truncated_nodes = self.truncated_nodes.saturating_add(1);
        }
    }

    #[inline]
    pub(super) fn push_budget(&mut self, budget: BudgetScalar) {
        if !self.in_recorded_range(budget.worker_id) {
            return;
        }
        let idx = usize::from(self.budget_count);
        if idx < MAX_RANK_CANDIDATES {
            self.budgets[idx] = budget;
            self.budget_count = self.budget_count.saturating_add(1);
        }
    }

    #[inline]
    pub(super) fn push_gap_visit(&mut self, visit: GapVisitScalar) {
        if !self.in_recorded_range(visit.worker_id) {
            return;
        }
        let idx = usize::from(self.gap_visit_count);
        if idx < MAX_RANK_CANDIDATES {
            self.gap_visits[idx] = visit;
            self.gap_visit_count = self.gap_visit_count.saturating_add(1);
        }
    }

    #[inline]
    pub(super) fn push_memory_retry_excluded(&mut self, worker_id: u64) {
        if !self.in_recorded_range(worker_id) {
            return;
        }
        let idx = usize::from(self.mem_retry_excluded_count);
        if idx < MAX_RANK_CANDIDATES {
            self.mem_retry_excluded[idx] = worker_id;
            self.mem_retry_excluded_count = self.mem_retry_excluded_count.saturating_add(1);
        }
    }

    #[inline]
    pub(super) fn push_scored(&mut self, scored: ScoredScalar) {
        if !self.in_recorded_range(scored.worker_id) {
            return;
        }
        let idx = usize::from(self.scored_count);
        if idx < MAX_RANK_CANDIDATES {
            self.scored[idx] = scored;
            self.scored_count = self.scored_count.saturating_add(1);
        }
    }

    /// Merges the sorted bounded stage slices outside any lock in a single linear pass.
    pub(super) fn materialize_candidates(&self) -> Vec<CandidateView> {
        let n_len = usize::from(self.recorded_nodes);
        let gt_len = usize::from(self.gap_threads_count);
        let b_len = usize::from(self.budget_count);
        let g_len = usize::from(self.gap_visit_count);
        let m_len = usize::from(self.mem_retry_excluded_count);
        let s_len = usize::from(self.scored_count);
        let mut gti = 0usize;
        let mut bi = 0usize;
        let mut gi = 0usize;
        let mut mi = 0usize;
        let mut si = 0usize;
        let mut out = Vec::with_capacity(n_len);
        for &node in &self.nodes[..n_len] {
            let wid = node.worker_id;
            let mut view = CandidateView::from_node(node);
            while gti < gt_len && self.gap_threads[gti].worker_id < wid {
                gti += 1;
            }
            if gti < gt_len && self.gap_threads[gti].worker_id == wid {
                view.effective_threads = Some(self.gap_threads[gti].effective_threads);
                gti += 1;
            }
            while bi < b_len && self.budgets[bi].worker_id < wid {
                bi += 1;
            }
            let mut idle_ok = false;
            if bi < b_len && self.budgets[bi].worker_id == wid {
                let b = self.budgets[bi];
                bi += 1;
                view.demand_memory_mb = Some(b.demand_memory_mb);
                view.current_mem_avail_mb = Some(b.current_mem_avail_mb);
                view.idle_mem_limit_mb = Some(b.idle_mem_limit_mb);
                view.mem_pressured = Some(b.mem_pressured);
                if let Some(ex) = b.excluded_idle {
                    view.state = ex;
                } else {
                    idle_ok = true;
                }
            }
            while gi < g_len && self.gap_visits[gi].worker_id < wid {
                gi += 1;
            }
            let mut saw_gap = false;
            if gi < g_len && self.gap_visits[gi].worker_id == wid {
                let g = self.gap_visits[gi];
                gi += 1;
                saw_gap = true;
                view.has_gap = Some(true);
                view.in_dispatch_pool = Some(g.in_dispatch_pool);
                view.gap_secs = Some(g.gap_secs);
                view.queue_secs = Some(g.queue_secs);
                if view.state == CandidateState::EligiblePendingBudget
                    && let Some(next_state) = g.outcome.excluded_state()
                {
                    view.state = next_state;
                }
            }
            if self.gaps_scanned && idle_ok && !saw_gap {
                view.has_gap = Some(false);
                if view.state == CandidateState::EligiblePendingBudget {
                    view.state = CandidateState::ExcludedNoGap;
                }
            }
            while mi < m_len && self.mem_retry_excluded[mi] < wid {
                mi += 1;
            }
            if mi < m_len && self.mem_retry_excluded[mi] == wid {
                mi += 1;
                view.state = CandidateState::ExcludedMemoryRetry;
            }
            while si < s_len && self.scored[si].worker_id < wid {
                si += 1;
            }
            if si < s_len && self.scored[si].worker_id == wid {
                let s = self.scored[si];
                si += 1;
                view.effective_threads = Some(s.effective_threads);
                view.state = CandidateState::Scored;
                view.scored = true;
                view.avoid = Some(s.avoid);
                view.gap_secs = Some(s.gap_secs);
                view.queue_secs = Some(s.queue_secs);
                view.fetch_secs = Some(s.fetch_secs);
                view.fetch_source = s.fetch_source;
                view.estimate_core_secs = Some(s.estimate_core_secs);
                view.compute_secs = Some(s.compute_secs);
                view.avoid_penalty_secs = Some(s.avoid_penalty_secs);
                view.finish_secs = Some(s.finish_secs);
                view.item_max_parallelism = s.item_max_parallelism;
                view.scoring_parallelism = s.scoring_parallelism;
                view.units = Some(s.units);
            }
            out.push(view);
        }
        out
    }

    fn failure_signature(&self, materialized: &[CandidateView]) -> u64 {
        let mut h = 0xcbf2_9ce4_8422_2325_u64;
        h = fnv1a_byte(h, self.outcome as u8);
        h = fnv1a_u64(h, self.chunk_id.unwrap_or(u64::MAX));
        h = fnv1a_byte(h, self.is_retry.map_or(2, u8::from));
        if let Some(t) = self.tile {
            h = fnv1a_u64(h, t.rows_start as u64);
            h = fnv1a_u64(h, t.rows_end as u64);
            h = fnv1a_u64(h, t.cols_start as u64);
            h = fnv1a_u64(h, t.cols_end as u64);
            h = fnv1a_byte(h, u8::from(t.spill));
        }
        if let Some(reason) = self.blocked_reason {
            for &b in reason.as_bytes() {
                h = fnv1a_byte(h, b);
            }
        }
        h = fnv1a_u64(h, u64::from(self.total_nodes));
        for c in materialized {
            h = fnv1a_u64(h, c.worker_id);
            h = fnv1a_byte(h, c.state as u8);
            h = fnv1a_u64(h, c.effective_threads.map_or(u64::MAX, u64::from));
        }
        h
    }

    pub(super) fn emit_outside_lock(self, scan: &Scan, winner_session: Option<&str>) {
        debug_assert_ne!(self.outcome, RankFrameOutcome::Granted);
        self.emit_resolved(scan, winner_session, None, None);
    }

    fn emit_resolved(
        self,
        scan: &Scan,
        winner_session: Option<&str>,
        action: Option<&'static str>,
        sampled_override: Option<bool>,
    ) {
        if self.truncated_nodes > 0 {
            scan.rank_truncated_frames.fetch_add(1, Relaxed);
        }
        let granted = self.outcome == RankFrameOutcome::Granted;
        let materialized = if granted {
            None
        } else {
            Some(self.materialize_candidates())
        };
        let (key, identifiable, suppressed_before) = if granted {
            scan.rank_granted_frames.fetch_add(1, Relaxed);
            let session = winner_session.unwrap_or_default();
            let key = Key::new(session, self.req_id);
            let selected = sampled_override
                .unwrap_or_else(|| observe::is_selected(&key, ComputeKind::RankCorrelation));
            if !selected {
                return;
            }
            let identifiable = !session.is_empty()
                && self.req_id > 0
                && self.winner_worker_id > 0
                && scan.scope.task_id.is_some()
                && scan.scope.run_epoch == Some(self.run_epoch);
            (Some(key), identifiable, 0u64)
        } else {
            scan.rank_failed_frames.fetch_add(1, Relaxed);
            let sig = self.failure_signature(materialized.as_deref().unwrap_or(&[]));
            let emitted = scan.rank_failed_emitted.load(Relaxed);
            let prev_sig = scan.rank_failed_last_sig.load(Relaxed);
            let should_emit =
                emitted == 0 || (prev_sig != sig && emitted < MAX_RANK_FAILED_FRAMES_PER_BATCH);
            if !should_emit {
                scan.rank_failed_suppressed.fetch_add(1, Relaxed);
                scan.rank_failed_suppressed_pending.fetch_add(1, Relaxed);
                return;
            }
            let prev_emitted = scan.rank_failed_emitted.fetch_add(1, Relaxed);
            if prev_emitted >= MAX_RANK_FAILED_FRAMES_PER_BATCH {
                scan.rank_failed_emitted.fetch_sub(1, Relaxed);
                scan.rank_failed_suppressed.fetch_add(1, Relaxed);
                scan.rank_failed_suppressed_pending.fetch_add(1, Relaxed);
                return;
            }
            scan.rank_failed_last_sig.store(sig, Relaxed);
            (
                None,
                false,
                scan.rank_failed_suppressed_pending.swap(0, Relaxed),
            )
        };
        let frame_id = RANK_FRAME_SEQ.fetch_add(1, Relaxed);
        let action = granted.then_some(action).flatten();
        event("rank_placement", || {
            let views = materialized.unwrap_or_else(|| self.materialize_candidates());
            let candidates: Vec<serde_json::Value> = views.iter().map(candidate_json).collect();
            let winner = if granted {
                let mut w = json!({
                    "worker_id": self.winner_worker_id,
                    "remote": self.winner_candidate.map(|c| c.kind == qsuite_worker_proto::WorkerKind::Remote),
                    "effective_threads": self.winner_candidate.map(|c| c.effective_threads),
                    "reserved_threads": self.reserved_threads,
                    "occupancy": self.occupancy,
                    "requested_mb": self.requested_mb,
                    "deadline_ms": self.deadline_ms,
                    "finish_secs": self.winner_candidate.and_then(|c| finite(c.scored.finish_secs)),
                });
                if let (Some(wc), Some(map)) = (self.winner_candidate, w.as_object_mut()) {
                    map.insert(
                        "details".into(),
                        candidate_json(&CandidateView::from_winner(wc)),
                    );
                }
                w
            } else {
                serde_json::Value::Null
            };
            json!({
                "frame_id": frame_id,
                "scope": scan.scope,
                "batch_id": self.target_batch,
                "outcome": self.outcome,
                "identifiable": identifiable,
                "key": key,
                "action": action,
                "attempt_id": granted.then_some(self.attempt_id),
                "winning_other_batch_id": self.winning_other_batch_id,
                "chunk_id": self.chunk_id,
                "range": self.range_start.zip(self.range_end).map(|(s, e)| [s, e]),
                "is_ordered": self.is_ordered,
                "batch_len": self.batch_len,
                "is_retry": self.is_retry,
                "memory_retry": self.memory_retry,
                "busy_retries": self.busy_retries,
                "avoid_worker": self.avoid_worker,
                "tile": tile_json(self.tile),
                "blocked_reason": self.blocked_reason,
                "local_enabled": self.local_enabled,
                "concentrate": self.concentrate,
                "unit_core_secs": self.unit_core_secs.and_then(finite),
                "cold_fetch_secs": finite(self.cold_fetch_secs),
                "tie_break": "strict_lt_worker_id_asc",
                "total_nodes": self.total_nodes,
                "recorded_nodes": self.recorded_nodes,
                "truncated_nodes": self.truncated_nodes,
                "suppressed_before": suppressed_before,
                "winner": winner,
                "candidates": candidates,
            })
        });
    }
}

/// Defers emitting a `RankCorrelation` placement frame until `Dispatch::send`
/// has constructed the final transmitted payload outside all locks, so
/// `rank_placement.action`, `dispatch.request.action`, and `attempt.request.action`
/// come from the exact same `Action::new(&payload)` instance.
pub(super) struct PendingRankPlacement {
    cap: Option<Box<RankPlacementCapture>>,
    scan: Arc<Scan>,
}

impl PendingRankPlacement {
    pub(super) fn new(cap: Box<RankPlacementCapture>, scan: Arc<Scan>) -> Self {
        Self {
            cap: Some(cap),
            scan,
        }
    }

    pub(super) fn emit_dispatched(
        mut self,
        session_id: &str,
        action: &observe::Action,
        sampled: bool,
    ) {
        if let Some(mut cap) = self.cap.take() {
            cap.outcome = RankFrameOutcome::Granted;
            cap.emit_resolved(
                &self.scan,
                Some(session_id),
                Some(action.action),
                Some(sampled),
            );
        }
    }

    pub(super) fn emit_failed(mut self, outcome: RankFrameOutcome) {
        debug_assert_ne!(outcome, RankFrameOutcome::Granted);
        if let Some(mut cap) = self.cap.take() {
            cap.outcome = outcome;
            cap.emit_resolved(&self.scan, None, None, None);
        }
    }
}

impl Drop for PendingRankPlacement {
    fn drop(&mut self) {
        if let Some(mut cap) = self.cap.take() {
            cap.outcome = RankFrameOutcome::NotDispatched;
            cap.emit_resolved(&self.scan, None, None, None);
        }
    }
}
