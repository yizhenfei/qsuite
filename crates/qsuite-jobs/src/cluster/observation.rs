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
}
impl Scan {
    pub fn report(&self) {
        let at = |v: &OnceLock<Instant>| v.get().copied().and_then(offset);
        let counts = |v: &[AtomicU64; 6]| v.each_ref().map(|n| n.load(Relaxed));
        event("batch", || {
            json!({"scope":self.scope,"batch_id":self.batch_id,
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
          "widths":counts(&self.widths),"expressions":counts(&self.expressions),"core_us":counts(&self.core_us)})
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
