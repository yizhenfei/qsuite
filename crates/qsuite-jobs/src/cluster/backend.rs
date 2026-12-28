use super::observation::{Scan, Trace};
use super::*;
use super::{
    batch::{Input, ReadyItem, result_size},
    scheduler::{Attempt, ComputeBatch, CostBucket},
};
use qsuite_mining::ComputeBackend;
use qsuite_storage::tasks::{TaskPriority, TaskStatus, TaskStore};
use serde_json::json;
use std::time::Instant;
use tokio::sync::oneshot::error::RecvError;

use std::ops::Range;

mod study;

pub(super) mod accounting;
#[cfg(test)]
mod market_lock_tests;
use accounting::{Outcome, RequestMetrics, TaskMetrics};

struct ChunkLease {
    cluster: Arc<WorkerCluster>,
    batch_id: u64,
    bytes: usize,
    ordered_end: Option<usize>,
}
impl Drop for ChunkLease {
    fn drop(&mut self) {
        let mut scheduler = self.cluster.scheduler.lock().unwrap();
        if let Some(b) = scheduler.batches.get_mut(&self.batch_id) {
            b.bytes = b.bytes.saturating_sub(self.bytes);
            b.buffered_result_bytes = b.buffered_result_bytes.saturating_sub(self.bytes);
            if let Some(end) = self.ordered_end {
                b.buffered_result_count = b.buffered_result_count.saturating_sub(1);
                b.delivered = b.delivered.max(end);
            }
        }
        self.cluster.updates.send_replace(());
    }
}

type StreamChunk = Result<(Range<usize>, u64, ComputeResponse, ChunkLease), ProtoError>;
type OrderedChunk =
    Result<(Range<usize>, u64, ComputeResponse, ChunkLease), (Option<Range<usize>>, ProtoError)>;
type ReadyChunks = BTreeMap<usize, (usize, u64, usize, ComputeResponse)>;

struct TaggedProgress {
    idx: usize,
    progress: KernelProgress,
}

#[allow(clippy::large_enum_variant)]
enum OrderedEvent {
    Progress(TaggedProgress),
    Chunk(OrderedChunk),
    NeedMore(usize),
}

#[allow(clippy::large_enum_variant)]
enum ProducerMsg {
    Item { idx: usize, item: ReadyItem },
    Error(ProtoError),
    Done,
}

// Before submission there is no ticket. Keep admission diagnostics on
// cancellation as well, without releasing a non-existent batch.
struct Admission(Option<Arc<Scan>>);
impl Drop for Admission {
    fn drop(&mut self) {
        if let Some(scan) = &self.0 {
            scan.report();
        }
    }
}

struct Ticket(Arc<WorkerCluster>, u64, Option<Arc<Scan>>);
impl Drop for Ticket {
    fn drop(&mut self) {
        self.0.release_batch(self.1);
        if let Some(s) = &self.2 {
            s.report();
        }
    }
}

struct BackpressureGuard<'a>(&'a WorkerCluster, u64);
impl<'a> BackpressureGuard<'a> {
    fn enter(cluster: &'a WorkerCluster, batch_id: u64) -> Self {
        cluster.set_backpressure(batch_id, true);
        Self(cluster, batch_id)
    }
}
impl Drop for BackpressureGuard<'_> {
    fn drop(&mut self) {
        self.0.set_backpressure(self.1, false);
    }
}

struct BatchAccounting {
    scope: Option<observe::Scope>,
    cluster: Arc<WorkerCluster>,
    kind: CostBucket,
    task: Option<TaskMetrics>,
    samples: Vec<ChunkExecStats>,
    core_secs: f64,
}

impl BatchAccounting {
    fn flush(&mut self) {
        // Zero-CPU rejections can be frequent. Coalesce them until a normal
        // cost flush, a periodic checkpoint or the end of this batch.
        if !self.samples.is_empty()
            || self.core_secs > 0.
            || self.task.as_ref().is_some_and(TaskMetrics::due)
        {
            self.persist();
        }
    }
    fn persist(&mut self) {
        let mut span = self
            .scope
            .filter(|_| {
                !self.samples.is_empty() || self.task.as_ref().is_some_and(|t| !t.is_empty())
            })
            .map(|s| s.span("accounting"));
        self.cluster
            .record(self.kind, &self.samples, self.task.as_ref(), self.core_secs);
        if let Some(s) = &mut span {
            s.status = "returned";
        }
        self.samples.clear();
        self.core_secs = 0.;
        if let Some(task) = &mut self.task {
            task.clear();
        }
    }
    #[allow(
        clippy::float_arithmetic,
        reason = "accumulate worker-reported core-seconds"
    )]
    fn add(
        &mut self,
        request: RequestMetrics<'_>,
        outcome: Outcome,
        reply: Option<ChunkExecStats>,
    ) {
        request.log(self.task.as_ref(), outcome, reply);
        let stats = reply.unwrap_or_default();
        let stage = self
            .task
            .as_mut()
            .map(|task| task.add(request, outcome, stats));
        if stats.compute_core_secs.is_finite() && stats.compute_core_secs > 0. {
            self.core_secs += stats.compute_core_secs;
            if let Some(stage) = stage {
                stage.compute_core_secs += stats.compute_core_secs;
                if !stats.is_cpu_time_exact {
                    stage.estimated_core_secs += stats.compute_core_secs;
                }
            }
        }
    }
}

impl Drop for BatchAccounting {
    fn drop(&mut self) {
        self.persist();
    }
}

struct WorkerWait {
    scan: Option<Arc<Scan>>,
    id: u64,
    cluster: Arc<WorkerCluster>,
    task: Option<(i64, i64)>,
    on_waiting: Option<Arc<dyn Fn(bool) + Send + Sync>>,
    reason: Option<qsuite_storage::tasks::WaitReason>,
    startup_failed: bool,
}

impl WorkerWait {
    fn set(&mut self, next: Option<qsuite_storage::tasks::WaitReason>) {
        if self.reason == next {
            return;
        }
        let was_waiting = self.reason.is_some();
        let is_waiting = next.is_some();
        self.reason = next;
        if was_waiting != is_waiting
            && let Some(callback) = &self.on_waiting
        {
            callback(is_waiting);
        }
        if let Some(task) = self.task {
            self.cluster.project_wait(task, self.id, next);
        }
    }
}

impl Drop for WorkerWait {
    fn drop(&mut self) {
        self.set(None);
    }
}

pub(super) fn resource_backoff(base: Duration, attempt: u32, seed: u64) -> Duration {
    let shift = attempt.saturating_sub(1).min(5);
    let exp = base
        .saturating_mul(1u32 << shift)
        .min(Duration::from_secs(30));
    let jitter_max_ms = (exp.as_millis() as u64 / 5).max(1);
    let jitter_ms =
        (seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1) >> 32) % jitter_max_ms;
    exp.saturating_add(Duration::from_millis(jitter_ms))
        .min(Duration::from_secs(30))
}

pub(super) struct ResourceWaitTracker {
    cluster: Arc<WorkerCluster>,
    task: Option<(i64, i64)>,
    chunk_key: String,
    elapsed_ms: u64,
    active_since: Option<Instant>,
    last_saved: Option<Instant>,
    last_reason: Option<&'static str>,
    alerted: bool,
    suspended: HashSet<String>,
}

impl ResourceWaitTracker {
    pub(super) fn new(
        cluster: Arc<WorkerCluster>,
        task: Option<(i64, i64)>,
        chunk_key: String,
    ) -> Self {
        let elapsed_ms = task
            .map(|(tid, ep)| cluster.load_resource_wait_ms(tid, ep, &chunk_key))
            .unwrap_or(0);
        Self {
            cluster,
            task,
            chunk_key,
            elapsed_ms,
            active_since: None,
            last_saved: None,
            last_reason: None,
            alerted: false,
            suspended: HashSet::new(),
        }
    }
    pub(super) fn update(
        &mut self,
        waiting_reason: Option<&'static str>,
        now: Instant,
    ) -> Result<(), ProtoError> {
        let is_resource_wait = matches!(
            waiting_reason,
            Some("slot" | "temporary_disk" | "memory" | "backoff" | "worker")
        );
        if !is_resource_wait {
            // Exclude probe time, but retain past waits until useful progress.
            self.flush_at(now);
            return Ok(());
        }
        let since = *self.active_since.get_or_insert(now);
        let total_ms = self
            .elapsed_ms
            .saturating_add(now.saturating_duration_since(since).as_millis() as u64);
        let reason_changed = self.last_reason != waiting_reason;
        self.last_reason = waiting_reason;
        if let Some((tid, ep)) = self.task
            && (reason_changed
                || self
                    .last_saved
                    .is_none_or(|t| now.saturating_duration_since(t) >= Duration::from_secs(5)))
        {
            self.cluster
                .save_resource_wait_ms(tid, ep, &self.chunk_key, total_ms, waiting_reason);
            self.last_saved = Some(now);
        }
        let timeout = self.cluster.resource_wait_timeout();
        if !self.alerted && total_ms >= timeout.as_millis() as u64 {
            let reason = waiting_reason.unwrap_or("memory");
            let snapshot = self.cluster.resource_snapshot_summary();
            let Some((tid, ep)) = self.task else {
                return Err(ProtoError::ResourceLimitExceeded(format!(
                    "resource wait timeout after {}ms (limit={}ms, reason={reason}, chunk={}): {snapshot}",
                    total_ms,
                    timeout.as_millis(),
                    self.chunk_key
                )));
            };
            self.alerted = true;
            self.cluster
                .save_resource_wait_ms(tid, ep, &self.chunk_key, total_ms, waiting_reason);
            tracing::warn!(task_id = tid, run_epoch = ep, chunk = %self.chunk_key, reason,
                elapsed_wait_ms = total_ms, %snapshot, "task still waiting for capacity");
        }
        Ok(())
    }
    fn saved(&self) -> bool {
        self.last_saved.is_some() || self.elapsed_ms > 0
    }
    fn progressed(&mut self, kind: ComputeKind, index: usize) {
        if !self.saved() && self.suspended.is_empty() {
            return;
        }
        let key = format!("{kind:?}:{index}");
        if key == self.chunk_key {
            self.resolved();
        } else if self.suspended.remove(&key)
            && let Some((task_id, epoch)) = self.task
        {
            self.cluster.clear_resource_wait(task_id, epoch, &key);
        }
    }
    pub(super) fn resolved(&mut self) {
        if self.saved()
            && let Some((tid, ep)) = self.task
        {
            self.cluster.clear_resource_wait(tid, ep, &self.chunk_key);
        }
        self.active_since = None;
        self.last_saved = None;
        self.last_reason = None;
        self.elapsed_ms = 0;
        self.alerted = false;
    }
    fn reset_chunk(&mut self, next_chunk_key: String) {
        if self.chunk_key != next_chunk_key {
            self.flush();
            if self.saved() {
                self.suspended.insert(self.chunk_key.clone());
            }
            self.suspended.remove(&next_chunk_key);
            self.chunk_key = next_chunk_key;
            self.elapsed_ms = self
                .task
                .map(|(tid, ep)| self.cluster.load_resource_wait_ms(tid, ep, &self.chunk_key))
                .unwrap_or(0);
            self.active_since = None;
            self.last_saved = None;
            self.last_reason = None;
            self.alerted = false;
        }
    }
    fn flush(&mut self) {
        self.flush_at(Instant::now());
    }
    fn flush_at(&mut self, now: Instant) {
        if let Some(since) = self.active_since.take() {
            self.elapsed_ms = self
                .elapsed_ms
                .saturating_add(now.saturating_duration_since(since).as_millis() as u64);
            if let Some((tid, ep)) = self.task {
                self.cluster.save_resource_wait_ms(
                    tid,
                    ep,
                    &self.chunk_key,
                    self.elapsed_ms,
                    self.last_reason,
                );
            }
            self.last_saved = Some(now);
        }
    }
}

impl Drop for ResourceWaitTracker {
    fn drop(&mut self) {
        self.flush();
    }
}

fn wire_error(e: ComputeErrorWire) -> ProtoError {
    match e.kind {
        ErrorKind::Cancelled => ProtoError::Cancelled,
        ErrorKind::DrainingRejected => ProtoError::DrainingRejected,
        ErrorKind::InsufficientMemory => ProtoError::InsufficientMemory(e.message),
        ErrorKind::ResourceBusy => ProtoError::ResourceBusy(e.message),
        ErrorKind::ResourceLimitExceeded => ProtoError::ResourceLimitExceeded(e.message),
        ErrorKind::InsufficientTemporaryDisk => ProtoError::InsufficientTemporaryDisk(e.message),
        ErrorKind::CapabilityUnavailable => ProtoError::CapabilityUnavailable(e.message),
        ErrorKind::AbiMismatch => ProtoError::AbiMismatch(e.message),
        ErrorKind::PluginCacheMiss => ProtoError::PluginCacheMiss(e.message),
        ErrorKind::ManifestMismatch => ProtoError::ManifestMismatch(e.message),
        ErrorKind::Transient => ProtoError::Storage(e.message),
        ErrorKind::DeterministicInput if e.message == ProtoError::TooLarge.to_string() => {
            ProtoError::TooLarge
        }
        ErrorKind::DeterministicInput => ProtoError::Config(e.message),
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RetryFailureKind {
    Timeout,
    Disconnected,
    WorkerError,
}

#[derive(Debug)]
struct RunError(ProtoError, Option<RetryFailureKind>);

impl From<ProtoError> for RunError {
    fn from(error: ProtoError) -> Self {
        Self(error, None)
    }
}

impl From<std::io::Error> for RunError {
    fn from(error: std::io::Error) -> Self {
        Self(ProtoError::Io(error), None)
    }
}

fn timeout_exhausted_error(kind: ComputeKind, timeouts: u32) -> ProtoError {
    let hint = if kind == ComputeKind::RankCorrelation {
        "reduce matrix size or split into smaller factor correlation batches"
    } else {
        "reduce request size or split into smaller chunks"
    };
    ProtoError::Storage(format!(
        "worker chunk timeout: {kind:?} exceeded max timeout retries ({timeouts}/{}); {hint}",
        scheduler::MAX_EXECUTION_TIMEOUTS
    ))
}

#[derive(Clone)]
struct Dispatch {
    cluster: Arc<WorkerCluster>,
    workload: WorkloadId,
    observation: observe::Scope,
    claim: Option<(i64, i64)>,
    study: Option<Arc<qsuite_factor_service::StudyDispatchGuard>>,
    prefetch: bool,
    manifest: Option<String>,
    manifest_pin: Option<Arc<ManifestPin>>,
    scope: String,
    affinity: Option<u64>,
    on_waiting: Option<Arc<dyn Fn(bool) + Send + Sync>>,
    drain: Arc<AtomicBool>,
    epoch: Option<i64>,
    #[cfg(test)]
    timeout: Option<(Duration, Arc<std::sync::atomic::AtomicUsize>)>,
}

#[cfg(test)]
pub(super) fn retry_resource_busy_for_test(
    cluster: &Arc<WorkerCluster>,
    workload: WorkloadId,
    attempt: Attempt,
) -> std::result::Result<(), ProtoError> {
    let dispatch = Dispatch {
        cluster: Arc::clone(cluster),
        workload,
        observation: observe::Scope::task(workload.task_id().unwrap_or(1), 1),
        claim: None,
        study: None,
        prefetch: false,
        manifest: None,
        manifest_pin: None,
        scope: String::new(),
        affinity: None,
        on_waiting: None,
        drain: Arc::new(AtomicBool::new(false)),
        epoch: Some(1),
        timeout: None,
    };
    dispatch
        .retry(
            attempt,
            ProtoError::ResourceBusy("occupied".into()),
            ChunkExecStats::default(),
            true,
            RetryFailureKind::WorkerError,
            None,
        )
        .map_err(|e| e.0)
}
type AttemptResult = (
    Attempt,
    Result<Result<Reply, RecvError>, tokio::time::error::Elapsed>,
    Instant,
    Option<Box<Trace>>,
);
// Keep the original timeout and RTT endpoint. A final receiver poll may
// start before send() returns. Only its Ready value proves receipt.
async fn receive_attempt(
    a: Attempt,
    mut rx: oneshot::Receiver<Reply>,
    deadline: Instant,
    mut trace: Option<Box<Trace>>,
) -> AttemptResult {
    let reply = if let Some(t) = trace.as_mut().filter(|t| t.sampled) {
        let tracked = std::future::poll_fn(move |cx| {
            let start = Instant::now();
            let result = std::pin::Pin::new(&mut rx).poll(cx);
            match &result {
                std::task::Poll::Pending => t.handoff.pending = Some(Instant::now()),
                std::task::Poll::Ready(Ok(_)) => {
                    t.handoff.poll = Some(start);
                    t.handoff.received = Some(Instant::now());
                }
                std::task::Poll::Ready(Err(_)) => {}
            }
            result
        });
        tokio::time::timeout_at(deadline.into(), tracked).await
    } else {
        tokio::time::timeout_at(deadline.into(), rx).await
    };
    let mut done = (a, reply, Instant::now(), trace);
    // The child returns Ready on this poll. There is no yield after this point.
    if let Some(t) = done.3.as_mut().filter(|t| t.sampled) {
        t.handoff.ready = Some(Instant::now());
    }
    done
}

// Mark the actual JoinSet removal before bookkeeping or ordered-item checks.
fn collected(
    mut done: Result<AttemptResult, tokio::task::JoinError>,
    branch: &'static str,
) -> Result<AttemptResult, tokio::task::JoinError> {
    if let Ok((_, _, _, Some(t))) = &mut done
        && t.sampled
    {
        t.handoff.taken = Some(Instant::now());
        t.handoff.branch = Some(branch);
    }
    done
}

#[cfg(test)]
fn next_test_deadline(
    timeout: &Option<(Duration, Arc<std::sync::atomic::AtomicUsize>)>,
    deadline: Instant,
) -> Instant {
    if let Some((d, remaining)) = timeout
        && remaining
            .try_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_sub(1))
            .is_ok()
    {
        return Instant::now() + *d;
    }
    deadline
}

impl Dispatch {
    fn scope(&self) -> observe::Scope {
        observe::Scope {
            task_id: self.workload.task_id(),
            // The DB epoch is a business input and can change before the first pin.
            // Never promote it to a diagnostic identity for a stale executor.
            run_epoch: self.claim.and_then(|(id, epoch)| {
                (self.workload.task_id() == Some(id)
                    && self.epoch.is_none_or(|actual| actual == epoch))
                .then_some(epoch)
            }),
            prefetch: self.prefetch,
            ..self.observation
        }
    }
    fn observed(&self) -> bool {
        self.workload.observable() && observe::enabled()
    }
    fn accounting(&self, kind: impl Into<CostBucket>) -> BatchAccounting {
        BatchAccounting {
            scope: self.observed().then(|| self.scope()),
            cluster: self.cluster.clone(),
            kind: kind.into(),
            task: self
                .workload
                .task_id()
                .zip(self.epoch)
                .map(TaskMetrics::new),
            samples: Vec::new(),
            core_secs: 0.,
        }
    }
    fn worker_wait(&self, id: u64) -> WorkerWait {
        WorkerWait {
            scan: None,
            id,
            cluster: self.cluster.clone(),
            // Only foreground waits belong in task progress and retry budgets.
            task: self
                .workload
                .task_id()
                .zip(self.epoch)
                .filter(|_| !self.prefetch),
            on_waiting: self.on_waiting.clone(),
            reason: None,
            startup_failed: false,
        }
    }
    fn context(&self) -> Result<(i64, TaskPriority), ProtoError> {
        let Some(id) = self.workload.task_id() else {
            return Ok((0, TaskPriority::Normal));
        };
        let (epoch, priority, status): (i64, TaskPriority, TaskStatus) = self
            .cluster
            .pool
            .read()
            .query_row(
                "SELECT run_epoch,priority,status FROM tasks WHERE task_id=?",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .map_err(|e| ProtoError::Storage(e.to_string()))?;
        if self.epoch.is_some_and(|old| old != epoch)
            || matches!(
                status,
                TaskStatus::Cancelling
                    | TaskStatus::Cancelled
                    | TaskStatus::Completed
                    | TaskStatus::Failed
            )
        {
            return Err(ProtoError::Cancelled);
        }
        Ok((epoch, priority))
    }
    fn check_drain(&self) -> Result<(), ProtoError> {
        if *self.cluster.closing.borrow()
            || (self.drain.load(Ordering::Acquire)
                && !matches!(self.workload, WorkloadId::MiningJob(_)))
        {
            Err(ProtoError::Cancelled)
        } else {
            Ok(())
        }
    }
    fn check_pinned(&self, target: Option<u64>) -> Result<(), RunError> {
        if let Some(id) = target
            && !self
                .cluster
                .nodes
                .lock()
                .unwrap()
                .get(&id)
                .is_some_and(|n| n.usable(self.cluster.local_enabled()))
        {
            return Err(RunError(
                ProtoError::Storage(format!("pinned worker {id} unavailable")),
                Some(RetryFailureKind::Disconnected),
            ));
        }
        Ok(())
    }
    async fn admit(
        &mut self,
        input: Arc<Input>,
        pinned_worker: Option<u64>,
        streaming: bool,
        screen_group: Option<u64>,
    ) -> Result<Ticket, RunError> {
        if input.bytes > 4 * MAX_MESSAGE_BYTES {
            if self.observed() {
                observe::event("admit_rejected", || {
                    json!({
                        "scope": self.scope(), "kind": input.kind(), "bytes": input.bytes, "reason": "too_large"
                    })
                });
            }
            return Err(ProtoError::TooLarge.into());
        }
        let check_start = self.observed().then(Instant::now);
        let (run_epoch, priority) = self.context()?;
        // Validate and sum all fingerprint lengths once, before locking the scheduler.
        let explicit_demand = if let ComputeRequest::CurateScreen(frame) = &input.payload {
            Some(scheduler::ResourceDemand {
                memory_mb: frame.private_memory_bytes()?.div_ceil(1024 * 1024),
                ..Default::default()
            })
        } else {
            None
        };
        let market = self
            .manifest_pin
            .as_deref()
            .map(ManifestPin::shape)
            .unwrap_or_default();
        self.epoch = Some(run_epoch);
        let cluster = &self.cluster;
        let batch_id = cluster.next_id();
        let scan = self.observed().then(|| {
            Arc::new(Scan {
                scope: self.scope(),
                batch_id,
                ..Default::default()
            })
        });
        let mut admission = Admission(scan);
        let scan = &admission.0;
        if let Some(s) = scan {
            observe::event("admit", || {
                json!({"scope":s.scope,"batch_id":batch_id,"kind":input.kind(),"items":input.len(),
                    "bytes":input.bytes,"check_start_us":check_start.and_then(observe::offset)})
            });
        }
        let mut updates = cluster.updates();
        loop {
            self.check_drain()?;
            self.check_pinned(pinned_worker)?;
            {
                let mut scheduler = cluster.scheduler.lock().unwrap();
                let mut fits_bytes = input.bytes;
                let mut count_new = true;
                if let Some(group) = screen_group
                    && scheduler
                        .batches
                        .values()
                        .any(|b| b.task_id == self.workload && b.screen_group == Some(group))
                {
                    count_new = false;
                    fits_bytes = input.bytes;
                }
                // Leave room for the next foreground stream and its replies
                // even if this speculative request has a large expression list.
                if self.prefetch {
                    fits_bytes = fits_bytes.saturating_add(scheduler::STREAM_BUFFER_WATERMARK);
                }
                if let Some(reason) = scheduler.rejection(self.workload, fits_bytes, count_new) {
                    if let Some(s) = scan {
                        s.rejected.get_or_init(|| (Instant::now(), reason));
                    }
                } else {
                    scheduler.submit(
                        ComputeBatch {
                            scan: scan.clone(),
                            task_id: self.workload,
                            prefetch: self.prefetch,
                            run_epoch,
                            batch_id,
                            submitted_at: Instant::now(),
                            cursor: 0,
                            retries: vec![],
                            active: HashMap::new(),
                            scope: self.scope.clone(),
                            affinity: self.affinity,
                            pinned_worker,
                            bytes: input.bytes,
                            streaming,
                            backpressure_paused: false,
                            buffered_result_bytes: 0,
                            buffered_result_count: 0,
                            delivered: 0,
                            screen_group,
                            blocked_reason: None,
                            shortage: None,
                            wait_started_at: None,
                            hard_error: None,
                            explicit_demand,
                            market,
                            matrices: Default::default(),
                            timeout_failures: Default::default(),
                            transient_failures: Default::default(),
                            disconnect_failures: Default::default(),
                            input,
                        },
                        priority,
                    );
                    cluster.scale_wake.notify_one();
                    cluster.updates.send_replace(());
                    if let Some(s) = scan {
                        let _ = s.admitted.set(Instant::now());
                    }
                    return Ok(Ticket(cluster.clone(), batch_id, admission.0.take()));
                }
            }
            // Speculative cache fills must not queue behind the foreground
            // when the task or cluster input budget has been exhausted.
            if self.prefetch {
                return Err(ProtoError::Cancelled.into());
            }
            let wait = scan.as_ref().map(|_| Instant::now());
            let _ = updates.changed().await;
            if let (Some(s), Some(wait)) = (scan, wait) {
                s.admission_wait
                    .fetch_add(observe::us(wait.elapsed()), Ordering::Relaxed);
            }
        }
    }
    // Take the send-return timestamp before releasing the node lock (ordinary)
    // or publishing the local receipt (study). No tracing work under either lock.
    fn enqueue(
        sender: &mpsc::UnboundedSender<Outbound>,
        message: Outbound,
        enqueued: Option<&mut Option<Instant>>,
    ) -> bool {
        if sender.send(message).is_err() {
            return false;
        }
        if let Some(at) = enqueued {
            *at = Some(Instant::now());
        }
        true
    }

    fn send(
        &self,
        input: &Input,
        a: &mut Attempt,
        mut trace: Option<&mut Trace>,
        mut placement: Option<observation::PendingRankPlacement>,
    ) -> Result<(), ProtoError> {
        a.started_at = Instant::now();
        let payload = if let Some(tile) = &a.tile {
            match tile.request(input, a.chunk.range.start) {
                Ok(p) => p,
                Err(e) => {
                    if let Some(p) = placement.take() {
                        p.emit_failed(observation::RankFrameOutcome::SendFailed);
                    }
                    return Err(e);
                }
            }
        } else {
            input.slice_observed(a.chunk.range.clone(), trace.as_mut().map(|t| &mut t.model))
        };
        a.kind = payload.kind();
        let mut fallback_action = None;
        if let Some(t) = trace.as_deref_mut() {
            t.rtt = Some(a.started_at);
            t.action = Some(observe::Action::new(&payload));
            t.sampled = observe::sample(&t.key, a.kind, false);
        } else if placement.is_some() {
            fallback_action = Some(observe::Action::new(&payload));
        }
        let frame = match (MasterToWorker::Request {
            req_id: a.req_id,
            manifest_id: input.manifest_id.clone(),
            estimated_core_secs: Some(a.chunk.estimate),
            payload,
        })
        .encode()
        {
            Ok(frame) => frame,
            Err(e) => {
                if let Some(p) = placement.take() {
                    p.emit_failed(observation::RankFrameOutcome::SendFailed);
                }
                return Err(e);
            }
        };
        if let Some(t) = trace.as_deref_mut() {
            t.encoded = Some(Instant::now());
        }
        let bytes = frame.len() as u64;
        let mut nodes = match self.dispatch_nodes() {
            Ok(n) => n,
            Err(e) => {
                if let Some(p) = placement.take() {
                    p.emit_failed(observation::RankFrameOutcome::SendFailed);
                }
                return Err(e.into());
            }
        };
        let Some(n) = nodes.get_mut(&a.worker) else {
            drop(nodes);
            if let Some(p) = placement.take() {
                p.emit_failed(observation::RankFrameOutcome::NotDispatched);
            }
            return Ok(());
        };
        if !n.active() || n.hello.session_id != a.session_id {
            n.complete(a.req_id, self.cluster.grace);
            self.cluster.updates.send_replace(());
            drop(nodes);
            if let Some(p) = placement.take() {
                p.emit_failed(observation::RankFrameOutcome::NotDispatched);
            }
            return Ok(());
        }
        let sampled = trace.as_ref().is_some_and(|t| t.sampled);
        if let Some(t) = trace.as_deref_mut().filter(|t| t.sampled) {
            t.handoff.submit = Some(Instant::now());
        }
        let message = (
            FrameTag {
                id: a.req_id,
                sampled,
                receipt: None,
            },
            WsMessage::Binary(frame),
        );
        let enqueued = trace.as_deref_mut().map(|t| &mut t.enqueued);
        if let Some(guard) = &self.study {
            let sender = n.tx.clone();
            drop(nodes);
            let sent = match self.enqueue_study(
                guard,
                sender,
                message,
                a.kind == ComputeKind::PrepareSeedEval,
                enqueued,
            ) {
                Ok(v) => v,
                Err(e) => {
                    if let Some(p) = placement.take() {
                        p.emit_failed(observation::RankFrameOutcome::SendFailed);
                    }
                    return Err(e);
                }
            };
            if !sent {
                let mut nodes = match self.dispatch_nodes() {
                    Ok(n) => n,
                    Err(e) => {
                        if let Some(p) = placement.take() {
                            p.emit_failed(observation::RankFrameOutcome::SendFailed);
                        }
                        return Err(e.into());
                    }
                };
                if nodes
                    .get(&a.worker)
                    .is_some_and(|node| node.hello.session_id == a.session_id)
                {
                    nodes.remove(&a.worker);
                    self.cluster.changed();
                }
                drop(nodes);
                if let Some(p) = placement.take() {
                    p.emit_failed(observation::RankFrameOutcome::NotDispatched);
                }
                return Ok(());
            }
        } else if !Self::enqueue(&n.tx, message, enqueued) {
            nodes.remove(&a.worker);
            self.cluster.changed();
            drop(nodes);
            if let Some(p) = placement.take() {
                p.emit_failed(observation::RankFrameOutcome::NotDispatched);
            }
            return Ok(());
        } else {
            drop(nodes);
        }
        a.request_bytes = bytes;
        if let Some(t) = trace {
            t.status = "abandoned";
            if let (Some(p), Some(action)) = (placement.take(), t.action.as_ref()) {
                p.emit_dispatched(&a.session_id, action, t.sampled);
            }
            if t.sampled {
                observe::event(
                    "dispatch",
                    || json!({"scope":t.scope(),"identifiable":t.identifiable,"key":t.key,"request":t.action,"worker_id":t.worker,"attempt_id":t.attempt,"batch_id":a.batch_id,"chunk_id":t.chunk,"range":t.range}),
                );
            }
        } else if let (Some(p), Some(action)) = (placement.take(), fallback_action.as_ref()) {
            let key = observe::Key::new(&a.session_id, a.req_id);
            let selected = observe::is_selected(&key, a.kind);
            p.emit_dispatched(&a.session_id, action, selected);
        }
        if let WorkloadId::MiningJob(job) = self.workload
            && let Some(last) = self.cluster.last_job_workers.lock().unwrap().get_mut(&job)
        {
            if last.batch != a.batch_id {
                last.batch = a.batch_id;
                last.ids.clear();
            }
            if !last.ids.contains(&a.worker) {
                last.ids.push(a.worker);
            }
        }
        Ok(())
    }
    fn retry(
        &self,
        a: Attempt,
        error: ProtoError,
        stats: ChunkExecStats,
        release_lease: bool,
        failure_kind: RetryFailureKind,
        mut trace: Option<Box<Trace>>,
    ) -> Result<(), RunError> {
        let mut s = self.cluster.scheduler.lock().unwrap();
        let settled = s.settle(&a, stats, false, release_lease);
        if let Some(t) = &mut trace {
            t.settle_return = Some(Instant::now());
            t.settled = Some(settled);
            t.disposition = if settled { "rejected" } else { "expired" };
        }
        if !settled {
            return Ok(());
        }
        let batch = s.batches.get_mut(&a.batch_id).unwrap();
        if batch.pinned_worker.is_some() {
            return Err(RunError(error, Some(failure_kind)));
        }
        let mut c = a.chunk;
        if matches!(error, ProtoError::DrainingRejected) {
            c.avoid = Some(a.worker);
            c.retry_at = Instant::now();
            if let Some(t) = &mut trace {
                t.disposition = "retry";
            }
            batch.retries.push(c);
            self.cluster.updates.send_replace(());
            return Ok(());
        }
        let timed_out = failure_kind == RetryFailureKind::Timeout;
        let item_key = if batch.input.is_ordered() {
            c.range.start
        } else {
            0
        };
        let timeout_count = if timed_out {
            let count = batch.record_timeout(item_key);
            if count >= scheduler::MAX_EXECUTION_TIMEOUTS {
                if let Some(id) = self.workload.task_id() {
                    self.cluster
                        .observations
                        .lock()
                        .unwrap()
                        .failures
                        .insert(id);
                }
                return Err(RunError(
                    timeout_exhausted_error(a.kind, count),
                    Some(RetryFailureKind::Timeout),
                ));
            }
            count
        } else {
            0
        };
        // A worker's ResourceLimitExceeded is a fixed output/cell cap (e.g.
        // score export). Adding RAM cannot make that request valid.
        let memory = matches!(error, ProtoError::InsufficientMemory(_));
        let disk = matches!(error, ProtoError::InsufficientTemporaryDisk(_));
        let busy = matches!(error, ProtoError::ResourceBusy(_));
        let capacity = memory || disk || busy;
        c.avoid = Some(a.worker);
        c.memory_retry = memory;
        let base = self.cluster.retry_backoff_base();
        if memory || timed_out || matches!(error, ProtoError::TooLarge) {
            if batch.shrink_matrix(c.range.start, memory) {
                if memory
                    && a.requested_mb > 0
                    && let Some(plan) = batch.matrices.get_mut(&c.range.start)
                {
                    plan.record_refusal(a.worker, &a.session_id, a.requested_mb);
                }
                if batch.matrices[&c.range.start].tile().spill {
                    c.reject(
                        &self.cluster.nodes.lock().unwrap(),
                        (a.worker, false),
                        &a.session_id,
                        scheduler::BlockedReason::Memory,
                        Duration::from_secs(30),
                    );
                    c.retry_at = Instant::now();
                } else {
                    c.resized();
                }
                tracing::info!(task_id = ?self.workload.task_id(), worker = a.worker,
                    req_id = a.req_id, range = ?c.range, tile = ?batch.matrices[&c.range.start].tile(),
                    %error, "repartitioning correlation request");
                if let Some(t) = &mut trace {
                    t.disposition = "retry";
                }
                batch.retries.push(c);
                self.cluster.updates.send_replace(());
                return Ok(());
            }
            if let Some(mid) = batch.input.split_point(&c.range) {
                let try_larger = memory && c.busy_retries == 0 && {
                    let local = self.cluster.local_enabled();
                    self.cluster.nodes.lock().unwrap().values().any(|n| {
                        n.usable(local)
                            && n.hello.memory_limit_mb > a.worker_limit_mb
                            && !n.telemetry.memory_pressure
                            && n.hello.capabilities.supports(&batch.input.payload)
                    })
                };
                if !try_larger {
                    tracing::info!(task_id = ?self.workload.task_id(), worker = a.worker,
                        req_id = a.req_id, kind = ?batch.input.kind(), range = ?c.range,
                        mid, %error, "splitting rejected compute request");
                    if let Some(t) = &mut trace {
                        t.disposition = "split_retry";
                    }
                    batch.retry_smaller(c, mid);
                    self.cluster.updates.send_replace(());
                    return Ok(());
                }
            }
        }
        if capacity {
            if !busy && self.workload.task_id().is_none() {
                return Err(RunError(error, Some(failure_kind)));
            }
            c.busy_retries = c.busy_retries.saturating_add(1);
            let delay = resource_backoff(base, c.busy_retries, a.attempt_id ^ c.chunk_id);
            if busy {
                c.retry_at = Instant::now() + delay;
            } else {
                let reason = if disk {
                    scheduler::BlockedReason::TemporaryDisk
                } else {
                    scheduler::BlockedReason::Memory
                };
                if memory {
                    c.min_memory_mb = c
                        .min_memory_mb
                        .max(a.worker_limit_mb.saturating_mul(5).div_ceil(4));
                }
                // The restriction is local to the declining session. New
                // capacity can run the request immediately.
                c.reject(
                    &self.cluster.nodes.lock().unwrap(),
                    (a.worker, a.tile.as_ref().is_some_and(|t| t.spill)),
                    &a.session_id,
                    reason,
                    delay.max(Duration::from_secs(30)),
                );
                c.retry_at = Instant::now();
                self.cluster.scale_wake.notify_one();
            }
            tracing::warn!(task_id = ?self.workload.task_id(), worker = a.worker,
                req_id = a.req_id, kind = ?batch.input.kind(), range = ?c.range,
                tile = ?a.tile, declines = c.busy_retries, %error, "waiting for compute capacity");
            if let Some(t) = &mut trace {
                t.disposition = "retry";
            }
            batch.retries.push(c);
            self.cluster.updates.send_replace(());
            return Ok(());
        }
        if timed_out {
            c.retry_at =
                Instant::now() + resource_backoff(base, timeout_count, a.attempt_id ^ c.chunk_id);
            if let Some(t) = &mut trace {
                t.disposition = "retry";
            }
            batch.retries.push(c);
            self.cluster.updates.send_replace(());
            return Ok(());
        }
        if failure_kind == RetryFailureKind::Disconnected {
            let disconnects = batch.record_disconnect_failure(item_key);
            if disconnects >= 3
                && let Some(id) = self.workload.task_id()
            {
                self.cluster
                    .observations
                    .lock()
                    .unwrap()
                    .failures
                    .insert(id);
            }
            if disconnects >= scheduler::MAX_DISCONNECT_FAILURES {
                return Err(RunError(error, Some(RetryFailureKind::Disconnected)));
            }
            c.retry_at = Instant::now()
                + resource_backoff(
                    base,
                    disconnects.saturating_sub(1).max(1),
                    a.attempt_id ^ c.chunk_id,
                );
            if let Some(t) = &mut trace {
                t.disposition = "retry";
            }
            batch.retries.push(c);
            self.cluster.updates.send_replace(());
            return Ok(());
        }
        match error {
            ProtoError::ManifestMismatch(_) | ProtoError::Storage(_) => {}
            _ => return Err(RunError(error, Some(RetryFailureKind::WorkerError))),
        }
        let fails = batch.record_transient_failure(item_key);
        if fails >= scheduler::MAX_TRANSIENT_FAILURES {
            if let Some(id) = self.workload.task_id() {
                self.cluster
                    .observations
                    .lock()
                    .unwrap()
                    .failures
                    .insert(id);
            }
            return Err(RunError(error, Some(RetryFailureKind::WorkerError)));
        }
        if let Some(t) = &mut trace {
            t.disposition = "retry";
        }
        c.retry_at = Instant::now() + resource_backoff(base, fails, a.attempt_id ^ c.chunk_id);
        batch.retries.push(c);
        self.cluster.updates.send_replace(());
        Ok(())
    }
    fn complete(
        &self,
        done: AttemptResult,
        input: &Input,
        output: &mut ReadyChunks,
        accounting: &mut BatchAccounting,
        wait_tracker: &mut ResourceWaitTracker,
    ) -> Result<(), RunError> {
        let (a, result, finished_at, mut trace) = done;
        if let Some(t) = &mut trace {
            t.joined = Some(Instant::now());
            t.resumed = Some(finished_at);
            t.status = match &result {
                Err(_) => "timeout",
                Ok(Err(_)) => "disconnected",
                Ok(Ok((r, stats))) => {
                    t.stats = Some(*stats);
                    match r {
                        Err(e) => {
                            t.error = Some(e.kind);
                            "worker_error"
                        }
                        Ok(_) => "reply",
                    }
                }
            };
        }
        let request = RequestMetrics::attempt(&a, finished_at);
        let (response, stats) = match result {
            Err(_) => {
                accounting.add(request, Outcome::Timeout, None);
                let still_pending = self
                    .cluster
                    .nodes
                    .lock()
                    .unwrap()
                    .get_mut(&a.worker)
                    .is_some_and(|n| n.cancel_pending(&a.session_id, a.req_id));
                return self.retry(
                    a,
                    ProtoError::Storage("worker chunk timeout".into()),
                    Default::default(),
                    !still_pending,
                    RetryFailureKind::Timeout,
                    trace,
                );
            }
            Ok(Err(_)) => {
                accounting.add(request, Outcome::Disconnected, None);
                return self.retry(
                    a,
                    ProtoError::Storage("worker disconnected".into()),
                    Default::default(),
                    true,
                    RetryFailureKind::Disconnected,
                    trace,
                );
            }
            Ok(Ok(reply)) => reply,
        };
        let response = match response {
            Ok(o) => o,
            Err(e) => {
                accounting.add(request, Outcome::Worker(e.kind), Some(stats));
                return self.retry(
                    a,
                    wire_error(e),
                    stats,
                    true,
                    RetryFailureKind::WorkerError,
                    trace,
                );
            }
        };
        if let Some(t) = &mut trace {
            t.accept = Some(Instant::now());
            t.disposition = "invalid";
        }
        let result = self.accept(
            &a,
            input,
            output,
            accounting,
            response,
            stats,
            trace.as_deref_mut(),
        );
        if matches!(result, Err(ProtoError::Cancelled))
            && let Some(t) = &mut trace
        {
            t.disposition = "cancelled";
        }
        let post = trace.as_ref().map(|_| Instant::now());
        if result.is_ok() {
            wait_tracker.progressed(input.kind(), a.chunk.range.start);
        }
        let outcome = match result {
            Ok(()) => Outcome::Success,
            Err(ProtoError::Cancelled) => Outcome::Cancelled,
            Err(_) => Outcome::AcceptanceFailed,
        };
        accounting.add(request, outcome, Some(stats));
        if let (Some(t), Some(start)) = (&mut trace, post) {
            t.post_accept = Some((start, Instant::now()));
        }
        result.map_err(RunError::from)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "optional attempt metadata follows validation and settlement"
    )]
    fn accept(
        &self,
        a: &Attempt,
        input: &Input,
        output: &mut ReadyChunks,
        accounting: &mut BatchAccounting,
        response: ComputeResponse,
        stats: ChunkExecStats,
        mut trace: Option<&mut Trace>,
    ) -> Result<(), ProtoError> {
        self.context()?;
        input.validate(a.chunk.range.clone(), &response)?;
        let mut bytes = result_size(&response)?;
        if let Some(t) = trace.as_deref_mut() {
            t.validated = Some(Instant::now());
        }
        let mut scheduler = self.cluster.scheduler.lock().unwrap();
        let settled = scheduler.settle(a, stats, true, true);
        if let Some(t) = trace.as_deref_mut() {
            t.settle_return = Some(Instant::now());
            t.settled = Some(settled);
            if !settled {
                t.disposition = "expired";
            }
        }
        if !settled {
            return Ok(());
        }
        if !scheduler.batches[&a.batch_id].streaming && !scheduler.fits(self.workload, bytes, false)
        {
            return Err(ProtoError::TooLarge);
        }
        let mut response = response;
        if let Some(tile) = &a.tile {
            let batch = scheduler.batches.get_mut(&a.batch_id).unwrap();
            let idx = a.chunk.range.start;
            let plan = batch.matrices.get_mut(&idx).expect("active submatrix");
            let completed = stats.completed_units == response.completed_units(tile.units());
            let result = plan.accept(input, idx, response)?;
            if completed && stats.completed_units > 0 {
                accounting.samples.push(stats);
            }
            if let Some(assembled) = result {
                response = assembled;
                batch.bytes = batch.bytes.saturating_sub(plan.bytes);
                batch.matrices.remove(&idx);
                bytes = result_size(&response)?;
            } else {
                plan.bytes = plan.bytes.saturating_add(bytes);
                batch.bytes = batch.bytes.saturating_add(bytes);
                let mut next = a.chunk.clone();
                next.resized();
                batch.retries.push(next);
                if let Some(t) = trace {
                    t.disposition = "tile";
                }
                self.cluster.updates.send_replace(());
                return Ok(());
            }
        }
        let freed_input = if input.is_ordered() {
            input.release_ordered_item(a.chunk.range.start)
        } else {
            0
        };
        let b = scheduler.batches.get_mut(&a.batch_id).unwrap();
        b.bytes = b.bytes.saturating_sub(freed_input).saturating_add(bytes);
        if b.streaming {
            b.buffered_result_bytes += bytes;
            if input.is_ordered() {
                b.buffered_result_count += 1;
            }
        }
        // Ordered inputs have a placeholder payload. Validate the actual
        // item's work (e.g. correlation pairs), not the placeholder's one unit.
        if a.tile.is_none()
            && stats.completed_units > 0
            && stats.completed_units == response.completed_units(input.units(a.chunk.range.clone()))
        {
            accounting.samples.push(stats);
        }
        if output
            .insert(
                a.chunk.range.start,
                (a.chunk.range.end, a.worker, bytes, response),
            )
            .is_some()
        {
            return Err(ProtoError::Invalid("duplicate chunk"));
        }
        self.cluster.updates.send_replace(());
        drop(scheduler);
        if let Some(t) = trace {
            t.accepted(stats);
        }
        Ok(())
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "checks readiness across pinned worker, capability, memory, slot, disk and backoff state"
    )]
    async fn workers_ready(
        &self,
        state: &mut WorkerWait,
        pinned_worker: Option<u64>,
        payload: Option<&ComputeRequest>,
        ordered_spec: Option<&OrderedItemSpec>,
        blocked: Option<scheduler::BlockedReason>,
        waiting_for_memory: bool,
        waiting_for_backoff: bool,
    ) -> Result<bool, RunError> {
        let cluster = &self.cluster;
        loop {
            self.check_drain()?;
            let (local, online, capable) = {
                let nodes = cluster.nodes.lock().unwrap();
                let local_enabled = cluster.local_enabled();
                let screen = (pinned_worker.is_some()
                    && matches!(payload, Some(ComputeRequest::CurateScreen(_))))
                .then(|| dedup_workers(&nodes, local_enabled, ComputeKind::CurateScreen));
                let mut local = false;
                let mut online = false;
                let mut capable = false;
                for (&id, n) in nodes.iter() {
                    local |= !n.remote() && (n.active() || n.manual);
                    if n.usable(local_enabled)
                        && pinned_worker.is_none_or(|target| target == id)
                        && screen.as_ref().is_none_or(|eligible| eligible(n))
                    {
                        online = true;
                        let ok = if let Some(spec) = ordered_spec {
                            n.hello.capabilities.supports_ordered_item(spec)
                        } else {
                            payload.is_none_or(|req| n.hello.capabilities.supports(req))
                        };
                        if ok {
                            capable = true;
                        }
                    }
                }
                (local, online, capable)
            };
            if let Some(id) = pinned_worker
                && !online
            {
                return Err(RunError(
                    ProtoError::Storage(format!("pinned worker {id} unavailable")),
                    Some(RetryFailureKind::Disconnected),
                ));
            }
            if pinned_worker.is_none() && !local && cluster.local_enabled() && !state.startup_failed
            {
                if let Err(e) = cluster
                    .prepare_local(&self.drain, state.scan.as_deref())
                    .await
                {
                    if !capable && !cluster.cloud_enabled.load(Ordering::Acquire) {
                        return Err(e.into());
                    }
                    tracing::warn!(error=%e,"local worker startup failed");
                    state.startup_failed = true;
                }
                continue;
            }
            let can_scale = pinned_worker.is_none()
                && payload.map_or_else(
                    || cluster.cloud_enabled.load(Ordering::Acquire),
                    |req| cluster.cloud_can_satisfy(req),
                );
            if !capable
                && !can_scale
                && (online
                    || (cluster.cloud_enabled.load(Ordering::Acquire)
                        && (!cluster.local_enabled() || state.startup_failed)))
            {
                if let Some(payload) = payload {
                    if let ComputeRequest::RunBacktest(r) = payload {
                        return Err(ProtoError::AbiMismatch(format!(
                            "no qworker matches backtest plugin ABI {}",
                            r.plugin_target_abi
                        ))
                        .into());
                    }
                    return Err(ProtoError::CapabilityUnavailable(format!(
                        "no qworker supports {:?}{}",
                        payload.kind(),
                        if payload.requires_lightgbm() {
                            " with LightGBM"
                        } else {
                            ""
                        }
                    ))
                    .into());
                }
                if let Some(spec) = ordered_spec {
                    return Err(ProtoError::CapabilityUnavailable(format!(
                        "no qworker supports {:?}",
                        spec.kind
                    ))
                    .into());
                }
            }
            if !online && self.drain.load(Ordering::Acquire) {
                return Err(ProtoError::Cancelled.into());
            }
            let reason = if !online || !capable {
                Some(qsuite_storage::tasks::WaitReason::Worker)
            } else if blocked == Some(scheduler::BlockedReason::Slot) {
                Some(qsuite_storage::tasks::WaitReason::Slot)
            } else if blocked == Some(scheduler::BlockedReason::TemporaryDisk) {
                Some(qsuite_storage::tasks::WaitReason::TemporaryDisk)
            } else if blocked == Some(scheduler::BlockedReason::Memory) || waiting_for_memory {
                Some(qsuite_storage::tasks::WaitReason::Memory)
            } else if waiting_for_backoff {
                Some(qsuite_storage::tasks::WaitReason::Backoff)
            } else if blocked == Some(scheduler::BlockedReason::Worker) {
                Some(qsuite_storage::tasks::WaitReason::Worker)
            } else {
                None
            };
            state.set(reason);
            return Ok(online);
        }
    }

    async fn run(
        &mut self,
        input: Arc<Input>,
        pinned_worker: Option<u64>,
        screen_group: Option<u64>,
        stream: Option<&mpsc::Sender<StreamChunk>>,
        progress: Option<mpsc::UnboundedSender<KernelProgress>>,
    ) -> Result<(Ticket, Vec<(u64, ComputeResponse)>), ProtoError> {
        self.run_typed(input, pinned_worker, screen_group, stream, progress)
            .await
            .map_err(|e| e.0)
    }

    async fn run_typed(
        &mut self,
        input: Arc<Input>,
        pinned_worker: Option<u64>,
        screen_group: Option<u64>,
        stream: Option<&mpsc::Sender<StreamChunk>>,
        progress: Option<mpsc::UnboundedSender<KernelProgress>>,
    ) -> Result<(Ticket, Vec<(u64, ComputeResponse)>), RunError> {
        let ticket = self
            .admit(input.clone(), pinned_worker, stream.is_some(), screen_group)
            .await?;
        let mut delivered = 0;
        let mut ordered = Vec::new();
        let cluster = &self.cluster;
        let mut updates = cluster.updates();
        let mut tasks = JoinSet::<AttemptResult>::new();
        let mut output = BTreeMap::new();
        let mut accounting = self.accounting(&input.payload);
        let mut state = self.worker_wait(ticket.1);
        state.scan = ticket.2.clone();
        let mut wait_tracker =
            ResourceWaitTracker::new(cluster.clone(), state.task, format!("{:?}:0", input.kind()));
        let mut denied = None;
        'feed: loop {
            // Either the outbound guard or the archive callback can see a
            // policy update first. In both cases stop allocating, account for
            // replies already in flight and discard their payloads.
            if denied.is_some()
                || (self.study.is_some() && stream.is_some_and(mpsc::Sender::is_closed))
            {
                cluster.set_backpressure(ticket.1, true);
                while !tasks.is_empty() {
                    self.check_drain()?;
                    tokio::select! {
                        Some(done) = tasks.join_next() => {
                            let done = collected(done, "boundary");
                            self.complete(done.map_err(std::io::Error::other)?, &input,
                                &mut output, &mut accounting, &mut wait_tracker)?;
                            output.clear();
                            accounting.flush();
                        }
                        _ = updates.changed() => {}
                    }
                }
                return Err(denied.unwrap_or(ProtoError::Cancelled).into());
            }
            while let Some(done) = tasks.try_join_next() {
                let done = collected(done, "try");
                self.complete(
                    done.map_err(std::io::Error::other)?,
                    &input,
                    &mut output,
                    &mut accounting,
                    &mut wait_tracker,
                )?;
            }
            accounting.flush();
            let collect =
                (ticket.2.is_some() && stream.is_none() && !output.is_empty()).then(Instant::now);
            while let Some((end, worker, bytes, response)) = output.remove(&delivered) {
                if end <= delivered || end > input.len() {
                    return Err(ProtoError::Invalid("invalid chunk range").into());
                }
                let start = std::mem::replace(&mut delivered, end);
                if let Some(tx) = stream {
                    let lease = ChunkLease {
                        cluster: cluster.clone(),
                        batch_id: ticket.1,
                        bytes,
                        ordered_end: None,
                    };
                    accounting.flush();
                    let _bp = BackpressureGuard::enter(cluster, ticket.1);
                    if tx
                        .send(Ok((start..end, worker, response, lease)))
                        .await
                        .is_err()
                    {
                        if self.study.is_some() {
                            continue 'feed;
                        }
                        return Err(ProtoError::Cancelled.into());
                    }
                } else {
                    ordered.push((worker, response));
                }
            }
            let now = Instant::now();
            let (pending, blocked, waiting_for_memory, waiting_for_backoff, chunk_idx) = {
                let s = cluster.scheduler.lock().unwrap();
                let b = &s.batches[&ticket.1];
                let idx = b
                    .retries
                    .iter()
                    .min_by_key(|c| c.range.start)
                    .map_or(b.cursor, |c| c.range.start);
                (
                    b.pending(),
                    b.blocked_reason(),
                    b.waiting_for_memory(),
                    b.waiting_for_backoff(now),
                    idx,
                )
            };
            if !pending && tasks.is_empty() {
                if let (Some(s), Some(start)) = (&ticket.2, collect) {
                    let _ = s.collect.set((start, Instant::now()));
                }
                let mut draining = ticket
                    .2
                    .as_ref()
                    .filter(|_| stream.is_none())
                    .map(|s| s.scope.span("batch_drain"));
                self.context()?;
                if delivered != input.len() || !output.is_empty() {
                    return Err(ProtoError::Invalid("incomplete batch").into());
                }
                wait_tracker.resolved();
                if let Some(span) = &mut draining {
                    span.status = "resolved";
                }
                return Ok((ticket, ordered));
            }
            if *cluster.closing.borrow() {
                return Err(ProtoError::Cancelled.into());
            }
            if pending {
                let ready = ticket
                    .2
                    .as_ref()
                    .filter(|s| s.ready.get().is_none())
                    .map(|_| Instant::now());
                wait_tracker.reset_chunk(format!("{:?}:{chunk_idx}", input.kind()));
                self.workers_ready(
                    &mut state,
                    pinned_worker,
                    Some(&input.payload),
                    None,
                    blocked,
                    waiting_for_memory,
                    waiting_for_backoff,
                )
                .await?;
                wait_tracker.update(
                    state.reason.map(qsuite_storage::tasks::WaitReason::as_str),
                    now,
                )?;
                if let (Some(s), Some(start)) = (&ticket.2, ready) {
                    let _ = s.ready.set((start, Instant::now()));
                }
                if let Some((mut a, rx, placement)) =
                    cluster.allocate_observed(ticket.1, progress.clone())?
                {
                    let mut trace = Trace::start(&ticket.2, &a);
                    state.set(None);
                    if let Some(t) = &mut trace {
                        t.cleared = Some(Instant::now());
                    }
                    wait_tracker.flush();
                    if let Err(e) = self.send(&input, &mut a, trace.as_deref_mut(), placement) {
                        if let Some(t) = &mut trace {
                            t.status = "send_error";
                        }
                        let rejected = self.study.is_some()
                            && matches!(e, ProtoError::Config(_) | ProtoError::Cancelled);
                        if !rejected {
                            accounting.add(
                                RequestMetrics::attempt(&a, Instant::now()),
                                Outcome::SendFailed,
                                None,
                            );
                        }
                        if let Some(n) = self.dispatch_nodes()?.get_mut(&a.worker) {
                            n.complete(a.req_id, cluster.grace);
                            cluster.updates.send_replace(());
                        }
                        if rejected {
                            cluster.release_lease_by_req(a.worker, &a.session_id, a.req_id);
                            if matches!(e, ProtoError::Config(_)) {
                                denied = Some(e);
                                continue;
                            }
                        }
                        return Err(e.into());
                    }
                    let deadline = a.deadline;
                    #[cfg(test)]
                    let deadline = next_test_deadline(&self.timeout, deadline);
                    tasks.spawn(receive_attempt(a, rx, deadline, trace));
                    tokio::task::yield_now().await;
                    continue;
                }
            } else {
                self.check_pinned(pinned_worker)?;
            }
            let wait_started = ticket
                .2
                .as_ref()
                .filter(|_| pending)
                .map(|_| Instant::now());
            let woke = || {
                if let (Some(s), Some(t)) = (&ticket.2, wait_started) {
                    s.wait
                        .fetch_add(observe::us(t.elapsed()), Ordering::Relaxed);
                }
            };
            tokio::select! {
                Some(done) = tasks.join_next() => {
                    let done = collected(done, "select");
                    woke();
                    self.complete(done.map_err(std::io::Error::other)?, &input, &mut output, &mut accounting, &mut wait_tracker)?;
                },
                _=updates.changed()=>woke(),
                _=tokio::time::sleep(Duration::from_millis(100)),if pending=>woke(),
            }
        }
    }

    async fn run_ordered(
        &mut self,
        input: Arc<Input>,
        mut producer_rx: mpsc::Receiver<ProducerMsg>,
        events_tx: mpsc::Sender<OrderedEvent>,
        out_of_order: bool,
    ) -> Result<(), ProtoError> {
        let total = input.len();
        let kind = input.kind();
        let ticket = self
            .admit(input.clone(), None, true, None)
            .await
            .map_err(|e| e.0)?;
        let mut next_ordered = 0usize;
        let mut delivered_count = 0usize;
        let cluster = &self.cluster;
        let mut updates = cluster.updates();
        let mut tasks = JoinSet::<AttemptResult>::new();
        let mut progress_tasks = JoinSet::<()>::new();
        let mut output = BTreeMap::new();
        let mut accounting = self.accounting(kind);
        let mut state = self.worker_wait(ticket.1);
        state.scan = ticket.2.clone();
        let mut wait_tracker =
            ResourceWaitTracker::new(cluster.clone(), state.task, format!("{kind:?}:0"));
        let mut producer_closed = false;
        let mut requested_up_to = 0usize;
        let mut item_errors = BTreeMap::<usize, ProtoError>::new();
        let mut active_attempts = HashMap::<usize, u64>::new();
        let lookahead_want = {
            let nodes = cluster.nodes.lock().unwrap();
            let local = cluster.local_enabled();
            nodes
                .values()
                .filter(|n| n.usable(local))
                .map(Node::effective_threads)
                .sum::<usize>()
                .saturating_mul(2)
                .clamp(2, 64)
        };
        if total > 0 {
            let first_want = lookahead_want.min(total);
            requested_up_to = first_want;
            let _ = events_tx.send(OrderedEvent::NeedMore(first_want)).await;
        }
        loop {
            while let Ok(msg) = producer_rx.try_recv() {
                match msg {
                    ProducerMsg::Item { idx, item } => {
                        let bytes = item.bytes;
                        let work_units = item.request.estimated_units().max(1);
                        let mut scheduler = cluster.scheduler.lock().unwrap();
                        if let Some(ordered) = &input.ordered {
                            let mut guard = ordered.lock().unwrap();
                            guard.ready.insert(idx, item);
                            if idx + 1 > guard.enqueued {
                                guard.enqueued = idx + 1;
                            }
                        }
                        if let Some(b) = scheduler.batches.get_mut(&ticket.1) {
                            b.bytes = b.bytes.saturating_add(bytes);
                        }
                        let par_delta = input
                            .ordered_spec(idx)
                            .map_or(1, |s| s.max_parallelism.max(1));
                        scheduler.debit_forecast_item(
                            self.workload,
                            self.epoch.unwrap_or(0),
                            kind,
                            work_units,
                            par_delta,
                        );
                        cluster.updates.send_replace(());
                    }
                    ProducerMsg::Error(e) => {
                        return Err(e);
                    }
                    ProducerMsg::Done => {
                        producer_closed = true;
                        if let Some(ordered) = &input.ordered {
                            ordered.lock().unwrap().closed = true;
                        }
                    }
                }
            }
            while let Some(done) = tasks.try_join_next() {
                let done = collected(done, "ordered_try").map_err(std::io::Error::other)?;
                let idx = done.0.chunk.range.start;
                let attempt_id = done.0.attempt_id;
                let is_fatal_cancel = matches!(
                    &done.1,
                    Ok(Ok((Err(e), _))) if e.kind == ErrorKind::Cancelled
                );
                if active_attempts.get(&idx) == Some(&attempt_id) {
                    active_attempts.remove(&idx);
                }
                if let Err(RunError(err, _)) = self.complete(
                    done,
                    &input,
                    &mut output,
                    &mut accounting,
                    &mut wait_tracker,
                ) {
                    if matches!(err, ProtoError::Cancelled) || is_fatal_cancel {
                        return Err(ProtoError::Cancelled);
                    }
                    let freed = input.release_ordered_item(idx);
                    if let Some(b) = cluster.scheduler.lock().unwrap().batches.get_mut(&ticket.1) {
                        let parts = b.matrices.remove(&idx).map_or(0, |p| p.bytes);
                        b.bytes = b.bytes.saturating_sub(freed).saturating_sub(parts);
                    }
                    item_errors.insert(idx, err);
                }
            }
            accounting.flush();
            while progress_tasks.try_join_next().is_some() {}

            loop {
                let ready_ok = if out_of_order {
                    output.pop_first()
                } else {
                    output.remove(&next_ordered).map(|v| (next_ordered, v))
                };
                if let Some((start, (end, worker, bytes, response))) = ready_ok {
                    delivered_count += 1;
                    let ordered_end = if out_of_order {
                        delivered_count
                    } else {
                        next_ordered = end;
                        end
                    };
                    let lease = ChunkLease {
                        cluster: cluster.clone(),
                        batch_id: ticket.1,
                        bytes,
                        ordered_end: Some(ordered_end),
                    };
                    accounting.flush();
                    let _bp = BackpressureGuard::enter(cluster, ticket.1);
                    events_tx
                        .send(OrderedEvent::Chunk(Ok((
                            start..end,
                            worker,
                            response,
                            lease,
                        ))))
                        .await
                        .map_err(|_| ProtoError::Cancelled)?;
                } else if let Some((idx, err)) = if out_of_order {
                    item_errors.pop_first()
                } else {
                    item_errors.remove(&next_ordered).map(|e| (next_ordered, e))
                } {
                    delivered_count += 1;
                    let ordered_end = if out_of_order {
                        delivered_count
                    } else {
                        next_ordered = idx + 1;
                        next_ordered
                    };
                    if let Some(b) = cluster.scheduler.lock().unwrap().batches.get_mut(&ticket.1) {
                        b.delivered = b.delivered.max(ordered_end);
                    }
                    events_tx
                        .send(OrderedEvent::Chunk(Err((Some(idx..idx + 1), err))))
                        .await
                        .map_err(|_| ProtoError::Cancelled)?;
                } else {
                    break;
                }
            }

            if !producer_closed && requested_up_to < total {
                let dynamic_want = {
                    let nodes = cluster.nodes.lock().unwrap();
                    let local = cluster.local_enabled();
                    let slots = nodes
                        .values()
                        .filter(|n| n.usable(local))
                        .map(Node::effective_threads)
                        .sum::<usize>();
                    delivered_count
                        .saturating_add(slots.saturating_mul(2).clamp(2, 64))
                        .min(total)
                };
                if dynamic_want > requested_up_to {
                    requested_up_to = dynamic_want;
                    let _ = events_tx.send(OrderedEvent::NeedMore(dynamic_want)).await;
                }
            }

            let now = Instant::now();
            let (pending, blocked, waiting_for_memory, waiting_for_backoff, next_spec, chunk_idx) = {
                let s = cluster.scheduler.lock().unwrap();
                let b = &s.batches[&ticket.1];
                let idx = b
                    .retries
                    .iter()
                    .min_by_key(|c| c.range.start)
                    .map_or(b.cursor, |c| c.range.start);
                (
                    b.pending(),
                    b.blocked_reason(),
                    b.waiting_for_memory(),
                    b.waiting_for_backoff(now),
                    b.input.ordered_spec(idx),
                    idx,
                )
            };
            if delivered_count >= total || (!pending && tasks.is_empty() && producer_closed) {
                self.context()?;
                if delivered_count != total {
                    return Err(ProtoError::Invalid("incomplete ordered stream"));
                }
                wait_tracker.resolved();
                return Ok(());
            }
            if *cluster.closing.borrow() {
                return Err(ProtoError::Cancelled);
            }
            if pending {
                wait_tracker.reset_chunk(format!("{kind:?}:{chunk_idx}"));
                self.workers_ready(
                    &mut state,
                    None,
                    None,
                    next_spec.as_ref(),
                    blocked,
                    waiting_for_memory,
                    waiting_for_backoff,
                )
                .await
                .map_err(|e| e.0)?;
                wait_tracker.update(
                    state.reason.map(qsuite_storage::tasks::WaitReason::as_str),
                    now,
                )?;
                let (ptx, mut prx) = mpsc::unbounded_channel();
                if let Some((mut a, rx, placement)) =
                    cluster.allocate_observed(ticket.1, Some(ptx))?
                {
                    let mut trace = Trace::start(&ticket.2, &a);
                    state.set(None);
                    if let Some(t) = &mut trace {
                        t.cleared = Some(Instant::now());
                    }
                    wait_tracker.flush();
                    let idx = a.chunk.range.start;
                    let attempt_id = a.attempt_id;
                    active_attempts.insert(idx, attempt_id);
                    if let Err(e) = self.send(&input, &mut a, trace.as_deref_mut(), placement) {
                        if let Some(t) = &mut trace {
                            t.status = "send_error";
                        }
                        accounting.add(
                            RequestMetrics::attempt(&a, Instant::now()),
                            Outcome::SendFailed,
                            None,
                        );
                        active_attempts.remove(&idx);
                        if let Some(n) = self.dispatch_nodes()?.get_mut(&a.worker) {
                            n.complete(a.req_id, cluster.grace);
                            cluster.updates.send_replace(());
                        }
                        return Err(e);
                    }
                    let tx_prog = events_tx.clone();
                    let sched_cluster = cluster.clone();
                    let batch_id = ticket.1;
                    progress_tasks.spawn(async move {
                        while let Some(progress) = prx.recv().await {
                            let still_active = sched_cluster
                                .scheduler
                                .lock()
                                .unwrap()
                                .batches
                                .get(&batch_id)
                                .is_some_and(|b| b.active.contains_key(&attempt_id));
                            if !still_active {
                                break;
                            }
                            if tx_prog
                                .send(OrderedEvent::Progress(TaggedProgress { idx, progress }))
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                    });
                    let deadline = a.deadline;
                    #[cfg(test)]
                    let deadline = next_test_deadline(&self.timeout, deadline);
                    tasks.spawn(receive_attempt(a, rx, deadline, trace));
                    tokio::task::yield_now().await;
                    continue;
                }
            }
            let wait_started = ticket
                .2
                .as_ref()
                .filter(|_| pending)
                .map(|_| Instant::now());
            let woke = || {
                if let (Some(s), Some(t)) = (&ticket.2, wait_started) {
                    s.wait
                        .fetch_add(observe::us(t.elapsed()), Ordering::Relaxed);
                }
            };
            tokio::select! {
                Some(msg) = producer_rx.recv(), if !producer_closed => {
                    woke();
                    match msg {
                        ProducerMsg::Item { idx, item } => {
                            let bytes = item.bytes;
                            let work_units = item.request.estimated_units().max(1);
                            let mut scheduler = cluster.scheduler.lock().unwrap();
                            if let Some(ordered) = &input.ordered {
                                let mut guard = ordered.lock().unwrap();
                                guard.ready.insert(idx, item);
                                if idx + 1 > guard.enqueued {
                                    guard.enqueued = idx + 1;
                                }
                            }
                            if let Some(b) = scheduler.batches.get_mut(&ticket.1) {
                                b.bytes = b.bytes.saturating_add(bytes);
                            }
                            let par_delta = input
                                .ordered_spec(idx)
                                .map_or(1, |s| s.max_parallelism.max(1));
                            scheduler.debit_forecast_item(
                                self.workload,
                                self.epoch.unwrap_or(0),
                                kind,
                                work_units,
                                par_delta,
                            );
                            cluster.updates.send_replace(());
                        }
                        ProducerMsg::Error(e) => return Err(e),
                        ProducerMsg::Done => {
                            producer_closed = true;
                            if let Some(ordered) = &input.ordered {
                                ordered.lock().unwrap().closed = true;
                            }
                        }
                    }
                }
                Some(done) = tasks.join_next() => {
                    let done = collected(done, "ordered_select");
                    woke();
                    let done = done.map_err(std::io::Error::other)?;
                    let idx = done.0.chunk.range.start;
                    let attempt_id = done.0.attempt_id;
                    let is_fatal_cancel = matches!(
                        &done.1,
                        Ok(Ok((Err(e), _))) if e.kind == ErrorKind::Cancelled
                    );
                    if active_attempts.get(&idx) == Some(&attempt_id) {
                        active_attempts.remove(&idx);
                    }
                    if let Err(RunError(err, _)) = self.complete(done, &input, &mut output, &mut accounting, &mut wait_tracker) {
                        if matches!(err, ProtoError::Cancelled) || is_fatal_cancel {
                            return Err(ProtoError::Cancelled);
                        }
                        let freed = input.release_ordered_item(idx);
                        if let Some(b) = cluster.scheduler.lock().unwrap().batches.get_mut(&ticket.1) {
                            let parts = b.matrices.remove(&idx).map_or(0, |p| p.bytes);
                            b.bytes = b.bytes.saturating_sub(freed).saturating_sub(parts);
                        }
                        item_errors.insert(idx, err);
                    }
                }
                _ = updates.changed() => woke(),
                _ = tokio::time::sleep(Duration::from_millis(100)), if pending => woke(),
            }
        }
    }

    fn dispatch_nodes(&self) -> std::io::Result<std::sync::MutexGuard<'_, BTreeMap<u64, Node>>> {
        self.cluster
            .nodes
            .lock()
            .map_err(|_| std::io::Error::other("worker registry mutex poisoned"))
    }
}
pub(crate) struct ClusterComputeBackend {
    winner: Option<observe::Winner>,
    runtime: Option<tokio::runtime::Handle>,
    dispatch: Dispatch,
    cancel: watch::Receiver<bool>,
    touched: HashSet<u64>,
    finalized: bool,
    telemetry: WorkerTelemetry,
}
impl ClusterComputeBackend {
    fn fork_backend(&self) -> Self {
        let mut fork = Self::new(
            self.dispatch.cluster.clone(),
            self.dispatch.workload,
            self.cancel.clone(),
            self.dispatch.drain.clone(),
        );
        fork.runtime = self
            .runtime
            .clone()
            .or_else(|| tokio::runtime::Handle::try_current().ok());
        fork.dispatch.on_waiting = self.dispatch.on_waiting.clone();
        fork.dispatch.observation = self.dispatch.observation;
        fork.dispatch.claim = self.dispatch.claim;
        fork.dispatch.study = self.dispatch.study.clone();
        fork.dispatch.prefetch = self.dispatch.prefetch;
        fork.dispatch.epoch = self.dispatch.epoch;
        fork.dispatch.manifest = self.dispatch.manifest.clone();
        fork.dispatch.manifest_pin = self.dispatch.manifest_pin.clone();
        fork.dispatch.scope = self.dispatch.scope.clone();
        fork
    }
    #[cfg(test)]
    pub(super) fn expire_first_attempt(&mut self) {
        self.dispatch.timeout = Some((
            Duration::from_millis(20),
            Arc::new(std::sync::atomic::AtomicUsize::new(1)),
        ));
    }
    #[cfg(test)]
    pub(super) fn expire_attempts(&mut self, count: usize, d: Duration) {
        self.dispatch.timeout = Some((d, Arc::new(std::sync::atomic::AtomicUsize::new(count))));
    }
    pub(crate) fn new(
        cluster: Arc<WorkerCluster>,
        workload: WorkloadId,
        cancel: watch::Receiver<bool>,
        drain: Arc<AtomicBool>,
    ) -> Self {
        Self {
            runtime: None,
            winner: None,
            dispatch: Dispatch {
                observation: Default::default(),
                claim: None,
                study: None,
                cluster,
                workload,
                prefetch: false,
                on_waiting: None,
                epoch: None,
                #[cfg(test)]
                timeout: None,
                manifest: None,
                manifest_pin: None,
                scope: String::new(),
                affinity: None,
                drain,
            },
            cancel,
            touched: Default::default(),
            finalized: false,
            telemetry: Default::default(),
        }
    }
    pub(crate) fn with_study_dispatch(
        mut self,
        guard: Option<qsuite_factor_service::StudyDispatchGuard>,
    ) -> Self {
        self.dispatch.study = guard.map(Arc::new);
        self
    }
    pub(crate) fn with_observation_claim(mut self, claim: Option<(i64, i64)>) -> Self {
        self.dispatch.claim = claim;
        self
    }
    pub(crate) fn with_on_waiting(mut self, callback: Box<dyn Fn(bool) + Send + Sync>) -> Self {
        self.dispatch.on_waiting = Some(callback.into());
        self
    }
    async fn finalize(
        &mut self,
        batch: FinalizeRoundBatch,
        pinned_worker: Option<u64>,
    ) -> Result<ComputeResponse, ProtoError> {
        self.dispatch.check_pinned(pinned_worker).map_err(|e| e.0)?;
        if self.dispatch.epoch.is_none() {
            self.dispatch.epoch = self.dispatch.context().ok().map(|(epoch, _)| epoch);
        }
        let mut accounting = self.dispatch.accounting(ComputeKind::FinalizeRound);
        let cluster = &self.dispatch.cluster;
        let primary = pinned_worker.or_else(|| {
            cluster
                .nodes
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, n)| n.active())
                .max_by_key(|(id, n)| {
                    (
                        Some(**id) == self.dispatch.affinity,
                        n.telemetry.warm_scopes.contains(&batch.panel_scope),
                    )
                })
                .map(|(&id, _)| id)
        });
        if let Some(id) = primary {
            self.touched.insert(id);
        }
        let mut tasks = JoinSet::new();
        for &id in &self.touched {
            if pinned_worker.is_some_and(|target| target != id) {
                continue;
            }
            let mut req = batch.clone();
            if Some(id) != primary {
                req.accepted_promotions.clear();
                if !req.invalidated_factor_ids.is_empty()
                    && let Some(n) = cluster.nodes.lock().unwrap().get(&id)
                {
                    n.send(MasterToWorker::InvalidateFactors {
                        factor_ids: std::mem::take(&mut req.invalidated_factor_ids),
                    });
                }
            }
            let req_id = cluster.next_id();
            let started_at = Instant::now();
            let frame = MasterToWorker::Request {
                req_id,
                manifest_id: None,
                estimated_core_secs: None,
                payload: ComputeRequest::FinalizeRound(req),
            }
            .encode()?;
            let request_bytes = frame.len() as u64;
            let (reply, rx) = oneshot::channel();
            let mut nodes = cluster.nodes.lock().unwrap();
            let Some(n) = nodes
                .get_mut(&id)
                .filter(|n| pinned_worker.is_none() || n.usable(cluster.local_enabled()))
                .filter(|n| {
                    n.control
                        .send((FrameTag::control(0), WsMessage::Binary(frame)))
                        .is_ok()
                })
            else {
                if pinned_worker.is_some() {
                    return Err(ProtoError::Storage(format!(
                        "pinned worker {id} unavailable"
                    )));
                }
                continue;
            };
            n.pending.insert(
                req_id,
                Pending {
                    cancel_requested: false,
                    sampled: false,
                    workload: self.dispatch.workload,
                    progress_tx: None,
                    reply,
                    load: None,
                },
            );
            let session = n.hello.session_id.clone();
            let cluster = cluster.clone();
            tasks.spawn(async move {
                let reply = timeout(Duration::from_secs(60), rx).await;
                let elapsed = started_at.elapsed();
                if reply.is_err()
                    && let Some(n) = cluster.nodes.lock().unwrap().get_mut(&id)
                {
                    n.complete(req_id, cluster.grace);
                    cluster.updates.send_replace(());
                }
                (id, session, req_id, request_bytes, elapsed, reply)
            });
        }
        while let Some(out) = tasks.join_next().await {
            let (id, session, req_id, bytes, elapsed, reply) =
                out.map_err(std::io::Error::other)?;
            accounting.finalize_reply(
                RequestMetrics::finalize(id, &session, req_id, bytes, elapsed),
                reply,
                pinned_worker.is_some(),
            )?;
        }
        self.finalized = true;
        self.dispatch.affinity = None;
        Ok(ComputeResponse::RoundFinalized)
    }
    #[cfg(test)]
    pub(super) fn send_for_test(
        &self,
        input: &Input,
        a: &mut Attempt,
        trace: Option<&mut Trace>,
        placement: Option<observation::PendingRankPlacement>,
    ) -> Result<(), ProtoError> {
        self.dispatch.send(input, a, trace, placement)
    }
    #[cfg(test)]
    pub(super) fn set_test_manifest(&mut self, manifest_id: impl Into<String>) {
        self.dispatch.manifest = Some(manifest_id.into());
    }
    #[cfg(test)]
    pub(super) async fn compute(
        &mut self,
        req: ComputeRequest,
        progress_tx: Option<mpsc::UnboundedSender<KernelProgress>>,
    ) -> Result<ComputeResponse, ProtoError> {
        self.compute_on(req, None, progress_tx).await
    }
    #[cfg(test)]
    pub(super) async fn wait_reason_for_test(
        &self,
        blocked: Option<scheduler::BlockedReason>,
        waiting_for_memory: bool,
        waiting_for_backoff: bool,
    ) -> Option<qsuite_storage::tasks::WaitReason> {
        let mut state = self.dispatch.worker_wait(999);
        self.dispatch
            .workers_ready(
                &mut state,
                None,
                None,
                None,
                blocked,
                waiting_for_memory,
                waiting_for_backoff,
            )
            .await
            .unwrap();
        let reason = state.reason;
        state.set(None);
        reason
    }
    pub(super) async fn compute_on(
        &mut self,
        req: ComputeRequest,
        pinned_worker: Option<u64>,
        progress_tx: Option<mpsc::UnboundedSender<KernelProgress>>,
    ) -> Result<ComputeResponse, ProtoError> {
        let compute = (matches!(
            &req,
            ComputeRequest::RunBacktest(_) | ComputeRequest::EvalSingleFactor(_)
        ) && self.dispatch.observed())
        .then(Instant::now);
        let mut lock = None;
        let mut locked = None;
        self.winner = None;
        if let ComputeRequest::FinalizeRound(batch) = req {
            return self.finalize(batch, pinned_worker).await;
        }
        if self.finalized {
            self.finalized = false;
            self.touched.clear();
        }
        match &req {
            ComputeRequest::ExactDedup(batch) => {
                self.dispatch.scope.clone_from(&batch.panel_scope);
            }
            ComputeRequest::RunBacktest(bt) => {
                let exact = bt.affinity_scope_for_manifest(self.dispatch.manifest.as_deref());
                let local = self.dispatch.cluster.local_enabled();
                lock = compute.map(|_| Instant::now());
                let nodes = self.dispatch.cluster.nodes.lock().unwrap();
                locked = compute.map(|_| Instant::now());
                self.dispatch.scope = bt.preferred_affinity_scope(
                    exact,
                    nodes
                        .values()
                        .filter(|n| {
                            n.usable(local)
                                && n.hello.capabilities.target_abi == bt.plugin_target_abi
                        })
                        .flat_map(|n| &n.telemetry.warm_scopes),
                );
            }
            ComputeRequest::ExportFactorScores(ex) => {
                self.dispatch.scope = ex.affinity_scope();
            }
            _ => {}
        }
        if let Some(start) = compute {
            observe::event("affinity", || {
                json!({
                    "scope":self.dispatch.scope(),"compute_us":observe::offset(start),
                    "lock_us":lock.and_then(observe::offset),"locked_us":locked.and_then(observe::offset)
                })
            });
        }
        let mut assembly = self
            .dispatch
            .observed()
            .then(|| self.dispatch.scope().span("assemble"));
        let input = Arc::new(Input::new(req, self.dispatch.manifest.clone())?);
        if let Some(span) = &mut assembly {
            span.status = "ready";
        }
        drop(assembly);
        let (ticket, results) = self
            .dispatch
            .run(input.clone(), pinned_worker, None, None, progress_tx)
            .await?;
        let merge_start = ticket.2.as_ref().map(|_| Instant::now());
        let mut best = 0;
        let mut responses = Vec::new();
        for (id, out) in results {
            self.observe_response(id, &out, &mut best);
            responses.push(out)
        }
        let result = input.merge(responses);
        if let Some(s) = &ticket.2 {
            if matches!(&result, Ok(ComputeResponse::BacktestCompleted(_)))
                && s.accepted.load(Ordering::Relaxed) == 1
            {
                self.winner = s.winner.get().cloned();
            }
            observe::event("merge", || {
                json!({"scope":s.scope,"batch_id":s.batch_id,"ok":result.is_ok(),
                    "start_us":merge_start.and_then(observe::offset)})
            });
        }
        result
    }
    fn observe_response(&mut self, id: u64, out: &ComputeResponse, best: &mut usize) {
        self.touched.insert(id);
        match out {
            ComputeResponse::CurationScreened(_) | ComputeResponse::DedupCompleted(_) => {
                self.dispatch.affinity = Some(id)
            }
            ComputeResponse::CombinePrepared(v) => self.dispatch.scope.clone_from(&v.panel_scope),
            ComputeResponse::CombineShardCompleted(v) => {
                self.dispatch.scope.clone_from(&v.panel_scope)
            }
            ComputeResponse::CombineCompleted(v) => self.dispatch.scope.clone_from(&v.panel_scope),
            ComputeResponse::CombineEvaluated(v) => self.dispatch.scope.clone_from(&v.panel_scope),
            ComputeResponse::BacktestCompleted(v) => self.dispatch.scope.clone_from(&v.panel_scope),
            ComputeResponse::FactorScoresExported(v) => {
                self.dispatch.scope.clone_from(&v.panel_scope)
            }
            ComputeResponse::CurationPrepared(v) => {
                if let Some(scope) = v.stock.as_ref().and_then(|s| s.panel_scope.as_ref()) {
                    self.dispatch.scope.clone_from(scope);
                }
            }
            ComputeResponse::CurationInspected(v) => {
                self.dispatch.scope.clone_from(&v.meta.panel_scope)
            }
            ComputeResponse::SeedEvalPrepared(v) => self.dispatch.scope.clone_from(&v.panel_scope),
            ComputeResponse::SeedsEvaluated(v) => {
                self.dispatch.scope.clone_from(&v.meta.panel_scope)
            }
            ComputeResponse::CandidatesEvaluated(v) => {
                let passed = v
                    .items
                    .iter()
                    .filter(|x| matches!(&x.evaluation,Ok(Some(q)) if q.verdict.passed))
                    .count();
                if passed > *best {
                    self.dispatch.affinity = Some(id);
                    *best = passed
                }
                self.dispatch.scope.clone_from(&v.meta.panel_scope);
            }
            ComputeResponse::GpBatchEvaluated(v) => {
                self.dispatch.scope.clone_from(&v.meta.panel_scope);
            }
            ComputeResponse::FingerprintsComputed(v) => {
                self.dispatch.scope.clone_from(&v.meta.panel_scope)
            }
            ComputeResponse::FingerprintsRefreshed(v) => {
                self.dispatch.affinity = Some(id);
                self.dispatch.scope.clone_from(&v.meta.panel_scope)
            }
            _ => {}
        }
        if let Some(n) = self.dispatch.cluster.nodes.lock().unwrap().get(&id) {
            self.telemetry = n.telemetry.clone()
        }
    }
    fn ensure_manifest_pinned(&mut self, stop: &AtomicBool) -> Result<(), ProtoError> {
        if self.dispatch.manifest_pin.is_some() {
            if self.dispatch.observed() {
                self.dispatch.scope().mark("pin_reused");
            }
            return Ok(());
        }
        let cluster = self.dispatch.cluster.clone();
        let store = qsuite_store::DataStore::new(&cluster.root);
        let Some(task_id) = self.dispatch.workload.task_id() else {
            if let Some(pin) = cluster.pin_current_manifest()? {
                self.dispatch.manifest = Some(pin.manifest_id().to_owned());
                self.dispatch.manifest_pin = Some(Arc::new(pin));
            } else {
                self.dispatch.manifest = None;
            }
            return Ok(());
        };
        if self.dispatch.observed() {
            self.dispatch.scope().mark("pin_start");
        }
        let (run_epoch, _) = self.dispatch.context()?;
        self.dispatch.epoch = Some(run_epoch);
        let mut binding = self
            .dispatch
            .observed()
            .then(|| self.dispatch.scope().span("snapshot"));
        let bind_tx = std::cell::Cell::new(None);
        let bind_stamp = std::cell::Cell::new(None);
        let bind_commit = std::cell::Cell::new(None);
        let bind = || {
            // Same order as GC. Both guards are gone before a retry sleeps.
            let _coord = cluster.lock_market_pin_coord();
            store.with_market_read_lock(|| {
                let current_id = match store.open_snapshot(None) {
                    Ok((id, _)) => id,
                    Err(qsuite_store::StoreError::ManifestNotFound(_)) => return Ok(Ok(None)),
                    Err(error) => return Err(error),
                };
                let mut pin = cluster.pin_manifest_coordinated(current_id.clone());
                bind_tx.set(binding.as_ref().map(|_| Instant::now()));
                let result = cluster.pool.write_tx(|tx| -> Result<String, JobsError> {
                    let task = TaskStore::get_task_in(tx, task_id)?
                        .ok_or(qsuite_storage::StorageError::TaskConflict(task_id))?;
                    if task.run_epoch != run_epoch || task.status != TaskStatus::Running {
                        return Err(qsuite_storage::StorageError::TaskConflict(task_id).into());
                    }
                    let existing_cp = TaskStore::get_checkpoint_in(tx, task_id)?;
                    if let Some(raw) = existing_cp
                        .as_ref()
                        .and_then(|cp| cp.snapshot_ref.as_deref())
                    {
                        return Ok(raw.to_owned());
                    }
                    let cursor = if existing_cp.is_some() {
                        "{}".to_owned()
                    } else {
                        crate::manager::tasks::initial_checkpoint_cursor_in(tx, task_id, task.kind)?
                    };
                    let now = crate::store::timestamp(Utc::now());
                    bind_stamp.set(binding.as_ref().map(|_| Instant::now()));
                    Ok(TaskStore::bind_task_snapshot_in(
                        tx,
                        task_id,
                        run_epoch,
                        &current_id,
                        &cursor,
                        &now,
                    )?)
                });
                bind_commit.set(
                    binding
                        .as_ref()
                        .filter(|_| result.is_ok())
                        .map(|_| Instant::now()),
                );
                let bound_raw = match result {
                    Ok(id) => id,
                    Err(e) => return Ok(Err(ProtoError::Storage(e.to_string()))),
                };
                let bound_id = match qsuite_store::normalize_manifest_id(&bound_raw) {
                    Ok(id) => id,
                    Err(e) => return Ok(Err(ProtoError::ManifestMismatch(e.to_string()))),
                };
                if bound_id != current_id {
                    if let Err(e) = store.resolve_manifest_bytes(&bound_id) {
                        return Ok(Err(ProtoError::ManifestMismatch(e.to_string())));
                    }
                    pin = cluster.pin_manifest_coordinated(bound_id.clone());
                }
                Ok(Ok(Some((bound_id, pin))))
            })
        };
        let mut waiting = None;
        let bound = loop {
            // A sibling may have committed the binding while this dispatcher
            // was asleep. Never make an existing pin wait for a current one.
            let existing: Option<String> = cluster
                .pool
                .read()
                .query_row(
                    "SELECT c.snapshot_ref FROM tasks t
                     LEFT JOIN task_checkpoints c USING(task_id)
                     WHERE t.task_id=?1 AND t.run_epoch=?2 AND t.status='running'",
                    [task_id, run_epoch],
                    |r| r.get(0),
                )
                .optional()
                .map_err(|e| ProtoError::Storage(e.to_string()))?
                .ok_or(ProtoError::Cancelled)?;
            if let Some(raw) = existing {
                let id = qsuite_store::normalize_manifest_id(&raw)
                    .map_err(|e| ProtoError::ManifestMismatch(e.to_string()))?;
                store
                    .resolve_manifest_bytes(&id)
                    .map_err(|e| ProtoError::ManifestMismatch(e.to_string()))?;
                let pin = cluster.pin_manifest(id.clone());
                self.dispatch.manifest = Some(id);
                self.dispatch.manifest_pin = Some(Arc::new(pin));
                if let Some(b) = &mut binding {
                    b.status = "reused";
                }
                return Ok(());
            }
            match bind() {
                Ok(result) => break result,
                Err(qsuite_store::StoreError::LockBusy(_)) => {
                    let waiter = match &mut waiting {
                        Some(waiter) => waiter,
                        None => waiting.insert(market_lock::BindingWait::begin(
                            &cluster,
                            (task_id, run_epoch),
                        )?),
                    };
                    let handle = self
                        .runtime
                        .clone()
                        .unwrap_or_else(tokio::runtime::Handle::current);
                    handle.block_on(waiter.pause(&mut self.cancel, stop, &self.dispatch.drain))?;
                }
                Err(err) => return Err(ProtoError::Storage(err.to_string())),
            }
        };
        drop(waiting);
        if binding.is_some() {
            observe::event(
                "bind_tx",
                || json!({"scope":self.dispatch.scope(),"start_us":bind_tx.get().and_then(observe::offset),"stamp_us":bind_stamp.get().and_then(observe::offset),"commit_us":bind_commit.get().and_then(observe::offset)}),
            );
        }
        match bound? {
            Some((id, pin)) => {
                if let Some(b) = &mut binding {
                    b.status = if bind_stamp.get().is_some() {
                        "bound"
                    } else {
                        "reused"
                    };
                }
                self.dispatch.manifest = Some(id);
                self.dispatch.manifest_pin = Some(Arc::new(pin));
            }
            None => {
                if let Some(b) = &mut binding {
                    b.status = "absent";
                }
                self.dispatch.manifest = None;
            }
        }
        Ok(())
    }

    fn stream_input(
        &mut self,
        input: Input,
        stop: &AtomicBool,
        on_chunk: &mut StreamChunkCallback<'_>,
    ) -> Result<(), ProtoError> {
        if self.finalized {
            self.finalized = false;
            self.touched.clear();
        }
        self.dispatch.epoch = Some(self.dispatch.context()?.0);
        let mut dispatch = self.dispatch.clone();
        let handle = self
            .runtime
            .clone()
            .unwrap_or_else(tokio::runtime::Handle::current);
        let total = input.len();
        let (tx, mut rx) = mpsc::channel::<StreamChunk>(4);
        let abort = Arc::new(AtomicBool::new(false));
        let notify = Arc::new(Notify::new());
        let producer = {
            let abort = abort.clone();
            let notify = notify.clone();
            let mut cancel = self.cancel.clone();
            handle.spawn(async move {
                let work = async {
                    if let Err(error) = dispatch
                        .run(Arc::new(input), None, None, Some(&tx), None)
                        .await
                    {
                        let _ = tx.send(Err(error)).await;
                    }
                };
                let aborted = async {
                    let notified = notify.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    if !abort.load(Ordering::Acquire) {
                        notified.await;
                    }
                };
                tokio::select! {
                    biased;
                    _ = aborted => {},
                    Ok(()) = cancelled(&mut cancel) => {},
                    _ = work => {}
                }
            })
        };
        let mut cancel = self.cancel.clone();
        let mut best = 0;
        let mut delivered = 0;
        let mut settle = false;
        let result = loop {
            if stop.load(Ordering::Acquire) {
                break Err(ProtoError::Cancelled);
            }
            let next = handle.block_on(async {
                tokio::select! {
                    biased;
                    Ok(()) = cancelled(&mut cancel) => Err(ProtoError::Cancelled),
                    _ = stopped(stop, &self.dispatch.drain) => Err(ProtoError::Cancelled),
                    chunk = rx.recv() => chunk.transpose(),
                }
            });
            match next {
                Err(e) => break Err(e),
                Ok(None) if *cancel.borrow() || stop.load(Ordering::Acquire) => {
                    break Err(ProtoError::Cancelled);
                }
                Ok(None) if delivered == total => break Ok(()),
                Ok(None) => break Err(ProtoError::Invalid("incomplete stream")),
                Ok(Some((range, worker, out, lease))) => {
                    self.observe_response(worker, &out, &mut best);
                    delivered = range.end;
                    drop(lease);
                    match on_chunk(self, range, Ok(out)) {
                        Ok(StreamDecision::Continue) => {}
                        Ok(StreamDecision::Stop) => break Ok(()),
                        Err(e) => {
                            settle =
                                self.dispatch.study.is_some() && matches!(e, ProtoError::Config(_));
                            break Err(e);
                        }
                    }
                }
            }
        };
        if settle {
            drop(rx);
            self.dispatch.cluster.updates.send_replace(());
        } else {
            abort.store(true, Ordering::Release);
            notify.notify_waiters();
            drop(rx);
        }
        let joined = handle.block_on(producer);
        if matches!(result, Err(ProtoError::Cancelled)) && self.dispatch.observed() {
            self.dispatch.scope().mark("stream_cancelled");
        }
        result.and_then(|()| joined.map_err(|e| ProtoError::Io(std::io::Error::other(e))))
    }

    fn execute_ordered_stream(
        &mut self,
        source: &mut dyn OrderedRequestSource,
        mut on_progress: Option<&mut OrderedProgressCallback<'_>>,
        stop: &AtomicBool,
        on_chunk: &mut StreamChunkCallback<'_>,
    ) -> Result<(), ProtoError> {
        let total = source.len();
        if total == 0 {
            return Ok(());
        }
        if stop.load(Ordering::Acquire) || *self.cancel.borrow() {
            return Err(ProtoError::Cancelled);
        }
        self.ensure_manifest_pinned(stop)?;
        if self.finalized {
            self.finalized = false;
            self.touched.clear();
        }
        self.dispatch.epoch = Some(self.dispatch.context()?.0);
        let specs: Vec<OrderedItemSpec> = (0..total).map(|i| source.item_spec(i)).collect();
        let input = Arc::new(Input::ordered(
            source.kind(),
            specs,
            self.dispatch.manifest.clone(),
        ));
        let out_of_order = source.deliver_out_of_order();
        let mut dispatch = self.dispatch.clone();
        let handle = self
            .runtime
            .clone()
            .unwrap_or_else(tokio::runtime::Handle::current);
        let (prod_tx, prod_rx) = mpsc::channel::<ProducerMsg>(64);
        let (ev_tx, mut ev_rx) = mpsc::channel::<OrderedEvent>(64);
        let abort = Arc::new(AtomicBool::new(false));
        let notify = Arc::new(Notify::new());
        let coordinator = {
            let abort = abort.clone();
            let notify = notify.clone();
            let mut cancel = self.cancel.clone();
            let ev_tx = ev_tx.clone();
            handle.spawn(async move {
                let work = async {
                    if let Err(err) = dispatch
                        .run_ordered(input, prod_rx, ev_tx.clone(), out_of_order)
                        .await
                    {
                        let _ = ev_tx.send(OrderedEvent::Chunk(Err((None, err)))).await;
                    }
                };
                let aborted = async {
                    let notified = notify.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    if !abort.load(Ordering::Acquire) {
                        notified.await;
                    }
                };
                tokio::select! {
                    biased;
                    _ = aborted => {},
                    Ok(()) = cancelled(&mut cancel) => {},
                    _ = work => {}
                }
            })
        };
        drop(ev_tx);

        let mut next_build = 0usize;
        let mut want_build = 0usize;
        let mut produced_bytes_window = 0usize;
        let mut delivered = 0usize;
        let mut best = 0usize;
        let mut cancel = self.cancel.clone();
        let mut producer_done = false;
        let result = loop {
            if stop.load(Ordering::Acquire) {
                break Err(ProtoError::Cancelled);
            }
            while !producer_done
                && next_build < want_build
                && next_build < total
                && (next_build == delivered || produced_bytes_window < 4 * MAX_MESSAGE_BYTES)
            {
                if stop.load(Ordering::Acquire) {
                    break;
                }
                // Reserve a channel slot first. A full channel must not drop
                // a build error or force the same formula to be compiled twice.
                let Ok(slot) = prod_tx.try_reserve() else {
                    break;
                };
                let idx = next_build;
                match source.build_request(idx).and_then(ReadyItem::new) {
                    Ok(mut item) => {
                        if self.dispatch.observed() {
                            item.model = source.model_index(idx);
                        }
                        produced_bytes_window = produced_bytes_window.saturating_add(item.bytes);
                        slot.send(ProducerMsg::Item { idx, item });
                        next_build += 1;
                    }
                    Err(e) => {
                        slot.send(ProducerMsg::Error(e));
                        producer_done = true;
                        break;
                    }
                }
            }
            if !producer_done && next_build == total && prod_tx.try_send(ProducerMsg::Done).is_ok()
            {
                producer_done = true;
            }
            let event = handle.block_on(async {
                tokio::select! {
                    biased;
                    Ok(()) = cancelled(&mut cancel) => Err(ProtoError::Cancelled),
                    _ = stopped(stop, &self.dispatch.drain) => Err(ProtoError::Cancelled),
                    ev = ev_rx.recv() => Ok(ev),
                }
            });
            let ev = match event {
                Err(e) => break Err(e),
                Ok(None) if *cancel.borrow() || stop.load(Ordering::Acquire) => {
                    break Err(ProtoError::Cancelled);
                }
                Ok(None) if delivered == total => break Ok(()),
                Ok(None) => break Err(ProtoError::Invalid("incomplete ordered stream")),
                Ok(Some(ev)) => ev,
            };
            match ev {
                OrderedEvent::NeedMore(want) => {
                    want_build = want_build.max(want.min(total));
                }
                OrderedEvent::Progress(tagged) => {
                    if let Some(cb) = on_progress.as_deref_mut() {
                        cb(tagged.idx, tagged.progress);
                    }
                }
                OrderedEvent::Chunk(Err((maybe_range, e))) => {
                    if matches!(e, ProtoError::Cancelled) {
                        break Err(ProtoError::Cancelled);
                    }
                    let range = maybe_range.unwrap_or(delivered..delivered + 1);
                    delivered += 1;
                    produced_bytes_window = 0;
                    match on_chunk(self, range, Err(e)) {
                        Ok(StreamDecision::Continue) => {}
                        Ok(StreamDecision::Stop) => break Ok(()),
                        Err(e) => break Err(e),
                    }
                }
                OrderedEvent::Chunk(Ok((range, worker, out, lease))) => {
                    self.observe_response(worker, &out, &mut best);
                    delivered += 1;
                    produced_bytes_window = 0;
                    // Release trial ChunkLease BEFORE invoking callback so nested EvalGru
                    // never contends with its own trial's memory/result reservation.
                    drop(lease);
                    match on_chunk(self, range, Ok(out)) {
                        Ok(StreamDecision::Continue) => {}
                        Ok(StreamDecision::Stop) => break Ok(()),
                        Err(e) => break Err(e),
                    }
                }
            }
        };
        abort.store(true, Ordering::Release);
        notify.notify_waiters();
        drop(prod_tx);
        drop(ev_rx);
        let joined = handle.block_on(coordinator);
        if matches!(result, Err(ProtoError::Cancelled)) && self.dispatch.observed() {
            self.dispatch.scope().mark("stream_cancelled");
        }
        result.and_then(|()| joined.map_err(|e| ProtoError::Io(std::io::Error::other(e))))
    }

    fn execute_on(
        &mut self,
        req: ComputeRequest,
        pinned_worker: Option<u64>,
        stop: &AtomicBool,
        on_progress: Option<&mut dyn FnMut(KernelProgress)>,
    ) -> Result<ComputeResponse, ProtoError> {
        if stop.load(Ordering::Acquire) {
            return Err(ProtoError::Cancelled);
        }
        if !matches!(req, ComputeRequest::FinalizeRound(_)) {
            self.ensure_manifest_pinned(stop)?;
        }
        let entry = (matches!(
            &req,
            ComputeRequest::RunBacktest(_) | ComputeRequest::EvalSingleFactor(_)
        ) && self.dispatch.observed())
        .then(Instant::now);
        let runtime = self.runtime.clone();
        let _enter = runtime.as_ref().map(|h| h.enter());
        let cancel = self.cancel.clone();
        let drain = self.dispatch.drain.clone();
        let timing = entry.map(|start| (start, Instant::now()));
        let execute = async {
            if let Some((start, entered)) = timing {
                observe::event("runtime", || {
                    json!({
                        "scope":self.dispatch.scope(),"start_us":observe::offset(start),
                        "entered_us":observe::offset(entered)
                    })
                });
            }
            let Some(callback) = on_progress else {
                return self.compute_on(req, pinned_worker, None).await;
            };
            let (tx, mut rx) = mpsc::unbounded_channel();
            let compute = self.compute_on(req, pinned_worker, Some(tx));
            tokio::pin!(compute);
            let mut report = |p| {
                callback(p);
                if stop.load(Ordering::Acquire) && !drain.load(Ordering::Acquire) {
                    return Err(ProtoError::Cancelled);
                }
                Ok(())
            };
            loop {
                tokio::select! {
                    Some(p) = rx.recv() => report(p)?,
                    result = &mut compute => {
                        while let Ok(p) = rx.try_recv() {
                            report(p)?;
                        }
                        return result;
                    }
                }
            }
        };
        let result = run_until_cancelled(cancel, stop, &drain, execute);
        if matches!(result, Err(ProtoError::Cancelled)) && self.dispatch.observed() {
            self.dispatch.scope().mark("request_cancelled");
        }
        result
    }
}

mod screen;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct ScreenWorkerRank {
    is_idle: bool,
    has_free_threads: bool,
    untried: bool,
    not_pressured: bool,
    fits_cache: bool,
    multi_thread: bool,
    continuing: bool,
    warm_exact: bool,
    exact_copies: std::cmp::Reverse<usize>,
    warm_delta: bool,
    delta_cost: std::cmp::Reverse<(usize, usize)>,
    is_remote: bool,
    effective_threads: usize,
    reverse_active_threads: std::cmp::Reverse<usize>,
    reverse_pending_load: std::cmp::Reverse<usize>,
    reverse_worker_id: std::cmp::Reverse<u64>,
}

pub(super) fn rank_screen_worker(
    wid: u64,
    node: &Node,
    untried: bool,
    force_passthrough: bool,
    warm_exact: bool,
    warm_delta: bool,
    fits_cache: bool,
) -> ScreenWorkerRank {
    let pending_load = node.pending.len();
    let effective_threads = node.effective_threads();
    let pending_threads: usize = node
        .pending
        .values()
        .map(|p| p.load.map_or(1, |l| l.threads.max(1)))
        .sum();
    let active_threads = pending_threads.max(node.telemetry.busy_threads);
    let is_idle = pending_load == 0 && node.telemetry.busy_threads == 0;
    let has_free_threads = is_idle || active_threads < effective_threads;
    ScreenWorkerRank {
        untried,
        is_idle,
        has_free_threads,
        not_pressured: !node.telemetry.memory_pressure,
        fits_cache,
        multi_thread: effective_threads > 1,
        continuing: false,
        exact_copies: std::cmp::Reverse(0),
        delta_cost: std::cmp::Reverse((0, 0)),
        warm_exact: !force_passthrough && warm_exact && fits_cache,
        warm_delta: !force_passthrough && warm_delta && fits_cache,
        is_remote: node.remote(),
        effective_threads,
        reverse_active_threads: std::cmp::Reverse(active_threads),
        reverse_pending_load: std::cmp::Reverse(pending_load),
        reverse_worker_id: std::cmp::Reverse(wid),
    }
}

// A select branch keeps its output alive while dropping the losing futures.
// Release the watch read guard here first: a wait cleanup callback can send
// cancellation again on this very channel.
async fn cancelled(cancel: &mut watch::Receiver<bool>) -> Result<(), watch::error::RecvError> {
    cancel.wait_for(|v| *v).await.map(drop)
}

// Synchronous kernel callers may flip only the borrowed stop flag. A
// resource wait can last indefinitely without yielding a progress event.
async fn stopped(stop: &AtomicBool, drain: &AtomicBool) {
    while !stop.load(Ordering::Acquire) {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // Shutdown sets drain before stop. Let an already dispatched request
    // complete. Pending admissions see check_drain(), and explicit cancellation
    // remains independently observable through the watch channel.
    if drain.load(Ordering::Acquire) {
        std::future::pending::<()>().await;
    }
}

fn run_until_cancelled<T>(
    mut cancel: watch::Receiver<bool>,
    stop: &AtomicBool,
    drain: &AtomicBool,
    execute: impl Future<Output = Result<T, ProtoError>>,
) -> Result<T, ProtoError> {
    if stop.load(Ordering::Acquire) {
        return Err(ProtoError::Cancelled);
    }
    tokio::runtime::Handle::current().block_on(async {
        tokio::select! {
            biased;
            Ok(()) = cancelled(&mut cancel) => Err(ProtoError::Cancelled),
            _ = stopped(stop, drain) => Err(ProtoError::Cancelled),
            result = execute => result,
        }
    })
}

// Signal the child before thread::scope joins it, including during unwinding.
struct StopPrefetch<'a>(&'a AtomicBool);

impl Drop for StopPrefetch<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

impl KernelBackend for ClusterComputeBackend {
    fn observation(&self) -> observe::Scope {
        self.dispatch.scope()
    }
    fn set_observation(&mut self, scope: observe::Scope) {
        self.dispatch.observation = scope;
    }
    fn take_backtest_winner(&mut self) -> Option<observe::Winner> {
        self.winner.take()
    }
    fn with_prefetch(
        &mut self,
        stop: &AtomicBool,
        foreground: &mut dyn FnMut(&mut dyn KernelBackend) -> bool,
        prefetch: &mut PrefetchCallback<'_>,
    ) {
        let scope_trace = self.dispatch.scope();
        if self.dispatch.prefetch || stop.load(Ordering::Acquire) || *self.cancel.borrow() {
            scope_trace.mark("prefetch_skipped");
            foreground(self);
            return;
        }
        let mut fork = self.fork_backend();
        fork.dispatch.prefetch = true;
        let waiting = Arc::new(AtomicBool::new(false));
        fork.dispatch.on_waiting = Some(Arc::new({
            let waiting = waiting.clone();
            move |value| waiting.store(value, Ordering::Release)
        }));
        let child_stop = AtomicBool::new(false);
        std::thread::scope(|scope| {
            scope_trace.mark("spawn");
            let child = std::thread::Builder::new().spawn_scoped(scope, || {
                let start = observe::now();
                prefetch(&mut fork, &child_stop);
                start.zip(observe::now())
            });
            if child.is_err() {
                scope_trace.mark("spawn_failed");
            }
            let cancel = StopPrefetch(&child_stop);
            let foreground_start = observe::now();
            let success = foreground(self);
            let foreground_end = observe::now();
            if let Ok(child) = child {
                // The fork shares the cancel watch. Callers can also stop a
                // task using only the borrowed atomic while we wait for it.
                while success
                    && !child.is_finished()
                    && !waiting.load(Ordering::Acquire)
                    && !stop.load(Ordering::Acquire)
                    && !*self.cancel.borrow()
                {
                    std::thread::sleep(Duration::from_millis(10));
                }
                let stopped = observe::now();
                drop(cancel);
                let mut join = scope_trace.span("join");
                let joined = child.join();
                let returned = observe::now();
                if joined.is_err() {
                    join.status = "panic";
                    tracing::warn!("cache prefetch panicked; foreground will recheck missing data");
                } else {
                    join.status = "joined";
                }
                drop(join);
                observe::event("prefetch_stop", || {
                    let overlap = foreground_start
                        .zip(foreground_end)
                        .zip(joined.ok().flatten())
                        .map(|((a, b), (c, d))| b.min(d).saturating_sub(a.max(c)));
                    let tail = foreground_end
                        .zip(returned)
                        .map(|(a, b)| b.saturating_sub(a));
                    json!({"scope":scope_trace,"stop_us":stopped,"foreground_ok":success,
                    "overlap_us":overlap,"tail_us":tail,
                    "outer_cancel":stop.load(Ordering::Acquire)||*self.cancel.borrow(),"waiting":waiting.load(Ordering::Acquire)})
                });
            }
        });
    }

    fn execute_exact_stream(
        &mut self,
        stop: &AtomicBool,
        feed: &mut ExactFeed<'_>,
    ) -> Result<(), ProtoError> {
        use std::collections::VecDeque;
        self.ensure_manifest_pinned(stop)?;
        self.dispatch.epoch = Some(self.dispatch.context()?.0);
        let handle = self
            .runtime
            .clone()
            .unwrap_or_else(tokio::runtime::Handle::current);
        let mut tasks = JoinSet::new();
        let mut queue = VecDeque::new();
        let mut completed = None;
        let mut exhausted = false;
        let mut cancel = self.cancel.clone();
        let result = (|| {
            loop {
                self.dispatch.check_drain()?;
                if stop.load(Ordering::Acquire) || *cancel.borrow() {
                    return Err(ProtoError::Cancelled);
                }
                if !exhausted || completed.is_some() {
                    if let Some(batch) = feed(self, completed.take())? {
                        let (tx, rx) = oneshot::channel();
                        let mut fork = self.fork_backend();
                        tasks.spawn_on(
                            async move {
                                let result = if batch.candidates.is_empty() {
                                    Ok(ExactDedupOutput::default())
                                } else {
                                    match fork
                                        .compute_on(ComputeRequest::ExactDedup(batch), None, None)
                                        .await
                                    {
                                        Ok(ComputeResponse::DedupCompleted(out)) => Ok(out),
                                        Ok(_) => {
                                            Err(ProtoError::Invalid("expected DedupCompleted"))
                                        }
                                        Err(e) => Err(e),
                                    }
                                };
                                let _ = tx.send(result);
                            },
                            &handle,
                        );
                        queue.push_back(rx);
                    } else {
                        exhausted = true;
                    }
                }
                if queue.is_empty() {
                    return Ok(());
                }
                let threads = self
                    .dispatch
                    .cluster
                    .nodes
                    .lock()
                    .unwrap()
                    .values()
                    .filter(|n| n.usable(self.dispatch.cluster.local_enabled()))
                    .map(Node::effective_threads)
                    .sum::<usize>();
                let depth = threads.div_ceil(16).clamp(2, scheduler::MAX_EXACT_WAVES);
                let can_submit = !exhausted && queue.len() < depth;
                let first = queue.front_mut().unwrap();
                if can_submit {
                    match first.try_recv() {
                        Ok(out) => completed = Some(out?),
                        Err(tokio::sync::oneshot::error::TryRecvError::Empty) => continue,
                        Err(_) => return Err(ProtoError::Invalid("exact stream closed")),
                    }
                } else {
                    completed = Some(handle.block_on(async {
                        tokio::select! {
                            biased;
                            Ok(()) = cancelled(&mut cancel) => Err(ProtoError::Cancelled),
                            _ = stopped(stop, &self.dispatch.drain) => Err(ProtoError::Cancelled),
                            out = first => out.map_err(|_| ProtoError::Invalid("exact stream closed"))?,
                        }
                    })?);
                }
                queue.pop_front();
                while tasks.try_join_next().is_some() {}
            }
        })();
        handle.block_on(tasks.shutdown());
        result
    }
    fn execute_screen_stream(
        &mut self,
        req: LogicalScreenRequest,
        provider: &dyn ScreenShardProvider,
        stop: &AtomicBool,
        on_chunk: &mut ScreenChunkCallback<'_>,
    ) -> Result<(), ProtoError> {
        use qsuite_storage::tasks::WaitReason;

        if stop.load(Ordering::Acquire) || *self.cancel.borrow() {
            return Err(ProtoError::Cancelled);
        }
        self.ensure_manifest_pinned(stop)?;
        if self.finalized {
            self.finalized = false;
            self.touched.clear();
        }
        let run_epoch = self.dispatch.context()?.0;
        self.dispatch.epoch = Some(run_epoch);
        let group_id = self.dispatch.cluster.next_id();
        let cand_ranges =
            slice_screen_candidates(&req.candidates, &req.candidate_blobs, SCREEN_BLOB_BUDGET)?;
        let cluster = self.dispatch.cluster.clone();
        let handle = self
            .runtime
            .clone()
            .unwrap_or_else(tokio::runtime::Handle::current);
        let mut state = self.dispatch.worker_wait(group_id);
        let mut wait_tracker =
            ResourceWaitTracker::new(cluster.clone(), state.task, "CurateScreen:shards".into());
        let keys: Vec<_> = req
            .shards
            .iter()
            .map(|shard| {
                screen_bucket_key(
                    &req.domain,
                    &req.fp_config_hash,
                    shard.shard_id,
                    shard.total_shards,
                )
            })
            .collect();
        let mut deltas = screen::Deltas::default();

        struct ShardState {
            shard: LogicalScreenShard,
            retry: screen::Retry,
            force_passthrough: bool,
            timeout_failures: u32,
            transient_failures: u32,
            disconnect_failures: u32,
            tried_workers: HashSet<u64>,
            // Active full-sync frame state when streaming frames on one worker.
            active_worker: Option<(u64, String)>,
            ids: Option<Vec<i64>>,
            offset: usize,
            frame_base: u64,
            partial: Option<LogicalScreenChunk>,
            done: bool,
        }

        struct ScreenTaskResult {
            shard_idx: usize,
            worker_id: u64,
            session_id: String,
            cacheable: bool,
            size: screen::FrameSize,
            base_revision: u64,
            was_delta: bool,
            next_offset: usize,
            next_rev: u64,
            is_final: bool,
            result: Result<Vec<(u64, ComputeResponse)>, RunError>,
        }

        for (arena_idx, cand_range) in cand_ranges.iter().cloned().enumerate() {
            if stop.load(Ordering::Acquire) || *self.cancel.borrow() {
                return Err(ProtoError::Cancelled);
            }
            if req.shards.is_empty() {
                continue;
            }
            let cand_slice = &req.candidates[cand_range.clone()];
            let cand_bytes = cand_slice.iter().try_fold(0usize, |acc, item| {
                let len = item
                    .fingerprint
                    .data
                    .bytes(&req.candidate_blobs)?
                    .len()
                    .max(item.fingerprint.expanded_len()?);
                acc.checked_add(len).ok_or(ProtoError::TooLarge)
            })?;
            let base_rep_budget = SCREEN_BLOB_BUDGET.saturating_sub(cand_bytes);
            if base_rep_budget == 0 {
                return Err(ProtoError::TooLarge);
            }

            // Track cumulative cache bytes assigned per worker within this wave so
            // tight/zero-budget nodes run Frame passthrough (new_revision: 0) cleanly.
            let mut worker_cache_used = HashMap::<(u64, String), u64>::new();
            let mut intra_owner_shard =
                req.include_intra_candidates.then(|| req.shards[0].shard_id);
            let mut shards: Vec<ShardState> = req
                .shards
                .iter()
                .map(|shard| ShardState {
                    shard: shard.clone(),
                    retry: screen::Retry::default(),
                    force_passthrough: false,
                    timeout_failures: 0,
                    transient_failures: 0,
                    disconnect_failures: 0,
                    tried_workers: HashSet::new(),
                    active_worker: None,
                    ids: None,
                    offset: 0,
                    frame_base: 0,
                    partial: None,
                    done: false,
                })
                .collect();
            let mut inflight = HashSet::<usize>::new();
            let mut busy_workers = HashSet::<u64>::new();
            let mut tasks = JoinSet::<ScreenTaskResult>::new();

            let dispatch_frame = |this: &Self,
                                  tasks: &mut JoinSet<ScreenTaskResult>,
                                  shard_idx: usize,
                                  worker_id: u64,
                                  session_id: String,
                                  cacheable: bool,
                                  was_delta: bool,
                                  next_offset: usize,
                                  next_rev: u64,
                                  is_final: bool,
                                  batch: CurateScreenBatch|
             -> Result<(), ProtoError> {
                let size = screen::FrameSize::new(&batch, cand_bytes)?;
                let base_revision = batch.base_revision;
                let input = Arc::new(Input::new(
                    ComputeRequest::CurateScreen(batch),
                    this.dispatch.manifest.clone(),
                )?);
                let mut dispatch = this.dispatch.clone();
                let mut cancel = this.cancel.clone();
                tasks.spawn_on(
                    async move {
                        let res = tokio::select! {
                            biased;
                            Ok(()) = cancelled(&mut cancel) => Err(ProtoError::Cancelled.into()),
                            out = dispatch.run_typed(input, Some(worker_id), Some(group_id), None, None) => {
                                out.map(|(_, results)| results)
                            }
                        };
                        ScreenTaskResult {
                            shard_idx,
                            worker_id,
                            session_id,
                            cacheable,
                            size,
                            base_revision,
                            was_delta,
                            next_offset,
                            next_rev,
                            is_final,
                            result: res,
                        }
                    },
                    &handle,
                );
                Ok(())
            };

            let wave_result: Result<(), ProtoError> = (|| {
                loop {
                    if stop.load(Ordering::Acquire) || *self.cancel.borrow() {
                        return Err(ProtoError::Cancelled);
                    }
                    if shards.iter().all(|s| s.done) {
                        return Ok(());
                    }

                    self.dispatch.check_drain()?;
                    let mut blocked = None;
                    // Rank pairs across the whole pending wave, so an early cold shard cannot
                    // consume the only idle worker with a later shard already resident.
                    let workers = screen::workers(
                        &cluster,
                        &req.domain,
                        &keys,
                        &busy_workers,
                        &worker_cache_used,
                    )?;
                    loop {
                        let now = Instant::now();
                        let mut pick = None;
                        for (idx, s) in shards.iter().enumerate() {
                            if s.done || inflight.contains(&idx) {
                                continue;
                            }
                            // Match shards with a unique idle replica before replicated shards.
                            let copies = workers
                                .iter()
                                .filter(|w| {
                                    w.rank.is_idle
                                        && !busy_workers.contains(&w.id)
                                        && w.revisions[idx] == Some(s.shard.target_revision)
                                })
                                .count();
                            for w in &workers {
                                if busy_workers.contains(&w.id) {
                                    continue;
                                }
                                if let Some(reason) = s.retry.blocked(w, now) {
                                    blocked = Some(reason);
                                    continue;
                                }
                                let mut rank = w.rank;
                                if !rank.has_free_threads && !inflight.is_empty() {
                                    continue;
                                }
                                rank.untried = !s.tried_workers.contains(&w.id);
                                rank.continuing =
                                    s.active_worker.as_ref().is_some_and(|(id, session)| {
                                        *id == w.id && *session == w.session
                                    });
                                rank.fits_cache =
                                    w.cache_bytes > 0 && s.shard.estimated_bytes <= w.cache_bytes;
                                let known = w.revisions[idx].filter(|&r| r != 0);
                                let exact = known == Some(s.shard.target_revision);
                                let cacheable = (!s.force_passthrough || (s.offset == 0 && exact))
                                    && rank.fits_cache
                                    && s.shard.target_revision != 0
                                    && (s.offset == 0 || rank.continuing);
                                if cacheable
                                    && s.offset == 0
                                    && let Some(base) = known
                                {
                                    rank.warm_exact = exact;
                                    if exact {
                                        rank.exact_copies = std::cmp::Reverse(copies);
                                    }
                                    if !rank.warm_exact
                                        && let Some(delta) = deltas.get(provider, &s.shard, base)
                                    {
                                        rank.warm_delta = true;
                                        rank.delta_cost = std::cmp::Reverse((
                                            delta.added_ids.len(),
                                            delta.removed_ids.len(),
                                        ));
                                    }
                                }
                                if pick.is_none_or(|(best, _, _, _, _)| rank > best) {
                                    pick = Some((rank, idx, w, known, cacheable));
                                }
                            }
                        }
                        let Some((_, pending_idx, worker, known_rev, cacheable)) = pick else {
                            break;
                        };
                        state.set(None);
                        wait_tracker.flush();
                        let worker_id = worker.id;
                        let session_id = worker.session.clone();
                        let s = &mut shards[pending_idx];
                        let key = &keys[pending_idx];
                        let is_intra_owner =
                            s.offset == 0 && intra_owner_shard == Some(s.shard.shard_id);

                        // 1. Try warm bucket probe or single-frame delta when cacheable.
                        let candidate_base = known_rev.or(s.shard.probe_base_revision);
                        if cacheable
                            && s.offset == 0
                            && !worker.cache_empty
                            && let Some(base_rev) = candidate_base.filter(|&r| r != 0)
                            && let Some(delta) = deltas.get(provider, &s.shard, base_rev)
                        {
                            let delta_chunk = if delta.added_ids.is_empty() {
                                Some(ScreenRepChunk::default())
                            } else {
                                match provider.load_reps(
                                    &delta.added_ids,
                                    base_rep_budget,
                                    base_rep_budget,
                                    stop,
                                ) {
                                    Ok((consumed, chunk)) if consumed == delta.added_ids.len() => {
                                        if chunk.reps.len() != consumed {
                                            return Err(ProtoError::Invalid(
                                                "screen representative count",
                                            ));
                                        }
                                        Some(chunk)
                                    }
                                    Ok(_) | Err(ProtoError::TooLarge) => None,
                                    Err(e) => return Err(e),
                                }
                            };
                            if let Some(mut chunk) = delta_chunk {
                                let candidates = append_candidate_slice(
                                    cand_slice,
                                    &req.candidate_blobs,
                                    &mut chunk.blobs,
                                )?;
                                let batch = CurateScreenBatch {
                                    bucket_key: Some(key.clone()),
                                    include_intra_candidates: is_intra_owner,
                                    scope: ScreenScope::Bucket,
                                    fp_config_hash: req.fp_config_hash.clone(),
                                    threshold: req.threshold,
                                    signed: req.signed,
                                    fp: req.fp.clone(),
                                    base_revision: base_rev,
                                    new_revision: s.shard.target_revision,
                                    representative_count: s.shard.representative_count,
                                    added_reps: chunk.reps,
                                    removed_rep_ids: delta.removed_ids.clone(),
                                    candidates,
                                    blobs: chunk.blobs,
                                };
                                dispatch_frame(
                                    self,
                                    &mut tasks,
                                    pending_idx,
                                    worker_id,
                                    session_id,
                                    cacheable,
                                    true,
                                    0,
                                    s.shard.target_revision,
                                    true,
                                    batch,
                                )?;
                                inflight.insert(pending_idx);
                                busy_workers.insert(worker_id);
                                continue;
                            }
                        }

                        // 2. Resume at the first unacknowledged representative. A continuation
                        // on a different session must never publish a partial bucket as complete.
                        if s.ids.is_none() {
                            let ids = provider
                                .full_ids(s.shard.shard_id, 0..s.shard.representative_count)?;
                            if ids.len() != s.shard.representative_count {
                                return Err(ProtoError::Invalid("screen representative count"));
                            }
                            s.ids = Some(ids);
                        }
                        let ids = s.ids.as_ref().unwrap();
                        let remaining = s.retry.limit(&ids[s.offset..]);
                        let (consumed, mut chunk) = if remaining.is_empty() {
                            (0, ScreenRepChunk::default())
                        } else {
                            let (count, chunk) = provider.load_reps(
                                remaining,
                                base_rep_budget,
                                base_rep_budget,
                                stop,
                            )?;
                            if count == 0 {
                                return Err(ProtoError::TooLarge);
                            }
                            if count > remaining.len() || count != chunk.reps.len() {
                                return Err(ProtoError::Invalid("screen representative count"));
                            }
                            (count, chunk)
                        };
                        let next = s.offset + consumed;
                        let last = next == ids.len();
                        let new_rev = if !cacheable {
                            0
                        } else if last {
                            s.shard.target_revision
                        } else {
                            partial_screen_revision(
                                s.frame_base,
                                s.shard.target_revision,
                                &chunk.reps,
                            )
                        };
                        let candidates = append_candidate_slice(
                            cand_slice,
                            &req.candidate_blobs,
                            &mut chunk.blobs,
                        )?;
                        let batch = CurateScreenBatch {
                            bucket_key: Some(key.clone()),
                            include_intra_candidates: is_intra_owner,
                            scope: ScreenScope::Frame,
                            fp_config_hash: req.fp_config_hash.clone(),
                            threshold: req.threshold,
                            signed: req.signed,
                            fp: req.fp.clone(),
                            base_revision: if cacheable { s.frame_base } else { 0 },
                            new_revision: new_rev,
                            representative_count: consumed,
                            added_reps: chunk.reps,
                            removed_rep_ids: Vec::new(),
                            candidates,
                            blobs: chunk.blobs,
                        };
                        dispatch_frame(
                            self,
                            &mut tasks,
                            pending_idx,
                            worker_id,
                            session_id,
                            cacheable,
                            false,
                            next,
                            new_rev,
                            last,
                            batch,
                        )?;
                        inflight.insert(pending_idx);
                        busy_workers.insert(worker_id);
                    }

                    if tasks.is_empty() {
                        if self.dispatch.drain.load(Ordering::Acquire) {
                            return Err(ProtoError::Cancelled);
                        }
                        self.dispatch.context()?;
                        if let Some(reason) = blocked {
                            state.set(Some(reason));
                        } else {
                            handle
                                .block_on(self.dispatch.workers_ready(
                                    &mut state, None, None, None, None, false, false,
                                ))
                                .map_err(|e| e.0)?;
                        }
                        wait_tracker
                            .update(state.reason.map(WaitReason::as_str), Instant::now())?;
                        let mut updates = cluster.updates();
                        let mut cancel = self.cancel.clone();
                        handle.block_on(async {
                            tokio::select! {
                                biased;
                                Ok(()) = cancelled(&mut cancel) => {},
                                _ = timeout(Duration::from_millis(100), updates.changed()) => {},
                            }
                        });
                        if *self.cancel.borrow() || stop.load(Ordering::Acquire) {
                            return Err(ProtoError::Cancelled);
                        }
                        continue;
                    }

                    // Wait for either an in-flight shard to complete, cancellation, or a new worker event.
                    let mut cancel = self.cancel.clone();
                    let mut updates = cluster.updates();
                    let next_event = handle.block_on(async {
                        tokio::select! {
                            biased;
                            Ok(()) = cancelled(&mut cancel) => None,
                            Some(joined) = tasks.join_next() => Some(Some(joined)),
                            _ = timeout(Duration::from_millis(100), updates.changed()) => Some(None),
                        }
                    });
                    let Some(maybe_joined) = next_event else {
                        return Err(ProtoError::Cancelled);
                    };
                    let Some(joined) = maybe_joined else {
                        continue;
                    };
                    let res = joined.map_err(|e| ProtoError::Io(std::io::Error::other(e)))?;
                    let shard_idx = res.shard_idx;
                    let worker_id = res.worker_id;
                    let session_id = res.session_id;
                    let cacheable = res.cacheable;
                    inflight.remove(&shard_idx);
                    busy_workers.remove(&worker_id);

                    let out = match res.result {
                        Ok(mut results) => {
                            let Some((id, resp)) = results.pop() else {
                                return Err(ProtoError::Invalid("missing screen response"));
                            };
                            let mut best = 0;
                            self.observe_response(id, &resp, &mut best);
                            match resp {
                                ComputeResponse::CurationScreened(out) => Ok(out),
                                _ => Err(RunError(
                                    ProtoError::Invalid("curation screen response"),
                                    None,
                                )),
                            }
                        }
                        Err(e) => Err(e),
                    };

                    let s = &mut shards[shard_idx];
                    let rev_key = (
                        worker_id,
                        session_id.clone(),
                        req.domain.clone(),
                        keys[shard_idx].clone(),
                    );
                    match out {
                        Ok(CurateScreenOutput::Screened {
                            comparisons,
                            matches,
                        }) if matches.len() == cand_slice.len() => {
                            let chunk = LogicalScreenChunk {
                                shard_id: s.shard.shard_id,
                                target_revision: s.shard.target_revision,
                                candidate_range: cand_range.clone(),
                                comparisons,
                                matches,
                            };
                            let combined =
                                screen::merge(s.partial.take(), chunk, res.is_final, req.signed)?;
                            wait_tracker.resolved();
                            if cacheable {
                                let nodes = cluster.nodes.lock().unwrap();
                                if nodes.get(&worker_id).is_some_and(|n| {
                                    n.usable(cluster.local_enabled())
                                        && n.hello.session_id == session_id
                                }) {
                                    let mut revisions = cluster.screen_revisions.lock().unwrap();
                                    if res.is_final {
                                        revisions.insert(rev_key, s.shard.target_revision);
                                        *worker_cache_used
                                            .entry((worker_id, session_id.clone()))
                                            .or_default() += s.shard.estimated_bytes;
                                    } else {
                                        // The first partial frame replaces any old bucket.
                                        revisions.remove(&rev_key);
                                    }
                                }
                            }
                            if res.is_final {
                                if intra_owner_shard == Some(s.shard.shard_id) {
                                    intra_owner_shard = None;
                                }
                                if on_chunk(combined)? == StreamDecision::Stop {
                                    return Ok(());
                                }
                                s.ids = None;
                                s.done = true;
                            } else {
                                s.active_worker = cacheable.then_some((worker_id, session_id));
                                s.frame_base = res.next_rev;
                                s.offset = res.next_offset;
                                s.partial = Some(combined);
                            }
                        }
                        Ok(CurateScreenOutput::NeedsFullSync) if res.was_delta => {
                            let mut revisions = cluster.screen_revisions.lock().unwrap();
                            if revisions.get(&rev_key) == Some(&res.base_revision) {
                                revisions.remove(&rev_key);
                            }
                            // Other sessions may still have an exact or incremental hit.
                            s.shard.probe_base_revision = None;
                        }
                        Ok(_) => return Err(ProtoError::Invalid("curation screen response")),
                        Err(RunError(
                            e @ (ProtoError::InsufficientMemory(_)
                            | ProtoError::ResourceLimitExceeded(_)
                            | ProtoError::ResourceBusy(_)
                            | ProtoError::InsufficientTemporaryDisk(_)
                            | ProtoError::DrainingRejected),
                            _,
                        )) => {
                            let reason = match e {
                                ProtoError::ResourceBusy(_) => WaitReason::Backoff,
                                ProtoError::InsufficientTemporaryDisk(_) => {
                                    WaitReason::TemporaryDisk
                                }
                                ProtoError::DrainingRejected => WaitReason::Worker,
                                _ => WaitReason::Memory,
                            };
                            if reason == WaitReason::Memory && res.size.count > 1 {
                                s.force_passthrough = true;
                            }
                            s.retry
                                .reject(&cluster, worker_id, session_id, res.size, reason);
                        }
                        Err(RunError(_, Some(RetryFailureKind::Timeout))) => {
                            s.timeout_failures = s.timeout_failures.saturating_add(1);
                            cluster.screen_revisions.lock().unwrap().remove(&rev_key);
                            if s.timeout_failures >= scheduler::MAX_EXECUTION_TIMEOUTS {
                                if let Some(id) = self.dispatch.workload.task_id() {
                                    cluster.observations.lock().unwrap().failures.insert(id);
                                }
                                return Err(timeout_exhausted_error(
                                    ComputeKind::CurateScreen,
                                    s.timeout_failures,
                                ));
                            }
                            s.tried_workers.insert(worker_id);
                        }
                        Err(RunError(err, Some(RetryFailureKind::Disconnected))) => {
                            s.disconnect_failures = s.disconnect_failures.saturating_add(1);
                            cluster.screen_revisions.lock().unwrap().remove(&rev_key);
                            if s.disconnect_failures >= 3
                                && let Some(id) = self.dispatch.workload.task_id()
                            {
                                cluster.observations.lock().unwrap().failures.insert(id);
                            }
                            if s.disconnect_failures >= scheduler::MAX_DISCONNECT_FAILURES {
                                return Err(err);
                            }
                            s.tried_workers.insert(worker_id);
                        }
                        Err(RunError(
                            err @ (ProtoError::Storage(_) | ProtoError::ManifestMismatch(_)),
                            Some(RetryFailureKind::WorkerError),
                        )) => {
                            s.transient_failures = s.transient_failures.saturating_add(1);
                            cluster.screen_revisions.lock().unwrap().remove(&rev_key);
                            if s.transient_failures >= scheduler::MAX_TRANSIENT_FAILURES {
                                if let Some(id) = self.dispatch.workload.task_id() {
                                    cluster.observations.lock().unwrap().failures.insert(id);
                                }
                                return Err(err);
                            }
                            s.tried_workers.insert(worker_id);
                        }
                        Err(RunError(other, _)) => return Err(other),
                    }
                }
            })();

            handle.block_on(tasks.shutdown());
            state.set(None);
            wave_result?;
            if stop.load(Ordering::Acquire) || *self.cancel.borrow() {
                return Err(ProtoError::Cancelled);
            }
            if shards.iter().any(|s| !s.done) {
                // Early StreamDecision::Stop from on_chunk.
                return Ok(());
            }
            if req.include_intra_candidates && arena_idx > 0 {
                let prev_end = cand_range.start;
                let mut prev_offset = 0usize;
                while prev_offset < prev_end {
                    if stop.load(Ordering::Acquire) || *self.cancel.borrow() {
                        return Err(ProtoError::Cancelled);
                    }
                    let mut used = 0usize;
                    let mut chunk_end = prev_offset;
                    while chunk_end < prev_end {
                        let item = &req.candidates[chunk_end];
                        let len = item
                            .fingerprint
                            .data
                            .bytes(&req.candidate_blobs)?
                            .len()
                            .max(item.fingerprint.expanded_len()?);
                        if chunk_end > prev_offset && used.saturating_add(len) > base_rep_budget {
                            break;
                        }
                        if len > base_rep_budget {
                            return Err(ProtoError::TooLarge);
                        }
                        used = used.saturating_add(len);
                        chunk_end += 1;
                    }
                    let mut blobs = Vec::new();
                    let added_reps = append_candidate_slice(
                        &req.candidates[prev_offset..chunk_end],
                        &req.candidate_blobs,
                        &mut blobs,
                    )?;
                    let candidates =
                        append_candidate_slice(cand_slice, &req.candidate_blobs, &mut blobs)?;
                    let rep_count = chunk_end - prev_offset;
                    let batch = CurateScreenBatch {
                        bucket_key: None,
                        include_intra_candidates: false,
                        scope: ScreenScope::Frame,
                        fp_config_hash: req.fp_config_hash.clone(),
                        threshold: req.threshold,
                        signed: req.signed,
                        fp: req.fp.clone(),
                        base_revision: 0,
                        new_revision: 0,
                        representative_count: rep_count,
                        added_reps,
                        removed_rep_ids: Vec::new(),
                        candidates,
                        blobs,
                    };
                    let input = Arc::new(Input::new(
                        ComputeRequest::CurateScreen(batch),
                        self.dispatch.manifest.clone(),
                    )?);
                    let mut dispatch = self.dispatch.clone();
                    let mut cancel = self.cancel.clone();
                    let (_, mut results) = handle.block_on(async {
                        tokio::select! {
                            biased;
                            Ok(()) = cancelled(&mut cancel) => Err(ProtoError::Cancelled),
                            _ = stopped(stop, &self.dispatch.drain) => Err(ProtoError::Cancelled),
                            out = dispatch.run(input, None, Some(group_id), None, None) => out,
                        }
                    })?;
                    let Some((id, resp)) = results.pop() else {
                        return Err(ProtoError::Invalid("missing screen response"));
                    };
                    let mut best = 0;
                    self.observe_response(id, &resp, &mut best);
                    match resp {
                        ComputeResponse::CurationScreened(CurateScreenOutput::Screened {
                            comparisons,
                            matches,
                        }) if matches.len() == cand_slice.len() => {
                            if on_chunk(LogicalScreenChunk {
                                shard_id: 0,
                                target_revision: 0,
                                candidate_range: cand_range.clone(),
                                comparisons,
                                matches,
                            })? == StreamDecision::Stop
                            {
                                return Ok(());
                            }
                        }
                        _ => return Err(ProtoError::Invalid("curation screen response")),
                    }
                    prev_offset = chunk_end;
                }
            }
        }
        Ok(())
    }
    fn execute_request_stream(
        &mut self,
        stream: RequestStream<'_>,
        stop: &AtomicBool,
        on_chunk: &mut StreamChunkCallback<'_>,
    ) -> Result<(), ProtoError> {
        if stop.load(Ordering::Acquire) || *self.cancel.borrow() {
            return Err(ProtoError::Cancelled);
        }
        match stream {
            RequestStream::Ordered {
                source,
                on_progress,
            } => self.execute_ordered_stream(source, on_progress, stop, on_chunk),
            RequestStream::Request {
                req,
                max_chunk_items,
            } => {
                let len = request_stream_len(&req);
                let Some(total @ 1..) = len else {
                    let out = self.execute_request(req, stop);
                    let _ = on_chunk(self, 0..len.unwrap_or(1), out)?;
                    return Ok(());
                };
                self.ensure_manifest_pinned(stop)?;
                let input = Input::with_max_chunk_items(
                    req,
                    self.dispatch.manifest.clone(),
                    max_chunk_items,
                )?;
                if input.bytes <= 4 * MAX_MESSAGE_BYTES && input.check_frame_budget().is_ok() {
                    return self.stream_input(input, stop, on_chunk);
                }
                if total == 1 {
                    return Err(ProtoError::TooLarge);
                }
                let mid = total / 2;
                let left = input.slice(0..mid);
                let right = input.slice(mid..total);
                drop(input);
                let mut stopped = false;
                self.execute_request_stream(
                    RequestStream::Request {
                        req: left,
                        max_chunk_items,
                    },
                    stop,
                    &mut |backend, range, out| {
                        let d = on_chunk(backend, range, out)?;
                        if d == StreamDecision::Stop {
                            stopped = true;
                        }
                        Ok(d)
                    },
                )?;
                if stopped {
                    return Ok(());
                }
                self.execute_request_stream(
                    RequestStream::Request {
                        req: right,
                        max_chunk_items,
                    },
                    stop,
                    &mut |backend, range, out| {
                        on_chunk(backend, range.start + mid..range.end + mid, out)
                    },
                )
            }
        }
    }

    fn report_supply(&mut self, kind: ComputeKind, units: usize, max_parallelism: usize) {
        <Self as KernelBackend>::report_supply_spec(
            self,
            &format!("{kind:?}"),
            ComputeDemandSpec::for_kind(kind),
            units,
            max_parallelism,
        );
    }

    fn report_supply_spec(
        &mut self,
        stage: &str,
        spec: ComputeDemandSpec,
        units: usize,
        max_parallelism: usize,
    ) {
        let Some(task_id) = self.dispatch.workload.task_id() else {
            return;
        };
        let Some(run_epoch) = self
            .dispatch
            .epoch
            .filter(|_| units == 0)
            .or_else(|| self.dispatch.context().ok().map(|(epoch, _)| epoch))
        else {
            return;
        };
        let seq = self.dispatch.cluster.next_id();
        self.dispatch.cluster.forecast(SupplyForecast {
            task_id,
            run_epoch,
            stage: stage.to_owned(),
            spec,
            seq,
            units,
            max_parallelism: max_parallelism.min(units),
            expires_at: Instant::now() + Duration::from_secs(600),
        });
    }
    fn execute_request(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
    ) -> Result<ComputeResponse, ProtoError> {
        self.execute_on(req, None, stop, None)
    }
    fn execute_request_with_progress(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
        on_progress: Option<&mut dyn FnMut(KernelProgress)>,
    ) -> Result<ComputeResponse, ProtoError> {
        self.execute_on(req, None, stop, on_progress)
    }
}
impl ComputeBackend for ClusterComputeBackend {
    fn compute_fingerprints_stream(
        &mut self,
        req: ComputeFingerprintsBatch,
        stop: &AtomicBool,
        on_chunk: &mut dyn FnMut(ComputeFingerprintsOutput) -> Result<(), qsuite_mining::LlmError>,
    ) -> Result<(), qsuite_mining::LlmError> {
        qsuite_mining::stream_kernel_fingerprints(self, req, stop, on_chunk)
    }
    fn refresh_fingerprints_stream(
        &mut self,
        req: RefreshFingerprintsBatch,
        stop: &AtomicBool,
        on_chunk: &mut dyn FnMut(RefreshFingerprintsOutput) -> Result<(), qsuite_mining::LlmError>,
    ) -> Result<(), qsuite_mining::LlmError> {
        qsuite_mining::stream_kernel_refresh_fingerprints(self, req, stop, on_chunk)
    }
    fn execute_screen_stream(
        &mut self,
        req: LogicalScreenRequest,
        provider: &dyn ScreenShardProvider,
        stop: &AtomicBool,
        on_chunk: &mut ScreenChunkCallback<'_>,
    ) -> Result<(), qsuite_mining::LlmError> {
        Ok(<Self as KernelBackend>::execute_screen_stream(
            self, req, provider, stop, on_chunk,
        )?)
    }
    fn execute(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
    ) -> Result<ComputeResponse, qsuite_mining::LlmError> {
        Ok(self.execute_request(req, stop)?)
    }
    fn manifest_id(&self) -> Option<String> {
        self.dispatch.manifest.clone()
    }
    fn telemetry(&self) -> WorkerTelemetry {
        self.telemetry.clone()
    }
    fn report_supply(&mut self, kind: ComputeKind, units: usize, parallelism: usize) {
        <Self as KernelBackend>::report_supply(self, kind, units, parallelism);
    }
    fn report_supply_spec(
        &mut self,
        stage: &str,
        spec: ComputeDemandSpec,
        units: usize,
        parallelism: usize,
    ) {
        <Self as KernelBackend>::report_supply_spec(self, stage, spec, units, parallelism);
    }
}
