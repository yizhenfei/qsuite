use super::*;
use super::{
    batch::{Input, OrderedStreamInput, result_size},
    scheduler::{Attempt, ComputeBatch, CostBucket},
};
use qsuite_mining::ComputeBackend;
use qsuite_storage::tasks::{TaskPriority, TaskStatus, TaskStore};
use std::time::Instant;
use tokio::sync::oneshot::error::RecvError;

use std::ops::Range;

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
    Item {
        idx: usize,
        req: ComputeRequest,
        bytes: usize,
    },
    Error(ProtoError),
    Done,
}

struct Ticket(Arc<WorkerCluster>, u64);
impl Drop for Ticket {
    fn drop(&mut self) {
        self.0.release_batch(self.1);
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
    cluster: Arc<WorkerCluster>,
    kind: CostBucket,
    task: Option<(i64, i64)>,
    samples: Vec<ChunkExecStats>,
    core_secs: f64,
}

impl BatchAccounting {
    fn flush(&mut self) {
        if !self.samples.is_empty() || self.core_secs > 0. {
            let samples = std::mem::take(&mut self.samples);
            let core_secs = std::mem::take(&mut self.core_secs);
            self.cluster
                .record(self.kind, &samples, self.task, core_secs);
        }
    }
    #[allow(
        clippy::float_arithmetic,
        reason = "worker CPU time is measured in core-seconds"
    )]
    fn add(&mut self, stats: ChunkExecStats) {
        if stats.compute_core_secs.is_finite() && stats.compute_core_secs > 0. {
            self.core_secs += stats.compute_core_secs;
        }
    }
}

impl Drop for BatchAccounting {
    fn drop(&mut self) {
        self.flush();
    }
}

struct WorkerWait {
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
        let prev = std::mem::replace(&mut self.reason, next);
        if was_waiting != is_waiting
            && let Some(callback) = &self.on_waiting
        {
            callback(is_waiting);
        }
        self.persist(prev, next);
    }

    fn persist(
        &self,
        prev: Option<qsuite_storage::tasks::WaitReason>,
        next: Option<qsuite_storage::tasks::WaitReason>,
    ) {
        let Some((task_id, run_epoch)) = self.task else {
            return;
        };
        let now = crate::store::timestamp(Utc::now());
        if let Err(error) = self
            .cluster
            .pool
            .write_tx(|tx| -> qsuite_storage::Result<()> {
                match next.map(qsuite_storage::tasks::WaitReason::as_str) {
                    Some(reason) => {
                        tx.execute(
                            "UPDATE tasks
                             SET wait_reason = ?1,
                                 wait_started_at = CASE WHEN wait_reason IS ?1 THEN wait_started_at ELSE ?2 END,
                                 updated_at = ?2
                             WHERE task_id = ?3
                               AND run_epoch = ?4
                               AND status = 'running'
                               AND wait_reason IS NOT ?1",
                            rusqlite::params![reason, now, task_id, run_epoch],
                        )?;
                    }
                    None => {
                        tx.execute(
                            "UPDATE tasks
                             SET wait_reason = NULL,
                                 wait_started_at = NULL,
                                 updated_at = ?1
                             WHERE task_id = ?2
                               AND run_epoch = ?3
                               AND status = 'running'
                               AND (?4 IS NULL OR wait_reason = ?4)",
                            rusqlite::params![
                                now,
                                task_id,
                                run_epoch,
                                prev.map(qsuite_storage::tasks::WaitReason::as_str)
                            ],
                        )?;
                    }
                }
                Ok(())
            })
        {
            tracing::warn!(%error, task_id, ?next, "failed to persist task wait_reason");
        }
    }
}

impl Drop for WorkerWait {
    fn drop(&mut self) {
        if let Some(prev) = self.reason.take() {
            self.persist(Some(prev), None);
        }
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
        }
    }
    pub(super) fn update(
        &mut self,
        waiting_reason: Option<&'static str>,
        now: Instant,
    ) -> Result<(), ProtoError> {
        let is_resource_wait = matches!(
            waiting_reason,
            Some("slot" | "temporary_disk" | "memory" | "backoff")
        );
        if !is_resource_wait {
            if self.active_since.is_some() || self.elapsed_ms > 0 {
                self.active_since = None;
                self.last_saved = None;
                self.last_reason = None;
                self.elapsed_ms = 0;
                if let Some((tid, ep)) = self.task {
                    self.cluster.clear_resource_wait(tid, ep, &self.chunk_key);
                }
            }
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
        if total_ms >= timeout.as_millis() as u64 {
            let reason = waiting_reason.unwrap_or("memory");
            let snapshot = self.cluster.resource_snapshot_summary();
            return Err(ProtoError::ResourceLimitExceeded(format!(
                "resource wait timeout after {}ms (limit={}ms, reason={reason}, chunk={}): {snapshot}",
                total_ms,
                timeout.as_millis(),
                self.chunk_key
            )));
        }
        Ok(())
    }
    fn reset_chunk(&mut self, next_chunk_key: String) {
        if self.chunk_key != next_chunk_key {
            self.flush();
            self.chunk_key = next_chunk_key;
            self.elapsed_ms = self
                .task
                .map(|(tid, ep)| self.cluster.load_resource_wait_ms(tid, ep, &self.chunk_key))
                .unwrap_or(0);
            self.active_since = None;
            self.last_saved = None;
            self.last_reason = None;
        }
    }
    fn flush(&mut self) {
        if let Some(since) = self.active_since.take() {
            let now = Instant::now();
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
#[derive(Clone)]
struct Dispatch {
    cluster: Arc<WorkerCluster>,
    workload: WorkloadId,
    manifest: Option<String>,
    manifest_pin: Option<Arc<ManifestPin>>,
    scope: String,
    affinity: Option<u64>,
    on_waiting: Option<Arc<dyn Fn(bool) + Send + Sync>>,
    drain: Arc<AtomicBool>,
    epoch: Option<i64>,
    #[cfg(test)]
    timeout: Option<Duration>,
}
type AttemptResult = (
    Attempt,
    Result<Result<Reply, RecvError>, tokio::time::error::Elapsed>,
);
impl Dispatch {
    fn accounting(&self, kind: impl Into<CostBucket>) -> BatchAccounting {
        BatchAccounting {
            cluster: self.cluster.clone(),
            kind: kind.into(),
            task: self.workload.task_id().zip(self.epoch),
            samples: Vec::new(),
            core_secs: 0.,
        }
    }
    fn worker_wait(&self) -> WorkerWait {
        WorkerWait {
            cluster: self.cluster.clone(),
            task: self.workload.task_id().zip(self.epoch),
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
    fn check_pinned(&self, target: Option<u64>) -> Result<(), ProtoError> {
        if let Some(id) = target
            && !self
                .cluster
                .nodes
                .lock()
                .unwrap()
                .get(&id)
                .is_some_and(|n| n.usable(self.cluster.local_enabled()))
        {
            return Err(ProtoError::Storage(format!(
                "pinned worker {id} unavailable"
            )));
        }
        Ok(())
    }
    async fn admit(
        &mut self,
        input: Arc<Input>,
        pinned_worker: Option<u64>,
        streaming: bool,
        screen_group: Option<u64>,
    ) -> Result<Ticket, ProtoError> {
        if input.bytes > 4 * MAX_MESSAGE_BYTES {
            return Err(ProtoError::TooLarge);
        }
        let (run_epoch, priority) = self.context()?;
        self.epoch = Some(run_epoch);
        let cluster = &self.cluster;
        let batch_id = cluster.next_id();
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
                if scheduler.fits(self.workload, fits_bytes, count_new) {
                    scheduler.submit(
                        ComputeBatch {
                            task_id: self.workload,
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
                            wait_started_at: None,
                            hard_error: None,
                            explicit_demand: None,
                            input,
                        },
                        priority,
                    );
                    cluster.scale_wake.notify_one();
                    cluster.updates.send_replace(());
                    return Ok(Ticket(cluster.clone(), batch_id));
                }
            }
            let _ = updates.changed().await;
        }
    }
    fn send(&self, input: &Input, a: &Attempt) -> Result<(), ProtoError> {
        let frame = MasterToWorker::Request {
            req_id: a.req_id,
            manifest_id: input.manifest_id.clone(),
            estimated_core_secs: Some(a.chunk.estimate),
            payload: input.slice(a.chunk.range.clone()),
        }
        .encode()?;
        let mut nodes = self.cluster.nodes.lock().unwrap();
        let Some(n) = nodes.get_mut(&a.worker) else {
            return Ok(());
        };
        if !n.active() || n.hello.session_id != a.session_id {
            n.complete(a.req_id, self.cluster.grace);
            self.cluster.updates.send_replace(());
        } else if n.tx.send((a.req_id, WsMessage::Binary(frame))).is_err() {
            nodes.remove(&a.worker);
            self.cluster.changed();
        } else if let WorkloadId::MiningJob(job) = self.workload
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
        timed_out: bool,
    ) -> Result<(), ProtoError> {
        let mut s = self.cluster.scheduler.lock().unwrap();
        if !s.settle(&a, stats, false, release_lease) {
            return Ok(());
        }
        let batch = s.batches.get_mut(&a.batch_id).unwrap();
        if batch.pinned_worker.is_some() {
            return Err(error);
        }
        let mut c = a.chunk;
        if matches!(error, ProtoError::DrainingRejected) {
            c.avoid = Some(a.worker);
            c.retry_at = Instant::now();
            batch.retries.push(c);
            self.cluster.updates.send_replace(());
            return Ok(());
        }
        if matches!(
            error,
            ProtoError::ResourceLimitExceeded(_) | ProtoError::InsufficientTemporaryDisk(_)
        ) {
            return Err(error);
        }
        if matches!(error, ProtoError::ResourceBusy(_)) {
            c.busy_retries = c.busy_retries.saturating_add(1);
            c.busy_retry = true;
            c.memory_retry = false;
            c.avoid = Some(a.worker);
            let base = self.cluster.retry_backoff_base();
            c.retry_at =
                Instant::now() + resource_backoff(base, c.busy_retries, a.attempt_id ^ c.chunk_id);
            batch.retries.push(c);
            self.cluster.updates.send_replace(());
            return Ok(());
        }
        c.busy_retry = false;
        c.failures += 1;
        c.avoid = Some(a.worker);
        c.memory_retry = matches!(error, ProtoError::InsufficientMemory(_));
        if c.memory_retry {
            let bumped = a.memory.saturating_mul(5).div_ceil(4);
            c.min_memory_mb = c.min_memory_mb.max(bumped);
        }
        if c.memory_retry || timed_out || matches!(error, ProtoError::TooLarge) {
            let mid = batch.input.split_point(&c.range);
            let try_larger = c.memory_retry && c.failures == 1 && mid.is_some() && {
                let local = self.cluster.local_enabled();
                self.cluster.nodes.lock().unwrap().values().any(|n| {
                    n.usable(local)
                        && n.hello.memory_limit_mb > a.memory
                        && !n.telemetry.memory_pressure
                        && if let Some(spec) = batch.input.ordered_spec(c.range.start) {
                            n.hello.capabilities.supports_ordered_item(&spec)
                        } else {
                            n.hello.capabilities.supports(&batch.input.payload)
                        }
                })
            };
            tracing::warn!(task_id = ?self.workload.task_id(), worker = a.worker,
                kind = ?batch.input.kind(), range = ?c.range, attempt = c.failures,
                split = mid.is_some() && !try_larger, %error, "worker rejected chunk");
            if !try_larger && let Some(mid) = mid {
                batch.retry_smaller(c, mid);
                self.cluster.updates.send_replace(());
                return Ok(());
            }
        }
        if c.failures >= 3
            && let Some(id) = self.workload.task_id()
        {
            self.cluster
                .observations
                .lock()
                .unwrap()
                .failures
                .insert(id);
        }
        if c.failures >= 4 {
            return Err(error);
        }
        let base = self.cluster.retry_backoff_base();
        c.retry_at = Instant::now()
            + resource_backoff(
                base,
                c.failures.saturating_sub(1).max(1),
                a.attempt_id ^ c.chunk_id,
            );
        match error {
            ProtoError::InsufficientMemory(_) if c.failures == 1 => c.retry_at = Instant::now(),
            ProtoError::InsufficientMemory(_)
            | ProtoError::ManifestMismatch(_)
            | ProtoError::Storage(_) => {}
            _ => return Err(error),
        }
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
    ) -> Result<(), ProtoError> {
        let (a, result) = done;
        let (response, stats) = match result {
            Err(_) => {
                if let Some(n) = self.cluster.nodes.lock().unwrap().get_mut(&a.worker)
                    && let Some(p) = n.pending.get_mut(&a.req_id)
                {
                    p.progress_tx = None;
                    n.send(MasterToWorker::Cancel { req_id: a.req_id });
                }
                return self.retry(
                    a,
                    ProtoError::Storage("worker chunk timeout".into()),
                    Default::default(),
                    false,
                    true,
                );
            }
            Ok(Err(_)) => {
                return self.retry(
                    a,
                    ProtoError::Storage("worker disconnected".into()),
                    Default::default(),
                    true,
                    false,
                );
            }
            Ok(Ok(reply)) => reply,
        };
        accounting.add(stats);
        let response = match response {
            Ok(o) => o,
            Err(e) => return self.retry(a, wire_error(e), stats, true, false),
        };
        self.context()?;
        input.validate(a.chunk.range.clone(), &response)?;
        let bytes = result_size(&response)?;
        let mut scheduler = self.cluster.scheduler.lock().unwrap();
        if !scheduler.settle(&a, stats, true, true) {
            return Ok(());
        }
        if !scheduler.batches[&a.batch_id].streaming && !scheduler.fits(self.workload, bytes, false)
        {
            return Err(ProtoError::TooLarge);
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
        if stats.completed_units > 0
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
    ) -> Result<bool, ProtoError> {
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
                return Err(ProtoError::Storage(format!(
                    "pinned worker {id} unavailable"
                )));
            }
            if pinned_worker.is_none() && !local && cluster.local_enabled() && !state.startup_failed
            {
                if let Err(e) = cluster.ensure_local(&self.drain).await {
                    if !capable && !cluster.cloud_enabled.load(Ordering::Acquire) {
                        return Err(e);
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
                        )));
                    }
                    return Err(ProtoError::CapabilityUnavailable(format!(
                        "no qworker supports {:?}{}",
                        payload.kind(),
                        if payload.requires_lightgbm() {
                            " with LightGBM"
                        } else {
                            ""
                        }
                    )));
                }
                if let Some(spec) = ordered_spec {
                    return Err(ProtoError::CapabilityUnavailable(format!(
                        "no qworker supports {:?}",
                        spec.kind
                    )));
                }
            }
            if !online && self.drain.load(Ordering::Acquire) {
                return Err(ProtoError::Cancelled);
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
        let mut state = self.worker_wait();
        let mut wait_tracker =
            ResourceWaitTracker::new(cluster.clone(), state.task, format!("{:?}:0", input.kind()));
        loop {
            while let Some(done) = tasks.try_join_next() {
                self.complete(
                    done.map_err(std::io::Error::other)?,
                    &input,
                    &mut output,
                    &mut accounting,
                )?;
            }
            accounting.flush();
            while let Some((end, worker, bytes, response)) = output.remove(&delivered) {
                if end <= delivered || end > input.len() {
                    return Err(ProtoError::Invalid("invalid chunk range"));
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
                    tx.send(Ok((start..end, worker, response, lease)))
                        .await
                        .map_err(|_| ProtoError::Cancelled)?;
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
                self.context()?;
                if delivered != input.len() || !output.is_empty() {
                    return Err(ProtoError::Invalid("incomplete batch"));
                }
                let _ = wait_tracker.update(None, now);
                return Ok((ticket, ordered));
            }
            if *cluster.closing.borrow() {
                return Err(ProtoError::Cancelled);
            }
            if pending {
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
                if let Some((a, rx)) = cluster.allocate(ticket.1, progress.clone())? {
                    state.set(None);
                    let _ = wait_tracker.update(None, Instant::now());
                    if let Err(e) = self.send(&input, &a) {
                        if let Some(n) = cluster.nodes.lock().unwrap().get_mut(&a.worker) {
                            n.complete(a.req_id, cluster.grace);
                            cluster.updates.send_replace(());
                        }
                        return Err(e);
                    }
                    let deadline = a.deadline;
                    #[cfg(test)]
                    let deadline = self.timeout.take().map_or(deadline, |d| Instant::now() + d);
                    tasks.spawn(async move {
                        let reply = tokio::time::timeout_at(deadline.into(), rx).await;
                        (a, reply)
                    });
                    tokio::task::yield_now().await;
                    continue;
                }
            } else {
                self.check_pinned(pinned_worker)?;
            }
            tokio::select! {
                Some(done)=tasks.join_next()=>self.complete(done.map_err(std::io::Error::other)?,&input,&mut output,&mut accounting)?,
                _=updates.changed()=>{},
                _=tokio::time::sleep(Duration::from_millis(100)),if pending=>{},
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
        let ticket = self.admit(input.clone(), None, true, None).await?;
        let mut next_ordered = 0usize;
        let mut delivered_count = 0usize;
        let cluster = &self.cluster;
        let mut updates = cluster.updates();
        let mut tasks = JoinSet::<AttemptResult>::new();
        let mut progress_tasks = JoinSet::<()>::new();
        let mut output = BTreeMap::new();
        let mut accounting = self.accounting(kind);
        let mut state = self.worker_wait();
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
                    ProducerMsg::Item { idx, req, bytes } => {
                        let work_units = req.estimated_units().max(1);
                        let mut scheduler = cluster.scheduler.lock().unwrap();
                        if let Some(ordered) = &input.ordered {
                            let mut guard = ordered.lock().unwrap();
                            guard.ready.insert(idx, (req, bytes));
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
                if let Err(err) = self.complete(done, &input, &mut output, &mut accounting) {
                    if matches!(err, ProtoError::Cancelled) || is_fatal_cancel {
                        return Err(ProtoError::Cancelled);
                    }
                    let freed = input.release_ordered_item(idx);
                    if let Some(b) = cluster.scheduler.lock().unwrap().batches.get_mut(&ticket.1) {
                        b.bytes = b.bytes.saturating_sub(freed);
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
                let _ = wait_tracker.update(None, now);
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
                .await?;
                wait_tracker.update(
                    state.reason.map(qsuite_storage::tasks::WaitReason::as_str),
                    now,
                )?;
                let (ptx, mut prx) = mpsc::unbounded_channel();
                if let Some((a, rx)) = cluster.allocate(ticket.1, Some(ptx))? {
                    state.set(None);
                    let _ = wait_tracker.update(None, Instant::now());
                    let idx = a.chunk.range.start;
                    let attempt_id = a.attempt_id;
                    active_attempts.insert(idx, attempt_id);
                    if let Err(e) = self.send(&input, &a) {
                        active_attempts.remove(&idx);
                        if let Some(n) = cluster.nodes.lock().unwrap().get_mut(&a.worker) {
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
                    let deadline = self.timeout.take().map_or(deadline, |d| Instant::now() + d);
                    tasks.spawn(async move {
                        let reply = tokio::time::timeout_at(deadline.into(), rx).await;
                        (a, reply)
                    });
                    tokio::task::yield_now().await;
                    continue;
                }
            }
            tokio::select! {
                Some(msg) = producer_rx.recv(), if !producer_closed => {
                    match msg {
                        ProducerMsg::Item { idx, req, bytes } => {
                            let work_units = req.estimated_units().max(1);
                            let mut scheduler = cluster.scheduler.lock().unwrap();
                            if let Some(ordered) = &input.ordered {
                                let mut guard = ordered.lock().unwrap();
                                guard.ready.insert(idx, (req, bytes));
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
                    if let Err(err) = self.complete(done, &input, &mut output, &mut accounting) {
                        if matches!(err, ProtoError::Cancelled) || is_fatal_cancel {
                            return Err(ProtoError::Cancelled);
                        }
                        let freed = input.release_ordered_item(idx);
                        if let Some(b) = cluster.scheduler.lock().unwrap().batches.get_mut(&ticket.1) {
                            b.bytes = b.bytes.saturating_sub(freed);
                        }
                        item_errors.insert(idx, err);
                    }
                }
                _ = updates.changed() => {},
                _ = tokio::time::sleep(Duration::from_millis(100)), if pending => {},
            }
        }
    }
}
pub(crate) struct ClusterComputeBackend {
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
        fork.dispatch.epoch = self.dispatch.epoch;
        fork.dispatch.manifest = self.dispatch.manifest.clone();
        fork.dispatch.manifest_pin = self.dispatch.manifest_pin.clone();
        fork.dispatch.scope = self.dispatch.scope.clone();
        fork
    }
    #[cfg(test)]
    pub(super) fn expire_first_attempt(&mut self) {
        self.dispatch.timeout = Some(Duration::from_millis(20));
    }
    pub(crate) fn new(
        cluster: Arc<WorkerCluster>,
        workload: WorkloadId,
        cancel: watch::Receiver<bool>,
        drain: Arc<AtomicBool>,
    ) -> Self {
        Self {
            runtime: None,
            dispatch: Dispatch {
                cluster,
                workload,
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
    pub(crate) fn with_on_waiting(mut self, callback: Box<dyn Fn(bool) + Send + Sync>) -> Self {
        self.dispatch.on_waiting = Some(callback.into());
        self
    }
    async fn finalize(
        &mut self,
        batch: FinalizeRoundBatch,
        pinned_worker: Option<u64>,
    ) -> Result<ComputeResponse, ProtoError> {
        self.dispatch.check_pinned(pinned_worker)?;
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
            let frame = MasterToWorker::Request {
                req_id,
                manifest_id: None,
                estimated_core_secs: None,
                payload: ComputeRequest::FinalizeRound(req),
            }
            .encode()?;
            let (reply, rx) = oneshot::channel();
            let mut nodes = cluster.nodes.lock().unwrap();
            let Some(n) = nodes
                .get_mut(&id)
                .filter(|n| pinned_worker.is_none() || n.usable(cluster.local_enabled()))
                .filter(|n| n.control.send((0, WsMessage::Binary(frame))).is_ok())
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
                    workload: self.dispatch.workload,
                    progress_tx: None,
                    reply,
                    load: None,
                },
            );
            let cluster = cluster.clone();
            tasks.spawn(async move {
                match timeout(Duration::from_secs(60), rx).await {
                    Ok(Ok(reply)) => Ok(Some(reply)),
                    Ok(Err(_)) if pinned_worker.is_some() => Err(ProtoError::Storage(format!(
                        "pinned worker {id} unavailable"
                    ))),
                    Ok(Err(_)) => Ok(None),
                    Err(_) => {
                        if let Some(n) = cluster.nodes.lock().unwrap().get_mut(&id) {
                            n.complete(req_id, cluster.grace);
                            cluster.updates.send_replace(());
                        }
                        Err(ProtoError::Storage("finalize timed out".into()))
                    }
                }
            });
        }
        while let Some(out) = tasks.join_next().await {
            if let Some((result, stats)) = out.map_err(std::io::Error::other)?? {
                accounting.add(stats);
                result.map_err(wire_error)?;
            }
        }
        self.finalized = true;
        self.dispatch.affinity = None;
        Ok(ComputeResponse::RoundFinalized)
    }
    #[cfg(test)]
    pub(super) async fn compute(
        &mut self,
        req: ComputeRequest,
        progress_tx: Option<mpsc::UnboundedSender<KernelProgress>>,
    ) -> Result<ComputeResponse, ProtoError> {
        self.compute_on(req, None, progress_tx).await
    }
    pub(super) async fn compute_on(
        &mut self,
        req: ComputeRequest,
        pinned_worker: Option<u64>,
        progress_tx: Option<mpsc::UnboundedSender<KernelProgress>>,
    ) -> Result<ComputeResponse, ProtoError> {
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
                self.dispatch.scope = bt.affinity_scope();
            }
            ComputeRequest::ExportFactorScores(ex) => {
                self.dispatch.scope = ex.affinity_scope();
            }
            _ => {}
        }
        let input = Arc::new(Input::new(req, self.dispatch.manifest.clone())?);
        let (_ticket, results) = self
            .dispatch
            .run(input.clone(), pinned_worker, None, None, progress_tx)
            .await?;
        let mut best = 0;
        let mut responses = Vec::new();
        for (id, out) in results {
            self.observe_response(id, &out, &mut best);
            responses.push(out)
        }
        input.merge(responses)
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
    fn ensure_manifest_pinned(&mut self) -> Result<(), ProtoError> {
        if self.dispatch.manifest_pin.is_some() {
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
        let (run_epoch, _) = self.dispatch.context()?;
        self.dispatch.epoch = Some(run_epoch);
        let existing: Option<String> = cluster
            .pool
            .read()
            .query_row(
                "SELECT snapshot_ref FROM task_checkpoints WHERE task_id = ?1",
                [task_id],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| ProtoError::Storage(e.to_string()))?
            .flatten();
        if let Some(raw) = existing {
            let id = qsuite_store::normalize_manifest_id(&raw)
                .map_err(|e| ProtoError::ManifestMismatch(e.to_string()))?;
            store
                .resolve_manifest_bytes(&id)
                .map_err(|e| ProtoError::ManifestMismatch(e.to_string()))?;
            let pin = cluster.pin_manifest(id.clone());
            self.dispatch.manifest = Some(id);
            self.dispatch.manifest_pin = Some(Arc::new(pin));
            return Ok(());
        }
        let bound: Result<Option<(String, ManifestPin)>, ProtoError> = store
            .with_market_read_lock(|| -> std::result::Result<Result<Option<(String, ManifestPin)>, ProtoError>, qsuite_store::StoreError> {
                let Some(current_id) = store.current_manifest_id()? else {
                    return Ok(Ok(None));
                };
                let mut pin = cluster.pin_manifest(current_id.clone());
                let result = cluster.pool.write_tx(|tx| -> Result<String, JobsError> {
                    let task = TaskStore::get_task_in(tx, task_id)?
                        .ok_or(qsuite_storage::StorageError::TaskConflict(task_id))?;
                    if task.run_epoch != run_epoch || task.status != TaskStatus::Running {
                        return Err(qsuite_storage::StorageError::TaskConflict(task_id).into());
                    }
                    let existing_cp = TaskStore::get_checkpoint_in(tx, task_id)?;
                    if let Some(raw) = existing_cp.as_ref().and_then(|cp| cp.snapshot_ref.as_deref()) {
                        return Ok(raw.to_owned());
                    }
                    let cursor = if existing_cp.is_some() {
                        "{}".to_owned()
                    } else {
                        crate::manager::tasks::initial_checkpoint_cursor_in(tx, task_id, task.kind)?
                    };
                    let now = crate::store::timestamp(Utc::now());
                    Ok(TaskStore::bind_task_snapshot_in(
                        tx,
                        task_id,
                        run_epoch,
                        &current_id,
                        &cursor,
                        &now,
                    )?)
                });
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
                    pin = cluster.pin_manifest(bound_id.clone());
                }
                Ok(Ok(Some((bound_id, pin))))
            })
            .map_err(|e| ProtoError::Storage(e.to_string()))?;
        match bound? {
            Some((id, pin)) => {
                self.dispatch.manifest = Some(id);
                self.dispatch.manifest_pin = Some(Arc::new(pin));
            }
            None => {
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
                    Ok(_) = cancel.wait_for(|v| *v) => {},
                    _ = work => {}
                }
            })
        };
        let mut cancel = self.cancel.clone();
        let mut best = 0;
        let mut delivered = 0;
        let result = loop {
            if stop.load(Ordering::Acquire) {
                break Err(ProtoError::Cancelled);
            }
            let next = handle.block_on(async {
                tokio::select! {
                    biased;
                    Ok(_) = cancel.wait_for(|v| *v) => Err(ProtoError::Cancelled),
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
                        Err(e) => break Err(e),
                    }
                }
            }
        };
        abort.store(true, Ordering::Release);
        notify.notify_waiters();
        drop(rx);
        let joined = handle.block_on(producer);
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
        self.ensure_manifest_pinned()?;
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
                    Ok(_) = cancel.wait_for(|v| *v) => {},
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
                let idx = next_build;
                match source.build_request(idx) {
                    Ok(req) => match OrderedStreamInput::payload_bytes(&req) {
                        Ok(bytes) => {
                            if prod_tx
                                .try_send(ProducerMsg::Item { idx, req, bytes })
                                .is_ok()
                            {
                                next_build += 1;
                                produced_bytes_window = produced_bytes_window.saturating_add(bytes);
                            } else {
                                break;
                            }
                        }
                        Err(e) => {
                            let _ = prod_tx.try_send(ProducerMsg::Error(e));
                            producer_done = true;
                            break;
                        }
                    },
                    Err(e) => {
                        let _ = prod_tx.try_send(ProducerMsg::Error(e));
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
                    Ok(_) = cancel.wait_for(|v| *v) => Err(ProtoError::Cancelled),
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
            self.ensure_manifest_pinned()?;
        }
        let runtime = self.runtime.clone();
        let _enter = runtime.as_ref().map(|h| h.enter());
        let cancel = self.cancel.clone();
        let execute = async {
            let Some(callback) = on_progress else {
                return self.compute_on(req, pinned_worker, None).await;
            };
            let (tx, mut rx) = mpsc::unbounded_channel();
            let compute = self.compute_on(req, pinned_worker, Some(tx));
            tokio::pin!(compute);
            let mut report = |p| {
                callback(p);
                if stop.load(Ordering::Acquire) {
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
        run_until_cancelled(cancel, stop, execute)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct ScreenWorkerRank {
    untried: bool,
    is_idle: bool,
    has_free_threads: bool,
    not_pressured: bool,
    fits_cache: bool,
    multi_thread: bool,
    warm_exact: bool,
    warm_delta: bool,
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
        warm_exact: !force_passthrough && warm_exact && fits_cache,
        warm_delta: !force_passthrough && warm_delta && fits_cache,
        is_remote: node.remote(),
        effective_threads,
        reverse_active_threads: std::cmp::Reverse(active_threads),
        reverse_pending_load: std::cmp::Reverse(pending_load),
        reverse_worker_id: std::cmp::Reverse(wid),
    }
}

fn run_until_cancelled<T>(
    mut cancel: watch::Receiver<bool>,
    stop: &AtomicBool,
    execute: impl Future<Output = Result<T, ProtoError>>,
) -> Result<T, ProtoError> {
    if stop.load(Ordering::Acquire) {
        return Err(ProtoError::Cancelled);
    }
    tokio::runtime::Handle::current().block_on(async {
        tokio::select! {
            biased;
            Ok(_) = cancel.wait_for(|v| *v) => Err(ProtoError::Cancelled),
            result = execute => result,
        }
    })
}

impl KernelBackend for ClusterComputeBackend {
    fn execute_exact_stream(
        &mut self,
        stop: &AtomicBool,
        feed: &mut ExactFeed<'_>,
    ) -> Result<(), ProtoError> {
        use std::collections::VecDeque;
        self.ensure_manifest_pinned()?;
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
                            Ok(_) = cancel.wait_for(|v| *v) => Err(ProtoError::Cancelled),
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
        if stop.load(Ordering::Acquire) || *self.cancel.borrow() {
            return Err(ProtoError::Cancelled);
        }
        self.ensure_manifest_pinned()?;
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
        let local = cluster.local_enabled();
        let handle = self
            .runtime
            .clone()
            .unwrap_or_else(tokio::runtime::Handle::current);
        let mut state = self.dispatch.worker_wait();
        let mut seen_chunks = HashSet::<(i64, u32, usize, usize, u64, u64)>::new();

        struct ShardState {
            shard: LogicalScreenShard,
            key: String,
            rep_budget: usize,
            force_passthrough: bool,
            retries: usize,
            tried_workers: HashSet<u64>,
            // Active full-sync frame state when streaming frames on one worker.
            active_worker: Option<(u64, String, bool, u64)>,
            ids: Option<Vec<i64>>,
            offset: usize,
            frame_base: u64,
            frame_intra: bool,
            frame_chunks: Vec<LogicalScreenChunk>,
            done: bool,
        }

        struct ScreenTaskResult {
            shard_idx: usize,
            worker_id: u64,
            session_id: String,
            cacheable: bool,
            attempt_id: u64,
            was_delta: bool,
            next_offset: usize,
            next_rev: u64,
            is_final: bool,
            result: Result<Vec<(u64, ComputeResponse)>, ProtoError>,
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
            let mut worker_cache_used = HashMap::<u64, u64>::new();
            let mut intra_owner_shard =
                req.include_intra_candidates.then(|| req.shards[0].shard_id);
            let mut shards: Vec<ShardState> = req
                .shards
                .iter()
                .map(|shard| {
                    let key = screen_bucket_key(
                        &req.domain,
                        &req.fp_config_hash,
                        shard.shard_id,
                        shard.total_shards,
                    );
                    ShardState {
                        shard: shard.clone(),
                        key,
                        rep_budget: base_rep_budget,
                        force_passthrough: false,
                        retries: 0,
                        tried_workers: HashSet::new(),
                        active_worker: None,
                        ids: None,
                        offset: 0,
                        frame_base: 0,
                        frame_intra: false,
                        frame_chunks: Vec::new(),
                        done: false,
                    }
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
                                  attempt_id: u64,
                                  was_delta: bool,
                                  next_offset: usize,
                                  next_rev: u64,
                                  is_final: bool,
                                  batch: CurateScreenBatch|
             -> Result<(), ProtoError> {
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
                            Ok(_) = cancel.wait_for(|v| *v) => Err(ProtoError::Cancelled),
                            out = dispatch.run(input, Some(worker_id), Some(group_id), None, None) => {
                                out.map(|(_, results)| results)
                            }
                        };
                        ScreenTaskResult {
                            shard_idx,
                            worker_id,
                            session_id,
                            cacheable,
                            attempt_id,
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

                    // Assign pending shards that are not yet in flight to idle eligible workers.
                    let mut dispatched_any = false;
                    while let Some(pending_idx) =
                        (0..shards.len()).find(|&i| !shards[i].done && !inflight.contains(&i))
                    {
                        let shard_info = &shards[pending_idx];
                        let pick = {
                            let nodes = cluster.nodes.lock().unwrap();
                            let eligible = dedup_workers(&nodes, local, ComputeKind::CurateScreen);
                            let revs = cluster.screen_revisions.lock().unwrap();
                            let mut ranked = Vec::new();
                            for (&wid, n) in nodes.iter() {
                                if !eligible(n) || busy_workers.contains(&wid) {
                                    continue;
                                }
                                let rev_key = (
                                    wid,
                                    n.hello.session_id.clone(),
                                    req.domain.clone(),
                                    shard_info.key.clone(),
                                );
                                let cached_rev = revs.get(&rev_key).copied();
                                let warm_exact =
                                    cached_rev == Some(shard_info.shard.target_revision);
                                let warm_delta = cached_rev.is_some_and(|r| {
                                    provider.delta_for(shard_info.shard.shard_id, r).is_some()
                                });
                                let safe_mb = if n.telemetry.memory_safe_limit_mb > 0 {
                                    n.telemetry.memory_safe_limit_mb
                                } else {
                                    n.hello.memory_limit_mb.max(512)
                                };
                                let budget = screen_cache_budget_bytes(
                                    n.hello.dedup_cache_limit_mb.saturating_mul(1024 * 1024),
                                    safe_mb,
                                    n.telemetry.memory_pressure,
                                );
                                let used = worker_cache_used.get(&wid).copied().unwrap_or(0);
                                let fits_cache = budget > 0
                                    && used.saturating_add(shard_info.shard.estimated_bytes)
                                        <= budget;
                                let untried = !shard_info.tried_workers.contains(&wid);
                                let rank = rank_screen_worker(
                                    wid,
                                    n,
                                    untried,
                                    shard_info.force_passthrough,
                                    warm_exact,
                                    warm_delta,
                                    fits_cache,
                                );
                                ranked.push((
                                    wid,
                                    n.hello.session_id.clone(),
                                    cached_rev,
                                    fits_cache,
                                    rank,
                                ));
                            }
                            if let Some((wid, session_id, cached_rev, fits_cache, rank)) =
                                ranked.into_iter().max_by_key(|x| x.4)
                            {
                                // Wait for an in-flight shard of this wave instead of pinning
                                // another shard onto a saturated worker.
                                if !rank.is_idle && !rank.has_free_threads && !inflight.is_empty() {
                                    Ok(None)
                                } else {
                                    Ok(Some((wid, session_id, cached_rev, fits_cache)))
                                }
                            } else if busy_workers.is_empty()
                                && nodes.values().any(|n| n.usable(local))
                            {
                                Err(ProtoError::CapabilityUnavailable(
                                    "no qworker supports CurateScreen".into(),
                                ))
                            } else {
                                Ok(None)
                            }
                        }?;

                        let Some((worker_id, session_id, known_rev, fits_cache)) = pick else {
                            break;
                        };
                        state.set(None);
                        let cacheable = shards[pending_idx].shard.target_revision != 0
                            && !shards[pending_idx].force_passthrough
                            && fits_cache;
                        let attempt_id = cluster.next_id();
                        let s = &mut shards[pending_idx];
                        let is_intra_owner = intra_owner_shard == Some(s.shard.shard_id);

                        // 1. Try warm bucket probe or single-frame delta when cacheable.
                        let candidate_base = known_rev.or(s.shard.probe_base_revision);
                        let mut launched = false;
                        if cacheable
                            && let Some(base_rev) = candidate_base.filter(|&r| r != 0)
                            && let Some(delta) = if base_rev == s.shard.target_revision {
                                Some(ScreenShardDelta {
                                    base_revision: base_rev,
                                    added_ids: Vec::new(),
                                    removed_ids: Vec::new(),
                                })
                            } else {
                                provider.delta_for(s.shard.shard_id, base_rev)
                            }
                        {
                            let delta_chunk = if delta.added_ids.is_empty() {
                                Some(ScreenRepChunk::default())
                            } else {
                                match provider.load_reps(
                                    &delta.added_ids,
                                    s.rep_budget,
                                    s.rep_budget,
                                    stop,
                                ) {
                                    Ok((consumed, chunk)) if consumed == delta.added_ids.len() => {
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
                                    bucket_key: Some(s.key.clone()),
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
                                    removed_rep_ids: delta.removed_ids,
                                    candidates,
                                    blobs: chunk.blobs,
                                };
                                dispatch_frame(
                                    self,
                                    &mut tasks,
                                    pending_idx,
                                    worker_id,
                                    session_id.clone(),
                                    cacheable,
                                    attempt_id,
                                    true,
                                    0,
                                    s.shard.target_revision,
                                    true,
                                    batch,
                                )?;
                                inflight.insert(pending_idx);
                                busy_workers.insert(worker_id);
                                dispatched_any = true;
                                launched = true;
                            }
                        }

                        if launched {
                            continue;
                        }

                        // 2. Otherwise start full-sync Frame stream on this worker.
                        let ids =
                            provider.full_ids(s.shard.shard_id, 0..s.shard.representative_count)?;
                        if ids.is_empty() {
                            let mut blobs = Vec::new();
                            let candidates = append_candidate_slice(
                                cand_slice,
                                &req.candidate_blobs,
                                &mut blobs,
                            )?;
                            let new_rev = if cacheable {
                                s.shard.target_revision
                            } else {
                                0
                            };
                            let batch = CurateScreenBatch {
                                bucket_key: Some(s.key.clone()),
                                include_intra_candidates: is_intra_owner,
                                scope: ScreenScope::Frame,
                                fp_config_hash: req.fp_config_hash.clone(),
                                threshold: req.threshold,
                                signed: req.signed,
                                fp: req.fp.clone(),
                                base_revision: 0,
                                new_revision: new_rev,
                                representative_count: 0,
                                added_reps: Vec::new(),
                                removed_rep_ids: Vec::new(),
                                candidates,
                                blobs,
                            };
                            dispatch_frame(
                                self,
                                &mut tasks,
                                pending_idx,
                                worker_id,
                                session_id,
                                cacheable,
                                attempt_id,
                                false,
                                0,
                                new_rev,
                                true,
                                batch,
                            )?;
                            inflight.insert(pending_idx);
                            busy_workers.insert(worker_id);
                            dispatched_any = true;
                        } else {
                            let (consumed, mut chunk) =
                                provider.load_reps(&ids, s.rep_budget, s.rep_budget, stop)?;
                            if consumed == 0 {
                                return Err(ProtoError::TooLarge);
                            }
                            let last = consumed >= ids.len();
                            let new_rev = if !cacheable {
                                0
                            } else if last {
                                s.shard.target_revision
                            } else {
                                partial_screen_revision(0, s.shard.target_revision, &chunk.reps)
                            };
                            let candidates = append_candidate_slice(
                                cand_slice,
                                &req.candidate_blobs,
                                &mut chunk.blobs,
                            )?;
                            let batch = CurateScreenBatch {
                                bucket_key: Some(s.key.clone()),
                                include_intra_candidates: is_intra_owner,
                                scope: ScreenScope::Frame,
                                fp_config_hash: req.fp_config_hash.clone(),
                                threshold: req.threshold,
                                signed: req.signed,
                                fp: req.fp.clone(),
                                base_revision: 0,
                                new_revision: new_rev,
                                representative_count: consumed,
                                added_reps: chunk.reps,
                                removed_rep_ids: Vec::new(),
                                candidates,
                                blobs: chunk.blobs,
                            };
                            s.active_worker =
                                Some((worker_id, session_id.clone(), cacheable, attempt_id));
                            s.ids = Some(ids);
                            s.offset = 0;
                            s.frame_base = 0;
                            s.frame_intra = is_intra_owner;
                            s.frame_chunks.clear();
                            dispatch_frame(
                                self,
                                &mut tasks,
                                pending_idx,
                                worker_id,
                                session_id,
                                cacheable,
                                attempt_id,
                                false,
                                consumed,
                                new_rev,
                                last,
                                batch,
                            )?;
                            inflight.insert(pending_idx);
                            busy_workers.insert(worker_id);
                            dispatched_any = true;
                        }
                    }

                    if !dispatched_any && tasks.is_empty() {
                        let online = handle.block_on(
                            self.dispatch
                                .workers_ready(&mut state, None, None, None, None, false, false),
                        )?;
                        if online {
                            continue;
                        }
                        let mut updates = cluster.updates();
                        let mut cancel = self.cancel.clone();
                        handle.block_on(async {
                            tokio::select! {
                                biased;
                                Ok(_) = cancel.wait_for(|v| *v) => {},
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
                            Ok(_) = cancel.wait_for(|v| *v) => None,
                            Some(joined) = tasks.join_next() => Some(Some(joined)),
                            _ = updates.changed(), if inflight.len() < shards.len() => Some(None),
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
                    let attempt_id = res.attempt_id;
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
                                _ => Err(ProtoError::Invalid("curation screen response")),
                            }
                        }
                        Err(e) => Err(e),
                    };

                    let s = &mut shards[shard_idx];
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
                            if res.is_final {
                                if intra_owner_shard == Some(s.shard.shard_id) {
                                    intra_owner_shard = None;
                                }
                                let dedup_key = (
                                    run_epoch,
                                    s.shard.shard_id,
                                    cand_range.start,
                                    cand_range.end,
                                    s.shard.target_revision,
                                    attempt_id,
                                );
                                let mut to_emit = std::mem::take(&mut s.frame_chunks);
                                to_emit.push(chunk);
                                s.active_worker = None;
                                s.ids = None;
                                s.offset = 0;
                                s.frame_base = 0;
                                s.frame_intra = false;
                                if seen_chunks.insert(dedup_key) {
                                    for c in to_emit {
                                        if on_chunk(c)? == StreamDecision::Stop {
                                            return Ok(());
                                        }
                                    }
                                }
                                if cacheable {
                                    cluster.screen_revisions.lock().unwrap().insert(
                                        (worker_id, session_id, req.domain.clone(), s.key.clone()),
                                        s.shard.target_revision,
                                    );
                                    *worker_cache_used.entry(worker_id).or_default() +=
                                        s.shard.estimated_bytes;
                                }
                                s.done = true;
                            } else {
                                // Intermediate full-sync frame succeeded: send the next frame on the same worker.
                                s.frame_intra = false;
                                s.frame_base = res.next_rev;
                                s.offset = res.next_offset;
                                s.frame_chunks.push(chunk);
                                let Some(ids) = s.ids.as_ref() else {
                                    return Err(ProtoError::Invalid("missing shard frame ids"));
                                };
                                let (consumed, mut next_chunk) = match provider.load_reps(
                                    &ids[s.offset..],
                                    s.rep_budget,
                                    s.rep_budget,
                                    stop,
                                ) {
                                    Ok(pair) => pair,
                                    Err(ProtoError::Cancelled) => {
                                        return Err(ProtoError::Cancelled);
                                    }
                                    Err(e) if s.retries < 4 => {
                                        s.retries += 1;
                                        s.active_worker = None;
                                        s.ids = None;
                                        s.offset = 0;
                                        s.frame_base = 0;
                                        s.frame_chunks.clear();
                                        s.tried_workers.insert(worker_id);
                                        if matches!(e, ProtoError::InsufficientMemory(_)) {
                                            s.force_passthrough = true;
                                            s.rep_budget = (s.rep_budget / 2).max(1);
                                            if s.rep_budget == 1 {
                                                return Err(e);
                                            }
                                        }
                                        continue;
                                    }
                                    Err(e) => return Err(e),
                                };
                                if consumed == 0 {
                                    return Err(ProtoError::TooLarge);
                                }
                                let last = s.offset + consumed >= ids.len();
                                let new_rev = if !cacheable {
                                    0
                                } else if last {
                                    s.shard.target_revision
                                } else {
                                    partial_screen_revision(
                                        s.frame_base,
                                        s.shard.target_revision,
                                        &next_chunk.reps,
                                    )
                                };
                                let candidates = append_candidate_slice(
                                    cand_slice,
                                    &req.candidate_blobs,
                                    &mut next_chunk.blobs,
                                )?;
                                let batch = CurateScreenBatch {
                                    bucket_key: Some(s.key.clone()),
                                    include_intra_candidates: false,
                                    scope: ScreenScope::Frame,
                                    fp_config_hash: req.fp_config_hash.clone(),
                                    threshold: req.threshold,
                                    signed: req.signed,
                                    fp: req.fp.clone(),
                                    base_revision: if cacheable { s.frame_base } else { 0 },
                                    new_revision: new_rev,
                                    representative_count: consumed,
                                    added_reps: next_chunk.reps,
                                    removed_rep_ids: Vec::new(),
                                    candidates,
                                    blobs: next_chunk.blobs,
                                };
                                dispatch_frame(
                                    self,
                                    &mut tasks,
                                    shard_idx,
                                    worker_id,
                                    session_id,
                                    cacheable,
                                    attempt_id,
                                    false,
                                    s.offset + consumed,
                                    new_rev,
                                    last,
                                    batch,
                                )?;
                                inflight.insert(shard_idx);
                                busy_workers.insert(worker_id);
                            }
                        }
                        Ok(CurateScreenOutput::NeedsFullSync) if res.was_delta => {
                            cluster.screen_revisions.lock().unwrap().remove(&(
                                worker_id,
                                session_id.clone(),
                                req.domain.clone(),
                                s.key.clone(),
                            ));
                            s.active_worker = None;
                            s.ids = None;
                            s.offset = 0;
                            s.frame_base = 0;
                            s.frame_chunks.clear();
                            // Immediately fall back to full sync for this shard on an eligible worker.
                            let ids = provider
                                .full_ids(s.shard.shard_id, 0..s.shard.representative_count)?;
                            let is_intra_owner = intra_owner_shard == Some(s.shard.shard_id);
                            if ids.is_empty() {
                                let mut blobs = Vec::new();
                                let candidates = append_candidate_slice(
                                    cand_slice,
                                    &req.candidate_blobs,
                                    &mut blobs,
                                )?;
                                let new_rev = if cacheable {
                                    s.shard.target_revision
                                } else {
                                    0
                                };
                                let batch = CurateScreenBatch {
                                    bucket_key: Some(s.key.clone()),
                                    include_intra_candidates: is_intra_owner,
                                    scope: ScreenScope::Frame,
                                    fp_config_hash: req.fp_config_hash.clone(),
                                    threshold: req.threshold,
                                    signed: req.signed,
                                    fp: req.fp.clone(),
                                    base_revision: 0,
                                    new_revision: new_rev,
                                    representative_count: 0,
                                    added_reps: Vec::new(),
                                    removed_rep_ids: Vec::new(),
                                    candidates,
                                    blobs,
                                };
                                dispatch_frame(
                                    self, &mut tasks, shard_idx, worker_id, session_id, cacheable,
                                    attempt_id, false, 0, new_rev, true, batch,
                                )?;
                                inflight.insert(shard_idx);
                                busy_workers.insert(worker_id);
                            } else {
                                let (consumed, mut chunk) =
                                    provider.load_reps(&ids, s.rep_budget, s.rep_budget, stop)?;
                                if consumed == 0 {
                                    return Err(ProtoError::TooLarge);
                                }
                                let last = consumed >= ids.len();
                                let new_rev = if !cacheable {
                                    0
                                } else if last {
                                    s.shard.target_revision
                                } else {
                                    partial_screen_revision(0, s.shard.target_revision, &chunk.reps)
                                };
                                let candidates = append_candidate_slice(
                                    cand_slice,
                                    &req.candidate_blobs,
                                    &mut chunk.blobs,
                                )?;
                                let batch = CurateScreenBatch {
                                    bucket_key: Some(s.key.clone()),
                                    include_intra_candidates: is_intra_owner,
                                    scope: ScreenScope::Frame,
                                    fp_config_hash: req.fp_config_hash.clone(),
                                    threshold: req.threshold,
                                    signed: req.signed,
                                    fp: req.fp.clone(),
                                    base_revision: 0,
                                    new_revision: new_rev,
                                    representative_count: consumed,
                                    added_reps: chunk.reps,
                                    removed_rep_ids: Vec::new(),
                                    candidates,
                                    blobs: chunk.blobs,
                                };
                                s.active_worker =
                                    Some((worker_id, session_id.clone(), cacheable, attempt_id));
                                s.ids = Some(ids);
                                s.offset = 0;
                                s.frame_base = 0;
                                s.frame_intra = is_intra_owner;
                                dispatch_frame(
                                    self, &mut tasks, shard_idx, worker_id, session_id, cacheable,
                                    attempt_id, false, consumed, new_rev, last, batch,
                                )?;
                                inflight.insert(shard_idx);
                                busy_workers.insert(worker_id);
                            }
                        }
                        Ok(_) => {
                            return Err(ProtoError::Invalid("curation screen response"));
                        }
                        Err(ProtoError::Cancelled) => return Err(ProtoError::Cancelled),
                        Err(ProtoError::InsufficientMemory(msg)) if s.retries < 4 => {
                            s.retries += 1;
                            s.force_passthrough = true;
                            s.rep_budget = (s.rep_budget / 2).max(1);
                            s.tried_workers.insert(worker_id);
                            s.active_worker = None;
                            s.ids = None;
                            s.offset = 0;
                            s.frame_base = 0;
                            s.frame_chunks.clear();
                            if s.rep_budget == 1 {
                                return Err(ProtoError::InsufficientMemory(msg));
                            }
                        }
                        Err(ProtoError::Storage(_) | ProtoError::DrainingRejected)
                            if s.retries < 4 =>
                        {
                            s.retries += 1;
                            s.tried_workers.insert(worker_id);
                            s.active_worker = None;
                            s.ids = None;
                            s.offset = 0;
                            s.frame_base = 0;
                            s.frame_chunks.clear();
                            cluster.screen_revisions.lock().unwrap().remove(&(
                                worker_id,
                                session_id,
                                req.domain.clone(),
                                s.key.clone(),
                            ));
                        }
                        Err(other) => return Err(other),
                    }
                }
            })();

            handle.block_on(tasks.shutdown());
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
                            Ok(_) = cancel.wait_for(|v| *v) => Err(ProtoError::Cancelled),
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
                self.ensure_manifest_pinned()?;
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
