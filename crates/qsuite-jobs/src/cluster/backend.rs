use super::*;
use super::{
    batch::{Input, result_size},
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
}
impl Drop for ChunkLease {
    fn drop(&mut self) {
        let mut scheduler = self.cluster.scheduler.lock().unwrap();
        if let Some(b) = scheduler.batches.get_mut(&self.batch_id) {
            b.bytes = b.bytes.saturating_sub(self.bytes);
            b.buffered_result_bytes = b.buffered_result_bytes.saturating_sub(self.bytes);
        }
        self.cluster.updates.send_replace(());
    }
}

type StreamChunk = Result<(Range<usize>, u64, ComputeResponse, ChunkLease), ProtoError>;
type ReadyChunks = BTreeMap<usize, (usize, u64, usize, ComputeResponse)>;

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
    reason: Option<&'static str>,
    startup_failed: bool,
}

impl WorkerWait {
    fn set(&mut self, next: Option<&'static str>) {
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

    fn persist(&self, prev: Option<&'static str>, next: Option<&'static str>) {
        let Some((task_id, run_epoch)) = self.task else {
            return;
        };
        let now = crate::store::timestamp(Utc::now());
        if let Err(error) = self
            .cluster
            .pool
            .write_tx(|tx| -> qsuite_storage::Result<()> {
                match next {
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
                            rusqlite::params![now, task_id, run_epoch, prev],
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

fn wire_error(e: ComputeErrorWire) -> ProtoError {
    match e.kind {
        ErrorKind::Cancelled => ProtoError::Cancelled,
        ErrorKind::DrainingRejected => ProtoError::DrainingRejected,
        ErrorKind::InsufficientMemory => ProtoError::InsufficientMemory(e.message),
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
                .is_some_and(|n| n.usable(self.cluster.local_limit() > 0))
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
                if scheduler.fits(self.workload, input.bytes, true) {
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
    ) -> Result<(), ProtoError> {
        let mut s = self.cluster.scheduler.lock().unwrap();
        if !s.settle(&a, stats, false) {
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
        c.failures += 1;
        c.avoid = Some(a.worker);
        c.memory_retry = matches!(error, ProtoError::InsufficientMemory(_));
        if c.memory_retry {
            let bumped = a.memory.saturating_mul(5).div_ceil(4);
            c.min_memory_mb = c.min_memory_mb.max(bumped);
        }
        if c.memory_retry || matches!(error, ProtoError::TooLarge) {
            let mid = batch.input.split_point(&c.range);
            let try_larger = c.memory_retry && c.failures == 1 && mid.is_some() && {
                let local = self.cluster.local_limit() > 0;
                self.cluster.nodes.lock().unwrap().values().any(|n| {
                    n.usable(local)
                        && n.hello.memory_limit_mb > a.memory
                        && !n.telemetry.memory_pressure
                        && n.hello.capabilities.supports(&batch.input.payload)
                })
            };
            tracing::warn!(task_id = ?self.workload.task_id(), worker = a.worker,
                kind = ?batch.input.payload.kind(), range = ?c.range, attempt = c.failures,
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
        c.retry_at = Instant::now() + Duration::from_millis(100 << (c.failures - 1));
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
                );
            }
            Ok(Err(_)) => {
                return self.retry(
                    a,
                    ProtoError::Storage("worker disconnected".into()),
                    Default::default(),
                );
            }
            Ok(Ok(reply)) => reply,
        };
        accounting.add(stats);
        let response = match response {
            Ok(o) => o,
            Err(e) => return self.retry(a, wire_error(e), stats),
        };
        self.context()?;
        input.validate(a.chunk.range.clone(), &response)?;
        let bytes = result_size(&response)?;
        let mut scheduler = self.cluster.scheduler.lock().unwrap();
        if !scheduler.settle(&a, stats, true) {
            return Ok(());
        }
        if !scheduler.batches[&a.batch_id].streaming && !scheduler.fits(self.workload, bytes, false)
        {
            return Err(ProtoError::TooLarge);
        }
        let b = scheduler.batches.get_mut(&a.batch_id).unwrap();
        b.bytes += bytes;
        if b.streaming {
            b.buffered_result_bytes += bytes;
        }
        if stats.completed_units > 0
            && stats.completed_units == response.completed_units(input.work_units)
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

    async fn workers_ready(
        &self,
        state: &mut WorkerWait,
        pinned_worker: Option<u64>,
        payload: Option<&ComputeRequest>,
        waiting_for_memory: bool,
    ) -> Result<bool, ProtoError> {
        let cluster = &self.cluster;
        loop {
            self.check_drain()?;
            let (local, online, capable) = {
                let nodes = cluster.nodes.lock().unwrap();
                let local_enabled = cluster.local_limit() > 0;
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
                        if payload.is_none_or(|req| n.hello.capabilities.supports(req)) {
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
            if pinned_worker.is_none()
                && !local
                && cluster.local_limit() > 0
                && !state.startup_failed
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
                        && (cluster.local_limit() == 0 || state.startup_failed)))
                && let Some(payload) = payload
            {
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
            if !online && self.drain.load(Ordering::Acquire) {
                return Err(ProtoError::Cancelled);
            }
            let reason = if !online || !capable {
                Some("worker")
            } else if waiting_for_memory {
                Some("memory")
            } else {
                None
            };
            state.set(reason);
            return Ok(online);
        }
    }

    async fn screen_nodes(
        &mut self,
        stop: &AtomicBool,
    ) -> Result<Vec<ScreenShardNode>, ProtoError> {
        let mut updates = self.cluster.updates();
        self.epoch = Some(self.context()?.0);
        let mut state = self.worker_wait();
        loop {
            if stop.load(Ordering::Acquire) {
                return Err(ProtoError::Cancelled);
            }
            self.epoch = Some(self.context()?.0);
            if self.workers_ready(&mut state, None, None, false).await? {
                let nodes = self.cluster.nodes.lock().unwrap();
                let local = self.cluster.local_limit() > 0;
                let eligible = dedup_workers(&nodes, local, ComputeKind::CurateScreen);
                let shards: Vec<_> = nodes
                    .iter()
                    .filter(|(_, n)| eligible(n))
                    .map(|(&worker_id, n)| {
                        let memory_limit_mb = n.hello.memory_limit_mb.max(512);
                        let safe_limit_mb = if n.telemetry.memory_safe_limit_mb > 0 {
                            n.telemetry.memory_safe_limit_mb
                        } else {
                            memory_limit_mb
                        };
                        let dedup_cache_budget_bytes = screen_cache_budget_bytes(
                            n.hello.dedup_cache_limit_mb.saturating_mul(1024 * 1024),
                            safe_limit_mb,
                            n.telemetry.memory_pressure,
                        );
                        ScreenShardNode {
                            worker_id,
                            memory_limit_mb,
                            dedup_cache_budget_bytes,
                        }
                    })
                    .collect();
                if !shards.is_empty() {
                    return Ok(shards);
                }
                if nodes.values().any(|n| n.usable(local)) {
                    return Err(ProtoError::CapabilityUnavailable(
                        "no qworker supports CurateScreen".into(),
                    ));
                }
            }
            let _ = timeout(Duration::from_millis(100), updates.changed()).await;
        }
    }

    async fn run(
        &mut self,
        input: Arc<Input>,
        pinned_worker: Option<u64>,
        stream: Option<&mpsc::Sender<StreamChunk>>,
        progress: Option<mpsc::UnboundedSender<KernelProgress>>,
    ) -> Result<(Ticket, Vec<(u64, ComputeResponse)>), ProtoError> {
        let ticket = self
            .admit(input.clone(), pinned_worker, stream.is_some())
            .await?;
        let mut delivered = 0;
        let mut ordered = Vec::new();
        let cluster = &self.cluster;
        let mut updates = cluster.updates();
        let mut tasks = JoinSet::<AttemptResult>::new();
        let mut output = BTreeMap::new();
        let mut accounting = self.accounting(&input.payload);
        let mut state = self.worker_wait();
        loop {
            while let Some(done) = tasks.try_join_next() {
                self.complete(
                    done.map_err(std::io::Error::other)?,
                    &input,
                    &mut output,
                    &mut accounting,
                )?;
            }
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
            let (pending, waiting_for_memory) = {
                let s = cluster.scheduler.lock().unwrap();
                let b = &s.batches[&ticket.1];
                (b.pending(), b.waiting_for_memory())
            };
            if !pending && tasks.is_empty() {
                self.context()?;
                if delivered != input.len() || !output.is_empty() {
                    return Err(ProtoError::Invalid("incomplete batch"));
                }
                return Ok((ticket, ordered));
            }
            if *cluster.closing.borrow() {
                return Err(ProtoError::Cancelled);
            }
            if pending {
                self.workers_ready(
                    &mut state,
                    pinned_worker,
                    Some(&input.payload),
                    waiting_for_memory,
                )
                .await?;
                if let Some((a, rx)) = cluster.allocate(ticket.1, progress.clone())? {
                    state.set(None);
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
                .filter(|n| pinned_worker.is_none() || n.usable(cluster.local_limit() > 0))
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
            _ => {}
        }
        let input = Arc::new(Input::new(req, self.dispatch.manifest.clone())?);
        let (_ticket, results) = self
            .dispatch
            .run(input.clone(), pinned_worker, None, progress_tx)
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
            ComputeResponse::CombineCompleted(v) => self.dispatch.scope.clone_from(&v.panel_scope),
            ComputeResponse::LgbmEvaluated(v) => self.dispatch.scope.clone_from(&v.panel_scope),
            ComputeResponse::BacktestCompleted(v) => self.dispatch.scope.clone_from(&v.panel_scope),
            ComputeResponse::CurationPrepared(v) => {
                self.dispatch.scope.clone_from(&v.stock_panel_scope)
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
        on_chunk: &mut ChunkCallback<'_>,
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
                    if let Err(error) = dispatch.run(Arc::new(input), None, Some(&tx), None).await {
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
                    _=aborted=>{},
                    Ok(_)=cancel.wait_for(|v|*v)=>{},
                    _=work=>{}
                }
            })
        };
        let mut cancel = self.cancel.clone();
        let mut best = 0;
        let mut delivered = 0;
        let result = loop {
            let next=handle.block_on(async{
                tokio::select!{
                    biased;
                    Ok(_)=cancel.wait_for(|v|*v)=>Err(ProtoError::Cancelled),
                    _=async{while !stop.load(Ordering::Acquire){tokio::time::sleep(Duration::from_millis(25)).await;}}=>Err(ProtoError::Cancelled),
                    chunk=rx.recv()=>chunk.transpose(),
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
                    if let Err(e) = on_chunk(self, range, out) {
                        break Err(e);
                    }
                    drop(lease);
                }
            }
        };
        abort.store(true, Ordering::Release);
        notify.notify_waiters();
        drop(rx);
        let joined = handle.block_on(producer);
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
        let prefetch = runtime.is_some()
            && matches!(
                &req,
                ComputeRequest::CurateInspect(_) | ComputeRequest::RunGruTrain(_)
            );
        let cancel = self.cancel.clone();
        let execute = async {
            let Some(callback) = on_progress else {
                let compute = self.compute_on(req, pinned_worker, None);
                if !prefetch {
                    return compute.await;
                }
                return tokio::select! {
                    result = compute => result,
                    _ = async {
                        while !stop.load(Ordering::Acquire) {
                            tokio::time::sleep(Duration::from_millis(25)).await;
                        }
                    } => Err(ProtoError::Cancelled),
                };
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
                    .filter(|n| n.usable(self.dispatch.cluster.local_limit() > 0))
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
                    completed=Some(handle.block_on(async {
                        tokio::select!{
                            biased;
                            Ok(_)=cancel.wait_for(|v|*v)=>Err(ProtoError::Cancelled),
                            _=async {while !stop.load(Ordering::Acquire){tokio::time::sleep(Duration::from_millis(25)).await;}}=>Err(ProtoError::Cancelled),
                            out=first=>out.map_err(|_|ProtoError::Invalid("exact stream closed"))?,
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
    fn execute_request_stream(
        &mut self,
        req: ComputeRequest,
        max_chunk_items: Option<usize>,
        stop: &AtomicBool,
        on_chunk: &mut ChunkCallback<'_>,
    ) -> Result<(), ProtoError> {
        if stop.load(Ordering::Acquire) || *self.cancel.borrow() {
            return Err(ProtoError::Cancelled);
        }
        let len = request_stream_len(&req);
        let Some(total @ 1..) = len else {
            let out = self.execute_request(req, stop)?;
            return on_chunk(self, 0..len.unwrap_or(1), out);
        };
        self.ensure_manifest_pinned()?;
        let input =
            Input::with_max_chunk_items(req, self.dispatch.manifest.clone(), max_chunk_items)?;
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
        self.execute_request_stream(left, max_chunk_items, stop, on_chunk)?;
        self.execute_request_stream(right, max_chunk_items, stop, &mut |backend, range, out| {
            on_chunk(backend, range.start + mid..range.end + mid, out)
        })
    }

    fn report_supply(&mut self, kind: ComputeKind, units: usize, max_parallelism: usize) {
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
        self.dispatch.cluster.forecast(SupplyForecast {
            task_id,
            run_epoch,
            kind,
            units,
            max_parallelism: max_parallelism.min(units),
            expires_at: Instant::now() + Duration::from_secs(600),
        });
    }
    fn fork(&self) -> Option<Box<dyn KernelBackend + Send>> {
        Some(Box::new(self.fork_backend()))
    }
    fn screen_nodes(&mut self, stop: &AtomicBool) -> Result<Vec<ScreenShardNode>, ProtoError> {
        let _enter = self.runtime.as_ref().map(|h| h.enter());
        run_until_cancelled(self.cancel.clone(), stop, self.dispatch.screen_nodes(stop))
    }
    fn execute_on_worker(
        &mut self,
        worker_id: u64,
        req: ComputeRequest,
        stop: &AtomicBool,
    ) -> Result<ComputeResponse, ProtoError> {
        self.execute_on(req, Some(worker_id), stop, None)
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
}
