use super::*;
use super::{
    batch::{Input, result_size},
    scheduler::{Attempt, ComputeBatch},
};
use qsuite_mining::ComputeBackend;
use qsuite_storage::tasks::{TaskPriority, TaskStatus};
use sha2::{Digest, Sha256};
use std::time::Instant;
use tokio::sync::oneshot::error::RecvError;

struct Ticket(Arc<WorkerCluster>, u64);
impl Drop for Ticket {
    fn drop(&mut self) {
        self.0.release_batch(self.1);
    }
}

fn wire_error(e: ComputeErrorWire) -> ProtoError {
    match e.kind {
        ErrorKind::Cancelled => ProtoError::Cancelled,
        ErrorKind::InsufficientMemory => ProtoError::InsufficientMemory(e.message),
        ErrorKind::CapabilityUnavailable => ProtoError::CapabilityUnavailable(e.message),
        ErrorKind::ManifestMismatch => ProtoError::ManifestMismatch(e.message),
        ErrorKind::Transient => ProtoError::Storage(e.message),
        ErrorKind::DeterministicInput if e.message == ProtoError::TooLarge.to_string() => {
            ProtoError::TooLarge
        }
        ErrorKind::DeterministicInput => ProtoError::Config(e.message),
    }
}
struct Dispatch {
    cluster: Arc<WorkerCluster>,
    workload: WorkloadId,
    manifest: Option<String>,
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
    async fn admit(&mut self, input: Arc<Input>) -> Result<Ticket, ProtoError> {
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
                            bytes: input.bytes,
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
        let mut c = a.chunk;
        c.failures += 1;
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
        c.avoid = Some(a.worker);
        c.retry_at = Instant::now() + Duration::from_millis(100 << (c.failures - 1));
        match error {
            ProtoError::InsufficientMemory(_) => {
                c.min_memory = a.memory.saturating_add(1);
                c.retry_at = Instant::now();
            }
            ProtoError::ManifestMismatch(_) | ProtoError::Storage(_) => {}
            _ => return Err(error),
        }
        s.batches.get_mut(&a.batch_id).unwrap().retries.push(c);
        self.cluster.updates.send_replace(());
        Ok(())
    }
    fn complete(
        &self,
        done: AttemptResult,
        input: &Input,
        output: &mut BTreeMap<usize, (usize, u64, ComputeResponse)>,
        samples: &mut Vec<ChunkExecStats>,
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
        if !scheduler.fits(self.workload, bytes, false) {
            return Err(ProtoError::TooLarge);
        }
        scheduler.batches.get_mut(&a.batch_id).unwrap().bytes += bytes;
        if stats.completed_units > 0 && stats.completed_units == response.completed_units() {
            samples.push(stats);
        }
        if output
            .insert(a.chunk.range.start, (a.chunk.range.end, a.worker, response))
            .is_some()
        {
            return Err(ProtoError::Invalid("duplicate chunk"));
        }
        self.cluster.updates.send_replace(());
        Ok(())
    }

    async fn run(
        &mut self,
        req: ComputeRequest,
        progress: Option<mpsc::UnboundedSender<KernelProgress>>,
    ) -> Result<(Ticket, Vec<(u64, ComputeResponse)>, Vec<ChunkExecStats>), ProtoError> {
        let input = Arc::new(Input::new(req, self.manifest.clone())?);
        let ticket = self.admit(input.clone()).await?;
        let cluster = &self.cluster;
        let mut updates = cluster.updates();
        let mut tasks = JoinSet::<AttemptResult>::new();
        let mut output = BTreeMap::new();
        let mut samples = Vec::new();
        let mut waiting = false;
        let mut startup_failed = false;
        loop {
            while let Some(done) = tasks.try_join_next() {
                self.complete(
                    done.map_err(std::io::Error::other)?,
                    &input,
                    &mut output,
                    &mut samples,
                )?;
            }
            let (pending, min_memory) = {
                let s = cluster.scheduler.lock().unwrap();
                let b = &s.batches[&ticket.1];
                (
                    b.pending(),
                    b.retries.iter().map(|c| c.min_memory).max().unwrap_or(0),
                )
            };
            if !pending && tasks.is_empty() {
                self.context()?;
                let mut covered = 0;
                let mut ordered = Vec::with_capacity(output.len());
                for (start, (end, worker, response)) in output {
                    if start != covered || end <= start {
                        return Err(ProtoError::Invalid("overlapping or missing chunk"));
                    }
                    covered = end;
                    ordered.push((worker, response));
                }
                if covered != input.len() {
                    return Err(ProtoError::Invalid("incomplete batch"));
                }
                return Ok((ticket, ordered, samples));
            }
            if *cluster.closing.borrow() {
                return Err(ProtoError::Cancelled);
            }
            if pending {
                self.check_drain()?;
                let (local, online, capable, memory) = {
                    let nodes = cluster.nodes.lock().unwrap();
                    let mut local = false;
                    let mut online = false;
                    let mut capable = false;
                    let mut memory = false;
                    for n in nodes.values() {
                        local |= !n.remote() && (n.active() || n.manual);
                        if n.active() && (n.remote() || cluster.local_limit() > 0) {
                            online = true;
                            if n.hello.capabilities.supports(&input.payload) {
                                capable = true;
                                memory |= n.hello.memory_limit_mb >= min_memory;
                            }
                        }
                    }
                    (local, online, capable, memory)
                };
                if !local && cluster.local_limit() > 0 && !startup_failed {
                    if let Err(e) = cluster.ensure_local(&self.drain).await {
                        if !capable && !cluster.cloud_enabled.load(Ordering::Acquire) {
                            return Err(e);
                        }
                        tracing::warn!(error=%e,"local worker startup failed");
                        startup_failed = true;
                    }
                    continue;
                }
                if online && !capable && !cluster.cloud_enabled.load(Ordering::Acquire) {
                    return Err(ProtoError::CapabilityUnavailable(format!(
                        "no qworker supports {:?}{}",
                        input.payload.kind(),
                        if input.payload.requires_lightgbm() {
                            " with LightGBM"
                        } else {
                            ""
                        }
                    )));
                }
                if min_memory > 0 && !memory && !cluster.cloud_enabled.load(Ordering::Acquire) {
                    return Err(ProtoError::InsufficientMemory(format!(
                        "no compatible worker with at least {min_memory} MiB"
                    )));
                }
                if !online && self.drain.load(Ordering::Acquire) {
                    return Err(ProtoError::Cancelled);
                }
                if waiting != !online {
                    waiting = !online;
                    if let Some(callback) = &self.on_waiting {
                        callback(waiting);
                    }
                }
                if let Some((a, rx)) = cluster.allocate(ticket.1, progress.clone())? {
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
            }
            tokio::select! {
                Some(done)=tasks.join_next()=>self.complete(done.map_err(std::io::Error::other)?,&input,&mut output,&mut samples)?,
                _=updates.changed()=>{},
                _=tokio::time::sleep(Duration::from_millis(100)),if pending=>{},
            }
        }
    }
}
pub(crate) struct ClusterComputeBackend {
    dispatch: Dispatch,
    cancel: watch::Receiver<bool>,
    touched: HashSet<u64>,
    finalized: bool,
    telemetry: WorkerTelemetry,
}
impl ClusterComputeBackend {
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
            dispatch: Dispatch {
                cluster,
                workload,
                on_waiting: None,
                epoch: None,
                #[cfg(test)]
                timeout: None,
                manifest: None,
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
    async fn finalize(&mut self, batch: FinalizeRoundBatch) -> Result<ComputeResponse, ProtoError> {
        let cluster = &self.dispatch.cluster;
        let primary = cluster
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
            .map(|(&id, _)| id);
        if let Some(id) = primary {
            self.touched.insert(id);
        }
        let mut tasks = JoinSet::new();
        for &id in &self.touched {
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
                payload: ComputeRequest::FinalizeRound(req),
            }
            .encode()?;
            let (reply, rx) = oneshot::channel();
            let mut nodes = cluster.nodes.lock().unwrap();
            let Some(n) = nodes.get_mut(&id) else {
                continue;
            };
            if n.control.send((0, WsMessage::Binary(frame))).is_err() {
                continue;
            }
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
                    Ok(Ok((result, _))) => result.map(|_| ()).map_err(wire_error),
                    Ok(Err(_)) => Ok(()),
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
            out.map_err(std::io::Error::other)??;
        }
        self.finalized = true;
        self.dispatch.affinity = None;
        Ok(ComputeResponse::RoundFinalized)
    }
    pub(super) async fn compute(
        &mut self,
        req: ComputeRequest,
        progress_tx: Option<mpsc::UnboundedSender<KernelProgress>>,
    ) -> Result<ComputeResponse, ProtoError> {
        if let ComputeRequest::FinalizeRound(batch) = req {
            return self.finalize(batch).await;
        }
        if self.finalized {
            self.finalized = false;
            self.touched.clear();
        }
        if let ComputeRequest::ExactDedup(batch) = &req {
            self.dispatch.scope.clone_from(&batch.panel_scope)
        }
        let kind = req.kind();
        let (_ticket, results, samples) = self.dispatch.run(req, progress_tx).await?;
        let mut best = 0;
        let mut responses = Vec::new();
        for (id, out) in results {
            self.touched.insert(id);
            match &out {
                ComputeResponse::CurationScreened(_) | ComputeResponse::DedupCompleted(_) => {
                    self.dispatch.affinity = Some(id)
                }
                ComputeResponse::CombineCompleted(v) => {
                    self.dispatch.scope.clone_from(&v.panel_scope)
                }
                ComputeResponse::LgbmEvaluated(v) => self.dispatch.scope.clone_from(&v.panel_scope),
                ComputeResponse::CurationPrepared(v) => {
                    self.dispatch.scope.clone_from(&v.stock_panel_scope)
                }
                ComputeResponse::CurationInspected(v) => {
                    self.dispatch.scope.clone_from(&v.meta.panel_scope)
                }
                ComputeResponse::SeedEvalPrepared(v) => {
                    self.dispatch.scope.clone_from(&v.panel_scope)
                }
                ComputeResponse::SeedsEvaluated(v) => {
                    self.dispatch.scope.clone_from(&v.meta.panel_scope)
                }
                ComputeResponse::CandidatesEvaluated(v) => {
                    let passed = v
                        .items
                        .iter()
                        .filter(|x| matches!(&x.evaluation,Ok(Some(q)) if q.verdict.passed))
                        .count();
                    if passed > best {
                        self.dispatch.affinity = Some(id);
                        best = passed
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
            responses.push(out)
        }
        let merged = merge_compute_responses(responses)?;
        self.dispatch.cluster.record(kind, samples);
        Ok(merged)
    }
}
impl KernelBackend for ClusterComputeBackend {
    fn execute_request(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
    ) -> Result<ComputeResponse, ProtoError> {
        self.execute_request_with_progress(req, stop, None)
    }
    fn execute_request_with_progress(
        &mut self,
        req: ComputeRequest,
        stop: &AtomicBool,
        on_progress: Option<&mut dyn FnMut(KernelProgress)>,
    ) -> Result<ComputeResponse, ProtoError> {
        if stop.load(Ordering::Acquire) {
            return Err(ProtoError::Cancelled);
        }
        if !matches!(req, ComputeRequest::FinalizeRound(_)) {
            self.dispatch.manifest =
                match std::fs::read(self.dispatch.cluster.root.join("manifest.json")) {
                    Ok(bytes) => Some(format!("{:x}", Sha256::digest(bytes))),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
                    Err(e) => return Err(e.into()),
                };
        }
        let mut cancel = self.cancel.clone();
        let execute = async {
            let Some(callback) = on_progress else {
                return self.compute(req, None).await;
            };
            let (tx, mut rx) = mpsc::unbounded_channel();
            let compute = self.compute(req, Some(tx));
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
        tokio::runtime::Handle::current().block_on(async {
            tokio::select! {
                biased;
                Ok(_) = cancel.wait_for(|v| *v) => Err(ProtoError::Cancelled),
                result = execute => result,
            }
        })
    }
}
impl ComputeBackend for ClusterComputeBackend {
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
}
