use super::*;
use qsuite_mining::ComputeBackend;
use sha2::{Digest, Sha256};

struct InFlight {
    cluster: Arc<WorkerCluster>,
    worker: u64,
    req_id: u64,
}
impl Drop for InFlight {
    fn drop(&mut self) {
        if let Some(node) = self.cluster.nodes.lock().unwrap().get_mut(&self.worker)
            && node.pending.remove(&self.req_id).is_some()
        {
            node.send(MasterToWorker::Cancel {
                req_id: self.req_id,
            });
            self.cluster.updates.send_replace(());
        }
    }
}
impl WorkerCluster {
    fn routable<'a>(
        &self,
        nodes: &'a BTreeMap<u64, Node>,
    ) -> impl Iterator<Item = (&'a u64, &'a Node)> {
        let remote = nodes.values().any(|n| n.active() && n.remote());
        let enabled = remote || self.local_limit() > 0;
        nodes
            .iter()
            .filter(move |(_, n)| enabled && n.active() && n.remote() == remote)
    }

    fn routes(&self, affinity: Option<u64>, scope: &str) -> Vec<(u64, usize)> {
        self.compatible_routes(affinity, scope, None)
    }
    fn compatible_routes(
        &self,
        affinity: Option<u64>,
        scope: &str,
        req: Option<&ComputeRequest>,
    ) -> Vec<(u64, usize)> {
        let nodes = self.nodes.lock().unwrap();
        let mut tier = nodes
            .iter()
            .filter(|(_, n)| {
                n.active()
                    && (n.remote() || self.local_limit() > 0)
                    && req.is_none_or(|r| n.hello.capabilities.supports(r))
            })
            .collect::<Vec<_>>();
        if tier.iter().any(|(_, n)| n.remote()) {
            tier.retain(|(_, n)| n.remote());
        }
        tier.sort_by_key(|(id, n)| {
            std::cmp::Reverse((
                Some(**id) == affinity,
                n.telemetry.warm_scopes.iter().any(|s| s == scope),
                n.weight(),
            ))
        });
        tier.into_iter().map(|(&id, n)| (id, n.weight())).collect()
    }
    async fn request(
        self: &Arc<Self>,
        id: u64,
        dispatch: &Dispatch,
        payload: &ComputeRequest,
    ) -> Result<Option<ComputeResponse>, ProtoError> {
        let req_id = self.next_id();
        let workload = dispatch.workload;
        let batch = dispatch.batch;
        let msg = MasterToWorker::Request {
            req_id,
            manifest_id: dispatch.manifest.clone(),
            payload: payload.clone(),
        };
        let frame = msg.encode()?;
        let (reply, rx) = oneshot::channel();
        let mut updates = self.updates.subscribe();
        loop {
            {
                let mut nodes = self.nodes.lock().unwrap();
                let Some(n) = nodes.get(&id) else {
                    return Ok(None);
                };
                if !n.active()
                    || !n.hello.capabilities.supports(payload)
                    || (!matches!(payload, ComputeRequest::FinalizeRound(_))
                        && !n.remote()
                        && (self.local_limit() == 0
                            || nodes.values().any(|n| {
                                n.remote() && n.active() && n.hello.capabilities.supports(payload)
                            })))
                {
                    return Ok(None);
                }
                let full = !n.remote()
                    && !n.pending.values().any(|p| p.workload == workload)
                    && n.pending
                        .values()
                        .map(|p| p.workload)
                        .collect::<HashSet<_>>()
                        .len()
                        >= self.local_limit();
                if !full {
                    if n.tx.send(WsMessage::Binary(frame)).is_err() {
                        nodes.remove(&id);
                        self.changed();
                        return Ok(None);
                    }
                    nodes.get_mut(&id).unwrap().pending.insert(
                        req_id,
                        Pending {
                            workload,
                            reply,
                            progress_tx: dispatch.progress_tx.clone(),
                        },
                    );
                    if let WorkloadId::MiningJob(job) = workload
                        && let Some(last) = self.last_job_workers.lock().unwrap().get_mut(&job)
                    {
                        if last.batch != batch {
                            last.batch = batch;
                            last.ids.clear();
                        }
                        if !last.ids.contains(&id) {
                            last.ids.push(id);
                        }
                    }
                    break;
                }
            }
            dispatch.check_drain()?;
            let _ = updates.changed().await;
            dispatch.check_drain()?;
        }
        let _flight = InFlight {
            cluster: self.clone(),
            worker: id,
            req_id,
        };
        let Ok((result, _stats)) = rx.await else {
            return Ok(None);
        };
        result.map(Some).map_err(|e| match e.kind {
            ErrorKind::Cancelled => ProtoError::Cancelled,
            ErrorKind::InsufficientMemory => ProtoError::InsufficientMemory(e.message),
            ErrorKind::CapabilityUnavailable => ProtoError::CapabilityUnavailable(e.message),
            ErrorKind::ManifestMismatch => ProtoError::ManifestMismatch(e.message),
            ErrorKind::Transient => ProtoError::Storage(e.message),
            ErrorKind::DeterministicInput if e.message == ProtoError::TooLarge.to_string() => {
                ProtoError::TooLarge
            }
            ErrorKind::DeterministicInput => ProtoError::Config(e.message),
        })
    }
}
#[derive(Clone)]
struct Dispatch {
    progress_tx: Option<mpsc::UnboundedSender<KernelProgress>>,
    cluster: Arc<WorkerCluster>,
    workload: WorkloadId,
    batch: u64,
    manifest: Option<String>,
    scope: String,
    affinity: Option<u64>,
    on_waiting: Option<Arc<dyn Fn() + Send + Sync>>,
    drain: Arc<AtomicBool>,
}
impl Dispatch {
    fn check_drain(&self) -> Result<(), ProtoError> {
        if self.drain.load(Ordering::Acquire) || *self.cluster.closing.borrow() {
            Err(ProtoError::Cancelled)
        } else {
            Ok(())
        }
    }
    async fn run(
        self,
        mut target: Option<u64>,
        req: ComputeRequest,
    ) -> Result<(u64, ComputeResponse), ProtoError> {
        let mut updates = self.cluster.updates.subscribe();
        loop {
            if let Some(id) = target.take().or_else(|| {
                self.cluster
                    .compatible_routes(self.affinity, &self.scope, Some(&req))
                    .first()
                    .map(|r| r.0)
            }) {
                if let Some(out) = self.cluster.request(id, &self, &req).await? {
                    return Ok((id, out));
                }
            } else if self.cluster.local_limit() > 0
                && !self
                    .cluster
                    .nodes
                    .lock()
                    .unwrap()
                    .values()
                    .any(|n| n.active() && !n.remote())
            {
                self.cluster.ensure_local(&self.drain, &req).await?;
                continue;
            } else {
                self.check_drain()?;
                if self
                    .cluster
                    .nodes
                    .lock()
                    .unwrap()
                    .values()
                    .any(|n| n.active() && (n.remote() || self.cluster.local_limit() > 0))
                {
                    return Err(ProtoError::CapabilityUnavailable(format!(
                        "no qworker supports {:?}{}",
                        req.kind(),
                        if req.requires_lightgbm() {
                            " with LightGBM"
                        } else {
                            ""
                        }
                    )));
                }
                if let Some(on_waiting) = &self.on_waiting {
                    on_waiting();
                }
                let _ = updates.changed().await;
            }
            self.check_drain()?;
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
                progress_tx: None,
                batch: 0,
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
    pub(crate) fn with_on_waiting(mut self, callback: Box<dyn Fn() + Send + Sync>) -> Self {
        self.dispatch.on_waiting = Some(callback.into());
        self
    }
    async fn finalize(&mut self, batch: FinalizeRoundBatch) -> Result<ComputeResponse, ProtoError> {
        let cluster = &self.dispatch.cluster;
        let primary = cluster
            .routes(self.dispatch.affinity, &batch.panel_scope)
            .first()
            .map(|r| r.0);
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
            let d = self.dispatch.clone();
            tasks.spawn(async move {
                d.cluster
                    .request(id, &d, &ComputeRequest::FinalizeRound(req))
                    .await
            });
        }
        while let Some(out) = tasks.join_next().await {
            out.map_err(std::io::Error::other)??;
        }
        self.finalized = true;
        self.dispatch.affinity = None;
        Ok(ComputeResponse::RoundFinalized)
    }
    async fn compute(
        &mut self,
        req: ComputeRequest,
        progress_tx: Option<mpsc::UnboundedSender<KernelProgress>>,
    ) -> Result<ComputeResponse, ProtoError> {
        self.dispatch.batch = self.dispatch.cluster.next_id();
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
        let mut routes = self.dispatch.cluster.compatible_routes(
            self.dispatch.affinity,
            &self.dispatch.scope,
            Some(&req),
        );
        let split = match &req {
            ComputeRequest::EvalCandidates(batch) => batch
                .items
                .windows(2)
                .any(|pair| !batch.probe || pair[0].candidate_index != pair[1].candidate_index),
            ComputeRequest::ComputeFingerprints(batch) => batch.items.len() > 1,
            ComputeRequest::CurateInspect(batch) => batch.items.len() > 1,
            ComputeRequest::EvalSeeds(batch) => batch.items.len() > 1,
            _ => false,
        };
        if split {
            routes.sort_by_key(|(_, weight)| std::cmp::Reverse(*weight));
        }
        let weights = routes.iter().map(|r| r.1).collect::<Vec<_>>();
        let requests = split_compute_request(req, &weights);
        let mut tasks = JoinSet::new();
        for (i, req) in requests.into_iter().enumerate() {
            let mut dispatch = self.dispatch.clone();
            dispatch.progress_tx = progress_tx.clone();
            let target = routes.get(i).map(|r| r.0);
            tasks.spawn(async move { dispatch.run(target, req).await.map(|out| (i, out)) });
        }
        let mut results = BTreeMap::new();
        while let Some(out) = tasks.join_next().await {
            let (i, result) = out.map_err(std::io::Error::other)??;
            results.insert(i, result);
        }
        let mut best = 0;
        let mut responses = Vec::new();
        for (id, out) in results.into_values() {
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
                    self.dispatch.scope.clone_from(&v.panel_scope)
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
        merge_compute_responses(responses)
    }
}
impl KernelBackend for ClusterComputeBackend {
    fn parallel_threads(&self) -> usize {
        let cluster = &self.dispatch.cluster;
        let nodes = cluster.nodes.lock().unwrap();
        cluster
            .routable(&nodes)
            .map(|(_, n)| n.effective_threads())
            .sum::<usize>()
            .max(1)
    }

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
    fn max_sub_batches(&self, scope: &str) -> Vec<usize> {
        self.dispatch
            .cluster
            .routes(None, scope)
            .into_iter()
            .map(|r| r.1)
            .collect()
    }
}

#[cfg(test)]
#[tokio::test]
async fn local_capacity_distinguishes_equal_ids_and_drains_waiters() {
    use qsuite_storage::{PathSource, StorageLayout};
    let dir = tempfile::tempdir().unwrap();
    let cfg = JobsConfig::new(StorageLayout::new(dir.path().into(), PathSource::Derived));
    let cluster = WorkerCluster::new(&cfg, 1, Arc::default()).unwrap();
    let (tx, mut messages) = mpsc::unbounded_channel();
    cluster.nodes.lock().unwrap().insert(
        1,
        Node {
            hello: WorkerHello {
                worker_id: "local".into(),
                session_id: "test-session".into(),
                memory_limit_mb: 768,
                capabilities: qsuite_worker_proto::WorkerCapabilities::new(true),
                name: "local".into(),
                kind: WorkerKind::Local,
                build_id: QSUITE_BUILD_ID.into(),
                protocol_version: PROTOCOL_VERSION,
                pid: 1,
                cpu_cores: 2,
                compute_threads: 2,
                total_memory_mb: 1024,
                field_cache_limit_mb: 128,
                dedup_cache_limit_mb: 128,
                cas_disk_limit_mb: 0,
            },
            peer: "127.0.0.1:1".parse().unwrap(),
            connected_at: Utc::now(),
            state: WorkerState::Active,
            telemetry: Default::default(),
            pending: Default::default(),
            tx,
        },
    );
    let (_cancel, rx) = watch::channel(false);
    let dispatch = |workload| {
        ClusterComputeBackend::new(cluster.clone(), workload, rx.clone(), Arc::default()).dispatch
    };
    let start = "2025-01-01".parse().unwrap();
    let combine = ComputeRequest::RunCombine(RunCombineRequest {
        segment_start: start,
        segment_end: None,
        eval_template: qsuite_eval::EvalConfig::new(start),
        combine_config: Default::default(),
        inputs: vec![],
    });
    assert_eq!(cluster.compatible_routes(None, "", Some(&combine)).len(), 1);
    cluster
        .nodes
        .lock()
        .unwrap()
        .get_mut(&1)
        .unwrap()
        .hello
        .capabilities = WorkerCapabilities::new(false);
    assert!(matches!(
        dispatch(WorkloadId::CombineRun(1)).run(None, combine).await,
        Err(ProtoError::CapabilityUnavailable(_))
    ));
    assert!(messages.try_recv().is_err());
    let req = ComputeRequest::PrepareCuration(Default::default());
    let background = dispatch(WorkloadId::BackgroundTask(1));
    let running = cluster.request(1, &background, &req);
    tokio::pin!(running);
    tokio::select! {
        _=&mut running=>panic!("missing worker response"),
        frame=messages.recv()=>assert!(matches!(frame,Some(WsMessage::Binary(_)))),
    }
    assert!(cluster.snapshot().workers[0].active_jobs.is_empty());
    assert!(cluster.active_workers(1).is_empty());
    for workload in [
        WorkloadId::MiningJob(1),
        WorkloadId::SeedRun(1),
        WorkloadId::CurationRun(1),
    ] {
        let waiting = dispatch(workload);
        let request = cluster.request(1, &waiting, &req);
        tokio::pin!(request);
        tokio::select! {
            biased;
            _=&mut request=>panic!("local slot was busy"),
            _=tokio::task::yield_now()=>{}
        }
        assert!(messages.is_empty());
        waiting.drain.store(true, Ordering::Release);
        cluster.changed();
        assert!(matches!(
            timeout(Duration::from_secs(1), request).await.unwrap(),
            Err(ProtoError::Cancelled)
        ));
    }
    background.drain.store(true, Ordering::Release);
    cluster.changed();
    let (_, pending) = cluster
        .nodes
        .lock()
        .unwrap()
        .get_mut(&1)
        .unwrap()
        .pending
        .drain()
        .next()
        .unwrap();
    pending
        .reply
        .send((
            Ok(ComputeResponse::RoundFinalized),
            ChunkExecStats::default(),
        ))
        .unwrap();
    assert!(matches!(
        running.await,
        Ok(Some(ComputeResponse::RoundFinalized))
    ));
    assert!(messages.is_empty());
}
