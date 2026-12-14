use super::*;
use qsuite_llm::{ComputeBackend, merge_compute_responses, split_compute_request};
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
    fn routes(&self, affinity: Option<u64>, scope: &str) -> Vec<(u64, usize)> {
        let nodes = self.nodes.lock().unwrap();
        let remote = nodes.values().any(|n| n.active() && n.remote());
        let mut tier = nodes
            .iter()
            .filter(|(_, n)| {
                n.active() && n.remote() == remote && (remote || self.local_limit() > 0)
            })
            .collect::<Vec<_>>();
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
        job: i64,
        batch: u64,
        payload: &ComputeRequest,
        manifest_id: &Option<String>,
    ) -> Result<Option<ComputeResponse>, LlmError> {
        let req_id = self.next_id();
        let msg = MasterToWorker::Request {
            req_id,
            manifest_id: manifest_id.clone(),
            payload: payload.clone(),
        };
        let frame = encode_frame(&msg, &[])?;
        let (reply, rx) = oneshot::channel();
        let mut updates = self.updates.subscribe();
        loop {
            {
                let mut nodes = self.nodes.lock().unwrap();
                let Some(n) = nodes.get(&id) else {
                    return Ok(None);
                };
                if !n.active()
                    || (!matches!(payload, ComputeRequest::FinalizeRound(_))
                        && !n.remote()
                        && (self.local_limit() == 0
                            || nodes.values().any(|n| n.remote() && n.active())))
                {
                    return Ok(None);
                }
                let full = !matches!(payload, ComputeRequest::FinalizeRound(_))
                    && !n.remote()
                    && !n.pending.values().any(|p| p.job == job)
                    && n.pending
                        .values()
                        .map(|p| p.job)
                        .collect::<HashSet<_>>()
                        .len()
                        >= self.local_limit();
                if !full {
                    if n.tx.send(WsMessage::Binary(frame)).is_err() {
                        nodes.remove(&id);
                        self.changed();
                        return Ok(None);
                    }
                    nodes
                        .get_mut(&id)
                        .unwrap()
                        .pending
                        .insert(req_id, Pending { job, reply });
                    if let Some(last) = self.last_job_workers.lock().unwrap().get_mut(&job) {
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
            let _ = updates.changed().await;
        }
        let _flight = InFlight {
            cluster: self.clone(),
            worker: id,
            req_id,
        };
        match rx.await {
            Err(_) => Ok(None),
            Ok(Ok(out)) => Ok(Some(out)),
            Ok(Err(e)) if e.cancelled => Err(ProtoError::Cancelled.into()),
            Ok(Err(e)) => Err(LlmError::Config(e.message)),
        }
    }
}
#[derive(Clone)]
struct Dispatch {
    cluster: Arc<WorkerCluster>,
    job: i64,
    batch: u64,
    manifest: Option<String>,
    scope: String,
    affinity: Option<u64>,
    drain: Arc<std::sync::atomic::AtomicBool>,
}
impl Dispatch {
    async fn run(
        self,
        mut target: Option<u64>,
        req: ComputeRequest,
    ) -> Result<(u64, ComputeResponse), LlmError> {
        let mut updates = self.cluster.updates.subscribe();
        loop {
            if let Some(id) = target.take().or_else(|| {
                self.cluster
                    .routes(self.affinity, &self.scope)
                    .first()
                    .map(|r| r.0)
            }) {
                if let Some(out) = self
                    .cluster
                    .request(id, self.job, self.batch, &req, &self.manifest)
                    .await?
                {
                    return Ok((id, out));
                }
            } else if self.cluster.local_limit() > 0 {
                self.cluster.ensure_local().await?;
            } else if self.drain.load(Ordering::Acquire) || *self.cluster.closing.borrow() {
                return Err(ProtoError::Cancelled.into());
            } else {
                let _ = updates.changed().await;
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
    pub(crate) fn new(
        cluster: Arc<WorkerCluster>,
        job: i64,
        cancel: watch::Receiver<bool>,
        drain: Arc<std::sync::atomic::AtomicBool>,
    ) -> Self {
        Self {
            dispatch: Dispatch {
                cluster,
                job,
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
    async fn finalize(&mut self, batch: FinalizeRoundBatch) -> Result<ComputeResponse, LlmError> {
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
                    .request(
                        id,
                        d.job,
                        d.batch,
                        &ComputeRequest::FinalizeRound(req),
                        &d.manifest,
                    )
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
    async fn compute(&mut self, req: ComputeRequest) -> Result<ComputeResponse, LlmError> {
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
        let mut routes = self
            .dispatch
            .cluster
            .routes(self.dispatch.affinity, &self.dispatch.scope);
        let split = match &req {
            ComputeRequest::EvalCandidates(batch) => batch
                .items
                .windows(2)
                .any(|pair| !batch.probe || pair[0].candidate_index != pair[1].candidate_index),
            ComputeRequest::ComputeFingerprints(batch) => batch.items.len() > 1,
            _ => false,
        };
        if split {
            routes.sort_by_key(|(_, weight)| std::cmp::Reverse(*weight));
        }
        let weights = routes.iter().map(|r| r.1).collect::<Vec<_>>();
        let requests = split_compute_request(req, &weights);
        let mut tasks = JoinSet::new();
        for (i, req) in requests.into_iter().enumerate() {
            let dispatch = self.dispatch.clone();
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
                ComputeResponse::FingerprintsComputed(v)
                | ComputeResponse::FingerprintsRefreshed(v) => {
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
impl ComputeBackend for ClusterComputeBackend {
    fn execute(
        &mut self,
        req: ComputeRequest,
        stop: &std::sync::atomic::AtomicBool,
    ) -> Result<ComputeResponse, LlmError> {
        if stop.load(Ordering::Acquire) {
            return Err(ProtoError::Cancelled.into());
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
        tokio::runtime::Handle::current().block_on(async {
            tokio::select! {
                _=cancel.wait_for(|v|*v)=>Err(ProtoError::Cancelled.into()),
                result=self.compute(req)=>result
            }
        })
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
