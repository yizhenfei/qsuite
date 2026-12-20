use super::*;

pub(super) fn routes() -> Router<JobManager> {
    Router::new()
        .route("/workers", get(list_workers))
        .route("/workers/{id}/{action}", post(worker_action))
        .route("/autoscaler", get(autoscaler))
        .route("/autoscaler/settings", put(update_autoscaler_settings))
        .route(
            "/autoscaler/release-all",
            post(release_all_autoscaler_instances),
        )
}

#[derive(Serialize)]
pub struct WorkerView {
    pub gru_backend: qsuite_factor_types::gru::GruBackendCapability,
    pub session_id: String,
    pub state_version: u64,
    pub worker_id: u64,
    pub name: String,
    pub kind: &'static str,
    pub peer_addr: String,
    pub connected_at: String,
    pub state: &'static str,
    pub cpu_cores: usize,
    pub compute_threads: usize,
    pub total_memory_mb: u64,
    pub active_batches: usize,
    pub active_jobs: Vec<i64>,
    pub active_task_ids: Vec<i64>,
    pub field_cache_used_mb: u64,
    pub field_cache_limit_mb: u64,
    pub dedup_cache_used_mb: u64,
    pub dedup_cache_limit_mb: u64,
    pub cas_disk_used_mb: u64,
    pub cas_disk_limit_mb: u64,
    pub warm_scopes_count: usize,
    pub effective_threads: usize,
    pub busy_threads: usize,
    pub utilization: Option<f64>,
    pub remaining_core_secs: f64,
    pub inflight_chunks: usize,
    pub reserve_secs: Option<f64>,
    pub memory_used_mb: u64,
    pub memory_limit_mb: u64,
    pub memory_reserved_mb: u64,
    pub cache_hit_ratio: Option<f64>,
    pub wait_reason: Option<String>,
}

impl From<qsuite_jobs::WorkerNodeSnapshot> for WorkerView {
    fn from(node: qsuite_jobs::WorkerNodeSnapshot) -> Self {
        use qsuite_jobs::WorkerState;
        use qsuite_worker_proto::WorkerKind;
        let hello = node.hello;
        let telemetry = node.telemetry;
        let mut active_jobs: Vec<_> = node.active_jobs.into_iter().collect();
        active_jobs.sort_unstable();
        let mut active_task_ids: Vec<_> = node.active_task_ids.into_iter().collect();
        active_task_ids.sort_unstable();
        let effective_threads = match telemetry.effective_threads {
            0 => hello.compute_threads,
            n => n.min(hello.compute_threads),
        };
        Self {
            worker_id: node.worker_id,
            gru_backend: hello.capabilities.gru_backend,
            session_id: hello.session_id.clone(),
            state_version: node.state_version,
            name: hello.name,
            kind: match hello.kind {
                WorkerKind::Local => "local",
                WorkerKind::Remote => "remote",
            },
            peer_addr: node.peer_addr.to_string(),
            connected_at: node.connected_at.to_rfc3339(),
            state: match node.state {
                WorkerState::Active => "active",
                WorkerState::Draining => "draining",
            },
            cpu_cores: hello.cpu_cores,
            compute_threads: hello.compute_threads,
            total_memory_mb: hello.total_memory_mb,
            active_batches: node.active_batches,
            active_jobs,
            active_task_ids,
            field_cache_used_mb: telemetry.field_cache_used_mb,
            field_cache_limit_mb: hello.field_cache_limit_mb,
            dedup_cache_used_mb: telemetry.dedup_cache_used_mb,
            dedup_cache_limit_mb: hello.dedup_cache_limit_mb,
            cas_disk_used_mb: telemetry.cas_disk_used_mb,
            cas_disk_limit_mb: hello.cas_disk_limit_mb,
            warm_scopes_count: telemetry.warm_scopes.len(),
            effective_threads,
            busy_threads: telemetry.busy_threads,
            utilization: control::ratio(telemetry.busy_threads as f64, effective_threads as u64),
            remaining_core_secs: telemetry.remaining_core_secs,
            inflight_chunks: telemetry.inflight_chunks,
            reserve_secs: control::ratio(telemetry.remaining_core_secs, effective_threads as u64),
            memory_used_mb: telemetry.memory_used_mb,
            memory_limit_mb: telemetry.memory_safe_limit_mb,
            memory_reserved_mb: telemetry.memory_reserved_mb,
            cache_hit_ratio: control::ratio(telemetry.cache_hits as f64, telemetry.cache_requests),
            wait_reason: telemetry.wait_reason,
        }
    }
}

/// Always returns the unified worker summary object (compatible with `?summary=true` and bare `/workers`).
async fn list_workers(
    State(manager): State<JobManager>,
    Query(_q): Query<BTreeMap<String, String>>,
) -> Json<Value> {
    let mut workers = manager.cluster_status().workers;
    workers.sort_unstable_by_key(|w| {
        (
            w.hello.kind == qsuite_worker_proto::WorkerKind::Local,
            w.worker_id,
        )
    });
    let nodes: Vec<_> = workers.into_iter().map(WorkerView::from).collect();
    let connected_threads = nodes
        .iter()
        .map(|n| n.effective_threads as u64)
        .sum::<u64>();
    let effective_threads = nodes
        .iter()
        .filter(|n| n.state == "active")
        .map(|n| n.effective_threads as u64)
        .sum::<u64>();
    let busy = nodes.iter().map(|n| n.busy_threads).sum::<usize>();
    let demand = manager.scheduler_demand();
    let remaining = demand.scalable_core_secs();
    let eta_secs = if effective_threads > 0 {
        control::ratio(remaining, effective_threads)
    } else if demand.unassigned > 0.0 || demand.forecast_core_secs > 0.0 {
        None
    } else {
        control::ratio(remaining, busy as u64)
    };
    Json(json!({
        "node_count": nodes.len(),
        "nodes": nodes,
        "connected_threads": connected_threads,
        "effective_threads": effective_threads,
        "available_threads": demand.available_threads,
        "utilization": control::ratio(busy as f64, connected_threads),
        "remaining_core_secs": remaining,
        "eta_secs": eta_secs,
    }))
}

async fn autoscaler(State(manager): State<JobManager>) -> Json<AutoscalerSnapshot> {
    Json(manager.autoscaler_snapshot().await)
}

async fn worker_action(
    State(manager): State<JobManager>,
    ApiPath((id, action)): ApiPath<(u64, String)>,
    ApiJson(input): ApiJson<qsuite_jobs::WorkerActionInput>,
) -> Result<Response, ApiError> {
    let result = manager
        .worker_action(id, &action, input)
        .await
        .map_err(ApiError::from);
    control_response(result, || {
        json!(
            manager
                .cluster_status()
                .workers
                .into_iter()
                .find(|w| w.worker_id == id)
                .map(WorkerView::from)
        )
    })
}

async fn autoscaler_response(
    manager: &JobManager,
    result: Result<AutoscalerSnapshot, JobsError>,
) -> Result<Response, ApiError> {
    if let Err(JobsError::Conflict(message)) = &result {
        return Ok((
            StatusCode::CONFLICT,
            Json(json!({
                "error": {"code":"conflict","message":message},
                "current":manager.autoscaler_snapshot().await
            })),
        )
            .into_response());
    }
    Ok(Json(result?).into_response())
}

async fn update_autoscaler_settings(
    State(manager): State<JobManager>,
    ApiJson(input): ApiJson<UpdateAutoscalerSettingsInput>,
) -> Result<Response, ApiError> {
    autoscaler_response(&manager, manager.update_autoscaler_settings(input).await).await
}

async fn release_all_autoscaler_instances(
    State(manager): State<JobManager>,
    DefaultJson(input): DefaultJson<qsuite_jobs::ReleaseAllInput>,
) -> Result<Response, ApiError> {
    let result = manager.release_all(input).await;
    autoscaler_response(&manager, result).await
}
