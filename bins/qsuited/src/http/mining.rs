use super::*;

pub(super) fn routes() -> Router<JobManager> {
    Router::new()
        .route("/jobs", get(list_jobs).post(submit_job))
        .route("/jobs/{id}", get(get_job))
        .route("/jobs/{id}/metrics", get(metrics))
        .route("/jobs/{id}/conversations", get(conversations))
        .route("/jobs/{id}/cost-policy", put(update_cost_policy))
        .route("/jobs/{id}/cancel", post(cancel))
        .route("/jobs/{id}/retry", post(retry_job))
        .route(
            "/jobs/{id}/reconcile-llm-request",
            post(reconcile_llm_request),
        )
        .route("/jobs/{id}/logs", get(logs))
}

fn default_limit() -> u32 {
    100
}
fn log_limit() -> u64 {
    16 * 1024
}

#[derive(Deserialize)]
struct JobsQuery {
    mining_arena_id: Option<i64>,
    market: Option<String>,
    status: Option<JobStatusFilter>,
    sort: Option<JobSortField>,
    order: Option<JobSortOrder>,
    #[serde(default = "default_limit")]
    limit: u32,
    #[serde(default)]
    offset: u64,
}

#[derive(Deserialize)]
struct MetricsQuery {
    #[serde(alias = "start", alias = "start_at")]
    from: Option<DateTime<Utc>>,
    #[serde(alias = "end", alias = "end_at")]
    to: Option<DateTime<Utc>>,
    #[serde(default = "default_limit")]
    limit: u32,
    #[serde(default)]
    offset: u64,
}

#[derive(Deserialize)]
pub(super) struct LogQuery {
    #[serde(default)]
    pub(super) offset: u64,
    #[serde(default = "log_limit")]
    pub(super) limit: u64,
}

#[derive(Deserialize)]
struct SubmitBody {
    cost_policy: Option<SubmissionPolicy>,
    window_secs: Option<u64>,
    #[serde(flatten)]
    request: SubmitMiningJobRequest,
}

#[derive(Deserialize)]
struct SubmissionPolicy {
    window_secs: Option<u64>,
    #[serde(flatten)]
    limits: CostPolicy,
}

#[derive(Serialize)]
struct JobResponse {
    #[serde(flatten)]
    job: qsuite_jobs::Job,
    active_workers: Vec<String>,
}

impl JobResponse {
    fn new(manager: &JobManager, job: qsuite_jobs::Job) -> Self {
        let active_workers = if job.status == JobStatus::Running {
            manager.active_workers(job.id)
        } else {
            Vec::new()
        };
        Self {
            job,
            active_workers,
        }
    }
}

async fn list_jobs(
    State(manager): State<JobManager>,
    ApiQuery(query): ApiQuery<JobsQuery>,
) -> Result<impl IntoResponse, ApiError> {
    let sort = query.sort.unwrap_or(JobSortField::Id);
    Ok(Json(
        blocking(move || -> qsuite_jobs::Result<_> {
            let market = query.market.as_deref().and_then(non_blank);
            let jobs = if query.mining_arena_id.is_some() || market.is_some() {
                manager.list_jobs_in_arena(
                    query.mining_arena_id,
                    market,
                    query.status,
                    sort,
                    query.order,
                    query.limit,
                    query.offset,
                )
            } else {
                manager.store().list_jobs_filtered(
                    query.status,
                    sort,
                    query.order,
                    manager.usd_to_cny(),
                    query.limit,
                    query.offset,
                )
            }?;
            Ok(jobs
                .into_iter()
                .map(|job| JobResponse::new(&manager, job))
                .collect::<Vec<_>>())
        })
        .await?,
    ))
}

async fn submit_job(
    State(manager): State<JobManager>,
    ApiJson(body): ApiJson<SubmitBody>,
) -> Result<impl IntoResponse, ApiError> {
    let job = blocking(move || {
        let mut req = body.request;
        let window = if let Some(nested) = body.cost_policy {
            req.cost_policy = nested.limits;
            nested.window_secs
        } else {
            body.window_secs
        };
        manager
            .submit_mining_job_with_window(req, window)
            .map(|job| JobResponse::new(&manager, job))
    })
    .await?;
    Ok((StatusCode::ACCEPTED, Json(job)))
}

async fn get_job(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(id): ApiPath<i64>,
) -> Result<impl IntoResponse, ApiError> {
    #[derive(serde::Serialize)]
    struct Detail {
        #[serde(flatten)]
        job: JobResponse,
        config_toml: Option<String>,
        state_version: i64,
        unconfirmed_llm_requests: u64,
        reconcile_actions: Vec<qsuite_jobs::MiningLlmReconcileAction>,
    }
    let is_admin = matches!(principal.task_actor(), qsuite_jobs::TaskActor::Admin);
    Ok(Json(
        blocking(move || -> qsuite_jobs::Result<_> {
            let job = manager.store().get_job(id)?;
            let config_toml = manager.public_mining_config(&job);
            let (state_version, unconfirmed_llm_requests, mut reconcile_actions) =
                manager.mining_job_reconcile_summary(id)?;
            if !is_admin {
                reconcile_actions.clear();
            }
            Ok(Detail {
                job: JobResponse::new(&manager, job),
                config_toml,
                state_version,
                unconfirmed_llm_requests,
                reconcile_actions,
            })
        })
        .await?,
    ))
}

async fn metrics(
    State(manager): State<JobManager>,
    ApiPath(id): ApiPath<i64>,
    ApiQuery(query): ApiQuery<MetricsQuery>,
) -> Result<impl IntoResponse, ApiError> {
    if query.from.zip(query.to).is_some_and(|(from, to)| from > to) {
        return Err(JobsError::Invalid("metrics start time follows end time".into()).into());
    }
    Ok(Json(
        blocking(move || {
            manager
                .store()
                .metrics(id, query.from, query.to, query.limit, query.offset)
        })
        .await?,
    ))
}

#[derive(Debug, Serialize)]
struct JobConversationsResponse {
    job_id: i64,
    runs: Vec<qsuite_jobs::RunConversationRecord>,
}

async fn conversations(
    State(manager): State<JobManager>,
    ApiPath(id): ApiPath<i64>,
) -> Result<Json<JobConversationsResponse>, ApiError> {
    let runs = blocking(move || manager.list_job_conversations(id)).await?;
    Ok(Json(JobConversationsResponse { job_id: id, runs }))
}

async fn cancel(
    State(manager): State<JobManager>,
    ApiPath(id): ApiPath<i64>,
) -> Result<impl IntoResponse, ApiError> {
    Ok(Json(
        blocking(move || {
            manager
                .cancel_job(id)
                .map(|job| JobResponse::new(&manager, job))
        })
        .await?,
    ))
}

async fn retry_job(
    State(manager): State<JobManager>,
    ApiPath(id): ApiPath<i64>,
) -> Result<impl IntoResponse, ApiError> {
    Ok(Json(
        blocking(move || {
            manager
                .retry_job(id)
                .map(|job| JobResponse::new(&manager, job))
        })
        .await?,
    ))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReconcileLlmRequestBody {
    #[serde(default)]
    expected_state_version: Option<i64>,
    action: qsuite_jobs::MiningLlmReconcileAction,
}

async fn reconcile_llm_request(
    State(manager): State<JobManager>,
    ApiPath(id): ApiPath<i64>,
    ApiJson(body): ApiJson<ReconcileLlmRequestBody>,
) -> Result<Json<qsuite_jobs::TaskViewDto>, ApiError> {
    Ok(Json(
        blocking(move || {
            manager.reconcile_mining_llm_request_view(id, body.expected_state_version, body.action)
        })
        .await?,
    ))
}

async fn update_cost_policy(
    State(manager): State<JobManager>,
    ApiPath(id): ApiPath<i64>,
    ApiJson(policy): ApiJson<CostPolicy>,
) -> Result<impl IntoResponse, ApiError> {
    Ok(Json(
        blocking(move || {
            manager
                .update_job_cost_policy(id, policy)
                .map(|job| JobResponse::new(&manager, job))
        })
        .await?,
    ))
}

async fn logs(
    State(manager): State<JobManager>,
    ApiPath(id): ApiPath<i64>,
    ApiQuery(query): ApiQuery<LogQuery>,
) -> Result<impl IntoResponse, ApiError> {
    Ok(Json(
        manager.read_logs(id, query.offset, query.limit).await?,
    ))
}
