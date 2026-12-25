use super::*;
type Filters = ApiQuery<BTreeMap<String, String>>;
#[allow(clippy::float_arithmetic)]
pub(super) fn ratio(n: f64, d: u64) -> Option<f64> {
    (d > 0).then_some(n / d as f64)
}
pub(super) fn routes() -> Router<JobManager> {
    Router::new()
        .route("/tasks", get(tasks))
        .route("/tasks/{id}", get(detail))
        .route("/tasks/{id}/events", get(events))
        .route("/tasks/{id}/logs", get(logs))
        .route("/tasks/{id}/{action}", post(command).put(command))
        .route("/workers/{id}/metrics", get(metrics))
        .route("/autoscaler/events", get(history))
        .route("/alerts", get(alerts))
}
async fn tasks(
    State(m): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiQuery(q): Filters,
) -> Result<Json<qsuite_jobs::TaskPageDto>, ApiError> {
    let actor = principal.task_actor();
    blocking(move || m.task_page_for(&actor, &q))
        .await
        .map(Json)
}
async fn detail(
    State(m): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(id): ApiPath<i64>,
) -> Result<Json<qsuite_jobs::TaskViewDto>, ApiError> {
    let actor = principal.task_actor();
    blocking(move || m.task_view_for(&actor, id))
        .await
        .map(Json)
}
async fn events(
    State(m): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(id): ApiPath<i64>,
    ApiQuery(q): Filters,
) -> Result<Json<qsuite_jobs::TaskEventPageDto>, ApiError> {
    let actor = principal.task_actor();
    blocking(move || m.task_event_page_for(&actor, id, &q))
        .await
        .map(Json)
}
async fn logs(
    State(m): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(id): ApiPath<i64>,
    ApiQuery(q): ApiQuery<mining::LogQuery>,
) -> Result<Json<qsuite_jobs::LogChunk>, ApiError> {
    let actor = principal.task_actor();
    Ok(Json(m.read_task_logs(&actor, id, q.offset, q.limit).await?))
}

async fn history(
    State(m): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiQuery(q): Filters,
) -> Result<Json<qsuite_jobs::AutoscalerEventPageDto>, ApiError> {
    let actor = principal.task_actor();
    blocking(move || m.autoscaler_event_page(&actor, &q))
        .await
        .map(Json)
}
async fn metrics(
    State(m): State<JobManager>,
    ApiPath(id): ApiPath<String>,
    ApiQuery(q): Filters,
) -> Result<Json<qsuite_jobs::WorkerMetricSeriesDto>, ApiError> {
    blocking(move || m.metric_series(&id, &q)).await.map(Json)
}
async fn alerts(
    State(m): State<JobManager>,
    ApiQuery(q): Filters,
) -> Result<Json<qsuite_jobs::SystemAlertPageDto>, ApiError> {
    blocking(move || m.alert_page(&q)).await.map(Json)
}
async fn command(
    State(m): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    method: Method,
    ApiPath((id, action)): ApiPath<(i64, String)>,
    body: Result<ApiJson<Value>, ApiError>,
) -> Result<Response, ApiError> {
    if (method == Method::PUT) != (action == "priority") {
        return Err(method_not_allowed().await);
    }
    let ApiJson(body) = body?;
    let actor = principal.task_actor();
    blocking(move || -> Result<_, JobsError> {
        match m.task_command_for(&actor, id, &action, &body) {
            Ok(t) => Ok(Json(t).into_response()),
            Err(
                error @ (JobsError::Conflict(_)
                | JobsError::Storage(qsuite_storage::StorageError::TaskConflict(_))),
            ) => Ok((
                StatusCode::CONFLICT,
                Json(json!({
                    "task": m.task_view_for(&actor, id)?,
                    "error": {"code": "conflict", "message": error.to_string()}
                })),
            )
                .into_response()),
            Err(JobsError::Invalid(message)) => Ok((
                StatusCode::BAD_REQUEST,
                Json(json!({"error":{
                    "code": "invalid_request",
                    "field": message.strip_prefix("invalid ").unwrap_or("op_id"),
                    "message": message
                }})),
            )
                .into_response()),
            Err(e) => Err(e),
        }
    })
    .await
}
