use super::*;
type Filters = Query<BTreeMap<String, String>>;
#[allow(clippy::float_arithmetic)]
pub(super) fn ratio(n: f64, d: u64) -> Option<f64> {
    (d > 0).then(|| n / d as f64)
}
pub(super) fn routes() -> Router<JobManager> {
    Router::new()
        .route("/tasks", get(tasks))
        .route("/tasks/{id}", get(detail))
        .route("/tasks/{id}/events", get(events))
        .route("/tasks/{id}/{action}", post(command).put(command))
        .route("/workers/{id}/metrics", get(metrics))
        .route("/autoscaler/events", get(history))
        .route("/alerts", get(alerts))
}
async fn tasks(State(m): State<JobManager>, Query(q): Filters) -> Result<Json<Value>, ApiError> {
    blocking(move || m.task_page(&q)).await.map(Json)
}
async fn detail(State(m): State<JobManager>, Path(id): Path<i64>) -> Result<Json<Value>, ApiError> {
    blocking(move || m.task_view(id)).await.map(Json)
}
async fn events(
    State(m): State<JobManager>,
    Path(id): Path<i64>,
    Query(q): Filters,
) -> Result<Json<Value>, ApiError> {
    blocking(move || m.event_page(Some(id), &q)).await.map(Json)
}
async fn history(State(m): State<JobManager>, Query(q): Filters) -> Result<Json<Value>, ApiError> {
    blocking(move || m.event_page(None, &q)).await.map(Json)
}
async fn metrics(
    State(m): State<JobManager>,
    Path(id): Path<String>,
    Query(q): Filters,
) -> Result<Json<Value>, ApiError> {
    blocking(move || m.metric_series(&id, &q)).await.map(Json)
}
async fn alerts(State(m): State<JobManager>, Query(q): Filters) -> Result<Json<Value>, ApiError> {
    blocking(move || m.alert_page(&q)).await.map(Json)
}
async fn command(
    State(m): State<JobManager>,
    method: Method,
    Path((id, action)): Path<(i64, String)>,
    ApiJson(body): ApiJson<Value>,
) -> Result<Response, ApiError> {
    if (method == Method::PUT) != (action == "priority") {
        return Ok(StatusCode::METHOD_NOT_ALLOWED.into_response());
    }
    blocking(move || -> Result<_, JobsError> {
        match m.task_command(id, &action, &body) {
            Ok(t) => Ok(Json(t).into_response()),
            Err(JobsError::Conflict(message)) => Ok((
                StatusCode::CONFLICT,
                Json(json!({
                    "code": "conflict", "task": m.task_view(id)?,
                    "error": {"code": "conflict", "message": message}
                })),
            )
                .into_response()),
            Err(JobsError::Storage(qsuite_storage::StorageError::TaskConflict(_))) => Ok((
                StatusCode::CONFLICT,
                Json(json!({"code": "conflict", "task": m.task_view(id)?})),
            )
                .into_response()),
            Err(JobsError::Invalid(message)) => Ok((
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "code": "invalid_request",
                    "field": message.strip_prefix("invalid ").unwrap_or("op_id"),
                    "message": message
                })),
            )
                .into_response()),
            Err(e) => Err(e),
        }
    })
    .await
}
