mod universes;

use crate::auth::{AuthService, LoginError};
use axum::{
    Json, Router,
    extract::{FromRequest, FromRequestParts, Path, Query, Request, State},
    http::{HeaderValue, Method, StatusCode, header, request::Parts},
    middleware::{self, Next},
    response::{Html, IntoResponse, Response},
    routing::{get, post},
};
use chrono::{DateTime, Utc};
use qsuite_factor_store::{
    FactorFullDetail, FactorKind, FactorPage, FactorSortField, FactorSortOrder, FactorSource,
    FactorStatus, FactorStore, FactorStoreError, ListFactorsQuery, MiningMessageRecord,
    UpdateFactorInput,
};
use qsuite_jobs::{
    CostPolicy, JobManager, JobSortField, JobSortOrder, JobStatusFilter, JobsError, MiningDefaults,
    PricingSourceInput, ServiceStatus, SiteSettings, SubmitMiningJobRequest,
    UpdateSiteSettingsInput, maintenance::maintenance_timestamps,
};
use qsuite_jobs::{LlmModelInput, LlmProviderInput};
use qsuite_storage::{fs::disk_usage, sqlite::SqliteConfig};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{
    fs,
    io::ErrorKind,
    path::{Path as FsPath, PathBuf},
};
use tower::ServiceExt as _;
use tower_http::services::{ServeDir, ServeFile};

const SETUP: &str = "<!doctype html><html lang=\"en\"><meta charset=\"utf-8\"><title>QSuite</title><h1>QSuite daemon is running</h1><p>Build the web console into <code>web/dist</code>, or set <code>--web-dir</code> to a compiled console. The API is available at <a href=\"/api/health\">/api/health</a>.</p></html>";

pub fn build_router(manager: JobManager, web_dir: PathBuf) -> Router {
    build_router_with_auth(manager, web_dir, AuthService::disabled())
}

pub fn build_router_with_auth(manager: JobManager, web_dir: PathBuf, auth: AuthService) -> Router {
    let api = Router::new()
        .route("/status", get(status))
        .route("/factors", get(list_factors))
        .route("/factors/{target}", get(get_factor).put(update_factor))
        .route("/mining/universes", get(universes::list))
        .route("/jobs", get(list_jobs).post(submit_job))
        .route("/jobs/{id}", get(get_job))
        .route("/jobs/{id}/metrics", get(metrics))
        .route("/jobs/{id}/conversations", get(conversations))
        .route(
            "/jobs/{id}/cost-policy",
            axum::routing::put(update_cost_policy),
        )
        .route("/jobs/{id}/cancel", post(cancel))
        .route("/jobs/{id}/retry", post(retry_job))
        .route("/jobs/{id}/logs", get(logs))
        .route(
            "/settings/mining",
            get(get_mining_defaults).put(update_mining_defaults),
        )
        .route("/settings/pricing-parser", get(get_parser).put(set_parser))
        .route(
            "/settings/site",
            get(get_site_settings).put(update_site_settings),
        )
        .route("/llm/providers", get(list_providers).post(create_provider))
        .route(
            "/llm/providers/{id}",
            axum::routing::put(update_provider).delete(delete_provider),
        )
        .route("/pricing/sources", get(list_sources).post(create_source))
        .route(
            "/pricing/sources/{id}",
            get(get_source).put(update_source).delete(delete_source),
        )
        .route("/pricing/sources/{id}/sync", post(sync_source))
        .route("/llm/models", get(list_models).post(create_model))
        .route(
            "/llm/models/{id}",
            get(get_model).put(update_model).delete(delete_model),
        )
        .route("/maintenance/events", get(list_events))
        .route("/maintenance/events/{id}/approve", post(approve_event))
        .route("/maintenance/events/{id}/reject", post(reject_event))
        .method_not_allowed_fallback(method_not_allowed)
        .fallback(|| async { ApiError::from(JobsError::NotFound("API route")) })
        .with_state::<AuthService>(manager)
        .layer(middleware::from_fn_with_state(auth.clone(), protect))
        .route("/health", get(|| async { Json(json!({"status": "ok"})) }))
        .route("/auth/me", get(auth_me))
        .route("/auth/login", post(login))
        .route("/auth/logout", post(logout))
        .method_not_allowed_fallback(method_not_allowed)
        .with_state(auth);

    let index = web_dir.join("index.html");
    let fallback = get(move |request: Request| {
        let index = index.clone();
        async move {
            if tokio::fs::metadata(&index)
                .await
                .is_ok_and(|metadata| metadata.is_file())
            {
                ServeFile::new(index)
                    .oneshot(request)
                    .await
                    .expect("infallible static service")
                    .into_response()
            } else {
                Html(SETUP).into_response()
            }
        }
    });
    Router::new()
        .nest("/api", api)
        .fallback_service(ServeDir::new(web_dir).fallback(fallback))
        .layer(middleware::from_fn(no_cache_html))
}

async fn no_cache_html(request: Request, next: Next) -> Response {
    let mut response = next.run(request).await;
    if response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|content_type| content_type.starts_with("text/html"))
    {
        response
            .headers_mut()
            .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    }
    response
}

async fn method_not_allowed() -> ApiError {
    ApiError(
        StatusCode::METHOD_NOT_ALLOWED,
        "method_not_allowed",
        "method not allowed".into(),
    )
}

fn forbidden() -> ApiError {
    ApiError(
        StatusCode::FORBIDDEN,
        "forbidden",
        "cross-origin request rejected".into(),
    )
}

async fn protect(
    State(service): State<AuthService>,
    request: Request,
    next: Next,
) -> Result<Response, ApiError> {
    if let Some(auth) = service.enabled() {
        if auth.remaining(request.headers()).is_none() {
            return Err(ApiError(
                StatusCode::UNAUTHORIZED,
                "unauthorized",
                "authentication required".into(),
            ));
        }
        if matches!(
            *request.method(),
            Method::POST | Method::PUT | Method::DELETE
        ) && !auth.same_origin(request.headers())
        {
            return Err(forbidden());
        }
    }
    Ok(next.run(request).await)
}

fn auth_response(value: Value, cookie: Option<String>) -> Response {
    let mut response = Json(value).into_response();
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    if let Some(cookie) = cookie {
        response.headers_mut().insert(
            header::SET_COOKIE,
            cookie.parse().expect("ASCII session cookie"),
        );
    }
    response
}

async fn auth_me(State(service): State<AuthService>, parts: Parts) -> Response {
    let session = service.enabled().and_then(|auth| {
        auth.remaining(&parts.headers)
            .map(|remaining| (auth, remaining))
    });
    auth_response(
        json!({
            "auth_enabled":service.is_enabled(),
            "authenticated":session.is_some(),
            "username":session.map(|(auth,_)|auth.username())
        }),
        session.and_then(|(auth, remaining)| auth.renew(&parts, remaining)),
    )
}

#[derive(Deserialize)]
struct Credentials {
    username: String,
    password: String,
}

async fn login(
    State(service): State<AuthService>,
    parts: Parts,
    body: Result<ApiJson<Credentials>, ApiError>,
) -> Result<Response, ApiError> {
    let Some(auth) = service.enabled() else {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "auth_disabled",
            "authentication disabled".into(),
        ));
    };
    if !auth.same_origin(&parts.headers) {
        return Err(forbidden());
    }

    let ip = auth.client_ip(&parts);
    let ApiJson(credentials) = body?;
    match auth
        .login(ip, credentials.username, credentials.password)
        .await
    {
        Ok(()) => Ok(auth_response(
            json!({"authenticated":true,"username":auth.username()}),
            Some(auth.cookie(&parts, false)),
        )),
        Err(LoginError::Invalid) => Err(ApiError(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "用户名或密码错误".into(),
        )),
        Err(LoginError::Locked(seconds)) => {
            let error = json!({
                "code": "rate_limited",
                "message": "登录失败次数过多",
                "retry_after_secs": seconds
            });
            Ok((
                StatusCode::TOO_MANY_REQUESTS,
                [(header::RETRY_AFTER, seconds.to_string())],
                Json(json!({"error": error})),
            )
                .into_response())
        }
        Err(LoginError::Worker(error)) => {
            Err(ApiError::internal(error, "password verification failed"))
        }
    }
}

async fn logout(State(service): State<AuthService>, parts: Parts) -> Result<Response, ApiError> {
    let cookie = if let Some(auth) = service.enabled() {
        if !auth.same_origin(&parts.headers) {
            return Err(forbidden());
        }
        Some(auth.cookie(&parts, true))
    } else {
        None
    };
    Ok(auth_response(json!({"authenticated":false}), cookie))
}

struct ApiError(StatusCode, &'static str, String);

impl ApiError {
    fn internal(error: impl std::fmt::Display, context: &str) -> Self {
        tracing::error!(%error, "{context}");
        Self(
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal_error",
            "internal service error".into(),
        )
    }
}

impl From<JobsError> for ApiError {
    fn from(error: JobsError) -> Self {
        let (status, code) = match &error {
            JobsError::Invalid(_) => (StatusCode::BAD_REQUEST, "invalid_request"),
            JobsError::NotFound(_) => (StatusCode::NOT_FOUND, "not_found"),
            JobsError::Conflict(_) => (StatusCode::CONFLICT, "conflict"),
            JobsError::External(_)
            | JobsError::Pricing(
                qsuite_pricing::PricingError::Fetch(_) | qsuite_pricing::PricingError::Llm(_),
            ) => (StatusCode::BAD_GATEWAY, "external_error"),
            JobsError::Pricing(qsuite_pricing::PricingError::Invalid(_)) => {
                (StatusCode::UNPROCESSABLE_ENTITY, "invalid_pricing")
            }
            JobsError::Database(_)
            | JobsError::Io(_)
            | JobsError::Storage(_)
            | JobsError::Json(_) => (StatusCode::INTERNAL_SERVER_ERROR, "internal_error"),
        };
        if status == StatusCode::INTERNAL_SERVER_ERROR {
            return Self::internal(error, "API request failed");
        }
        Self(status, code, error.to_string())
    }
}

impl From<FactorStoreError> for ApiError {
    fn from(error: FactorStoreError) -> Self {
        let (status, code) = match &error {
            FactorStoreError::NotFound(_) => (StatusCode::NOT_FOUND, "not_found"),
            FactorStoreError::InvalidInput(_)
            | FactorStoreError::InvalidStatusTransition(_)
            | FactorStoreError::Factor(_) => (StatusCode::BAD_REQUEST, "invalid_request"),
            FactorStoreError::DuplicateName { .. } | FactorStoreError::DuplicateExprHash { .. } => {
                (StatusCode::CONFLICT, "conflict")
            }
            _ => return Self::internal(error, "factor store request failed"),
        };
        Self(status, code, error.to_string())
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (
            self.0,
            Json(json!({"error": {"code": self.1, "message": self.2}})),
        )
            .into_response()
    }
}

struct ApiJson<T>(T);
struct ApiQuery<T>(T);
struct ApiPath<T>(T);

impl<S: Send + Sync, T: DeserializeOwned> FromRequest<S> for ApiJson<T> {
    type Rejection = ApiError;

    async fn from_request(request: Request, state: &S) -> Result<Self, ApiError> {
        Json::<T>::from_request(request, state)
            .await
            .map(|Json(body)| Self(body))
            .map_err(|error| {
                ApiError(
                    error.status(),
                    "invalid_json",
                    "invalid JSON request body".into(),
                )
            })
    }
}

impl<S: Send + Sync, T: DeserializeOwned> FromRequestParts<S> for ApiQuery<T> {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, ApiError> {
        Query::<T>::from_request_parts(parts, state)
            .await
            .map(|Query(query)| Self(query))
            .map_err(|error| ApiError(error.status(), "invalid_query", error.body_text()))
    }
}

impl<S: Send + Sync, T: DeserializeOwned + Send> FromRequestParts<S> for ApiPath<T> {
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, ApiError> {
        Path::<T>::from_request_parts(parts, state)
            .await
            .map(|Path(path)| Self(path))
            .map_err(|error| ApiError(error.status(), "invalid_path", error.body_text()))
    }
}

async fn blocking<T: Send + 'static, E: Into<ApiError> + Send + 'static>(
    work: impl FnOnce() -> Result<T, E> + Send + 'static,
) -> Result<T, ApiError> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|error| ApiError::internal(error, "API task failed"))?
        .map_err(Into::into)
}

fn factor_store(manager: &JobManager) -> FactorStore {
    FactorStore::with_config(
        manager.layout().db_path(),
        &SqliteConfig::from(manager.storage_settings()),
    )
}

#[derive(Deserialize)]
struct ListFactorsParams {
    kind: Option<FactorKind>,
    status: Option<FactorStatus>,
    source: Option<FactorSource>,
    universe: Option<String>,
    q: Option<String>,
    sort: Option<FactorSortField>,
    order: Option<FactorSortOrder>,
    limit: Option<usize>,
    offset: Option<usize>,
}

fn non_blank(value: &str) -> Option<&str> {
    let value = value.trim();
    (!value.is_empty()).then_some(value)
}

async fn list_factors(
    State(manager): State<JobManager>,
    ApiQuery(params): ApiQuery<ListFactorsParams>,
) -> Result<Json<FactorPage>, ApiError> {
    let limit = params.limit.unwrap_or(50);
    if !(1..=200).contains(&limit) {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "limit must be between 1 and 200".into(),
        ));
    }
    let query = ListFactorsQuery {
        kind: params.kind,
        status: params.status,
        source: params.source,
        universe: params
            .universe
            .as_deref()
            .and_then(non_blank)
            .map(str::to_owned),
        query: params.q.as_deref().and_then(non_blank).map(str::to_owned),
        sort: params.sort.unwrap_or(FactorSortField::UpdatedAt),
        order: params.order,
        limit,
        offset: params.offset.unwrap_or(0),
        ..Default::default()
    };
    Ok(Json(
        blocking(move || factor_store(&manager).list_factors_page(&query)).await?,
    ))
}

async fn get_factor(
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
) -> Result<Json<FactorFullDetail>, ApiError> {
    Ok(Json(
        blocking(move || factor_store(&manager).get_factor_full_detail(&target)).await?,
    ))
}

#[derive(Deserialize)]
struct UpdateFactorBody {
    status: Option<FactorStatus>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    name: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    description: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    status_note: Option<Option<String>>,
}

fn deserialize_double_option<'de, D>(deserializer: D) -> Result<Option<Option<String>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Option::<String>::deserialize(deserializer).map(Some)
}

async fn update_factor(
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
    ApiJson(body): ApiJson<UpdateFactorBody>,
) -> Result<Json<FactorFullDetail>, ApiError> {
    Ok(Json(
        blocking(move || {
            let store = factor_store(&manager);
            let updated = store.update_factor(UpdateFactorInput {
                target: &target,
                status: body.status,
                name: body
                    .name
                    .as_ref()
                    .map(|value| value.as_deref().and_then(non_blank)),
                description: body
                    .description
                    .as_ref()
                    .map(|value| value.as_deref().and_then(non_blank)),
                status_note: body
                    .status_note
                    .as_ref()
                    .map(|value| value.as_deref().and_then(non_blank)),
            })?;
            store.get_factor_full_detail(&updated.id.to_string())
        })
        .await?,
    ))
}

fn default_limit() -> u32 {
    100
}
fn log_limit() -> u64 {
    16 * 1024
}

#[derive(Deserialize)]
struct JobsQuery {
    status: Option<JobStatusFilter>,
    sort: Option<JobSortField>,
    order: Option<JobSortOrder>,
    #[serde(default = "default_limit")]
    limit: u32,
    #[serde(default)]
    offset: u64,
}

#[derive(Deserialize)]
struct EventsQuery {
    status: Option<String>,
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
struct LogQuery {
    #[serde(default)]
    offset: u64,
    #[serde(default = "log_limit")]
    limit: u64,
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

async fn status(State(manager): State<JobManager>) -> Result<impl IntoResponse, ApiError> {
    #[derive(Serialize)]
    struct StatusResponse {
        #[serde(flatten)]
        service: ServiceStatus,
        storage: Value,
    }

    Ok(Json(
        blocking(move || -> qsuite_jobs::Result<_> {
            Ok(StatusResponse {
                service: manager.status()?,
                storage: storage_status(&manager)?,
            })
        })
        .await?,
    ))
}

fn storage_status(manager: &JobManager) -> qsuite_jobs::Result<Value> {
    let layout = manager.layout();
    let probe_disk = |path: &FsPath| {
        disk_usage(path)
            .inspect_err(
                |error| tracing::warn!(path = %path.display(), %error, "disk probe failed"),
            )
            .ok()
    };
    let home_disk = probe_disk(&layout.home_dir);
    let backup_disk = probe_disk(&layout.backup_dir);
    let db_path = layout.db_path();
    let mut wal_path = db_path.as_os_str().to_owned();
    wal_path.push("-wal");
    let timestamps = maintenance_timestamps(layout);

    Ok(json!({
        "config_path": layout.config_path.as_ref().map(|path| path.to_string_lossy()),
        "config_source": layout.config_source,
        "home_dir": layout.home_dir.to_string_lossy(),
        "home_source": layout.home_source,
        "market_dir": layout.market_dir.to_string_lossy(),
        "market_source": layout.market_source,
        "market_read_only": layout.market_read_only,
        "db_path": db_path.to_string_lossy(),
        "artifacts_dir": layout.artifacts_dir().to_string_lossy(),
        "jobs_dir": layout.jobs_dir().to_string_lossy(),
        "log_dir": layout.log_dir.to_string_lossy(),
        "log_source": layout.log_source,
        "cache_dir": layout.cache_dir.to_string_lossy(),
        "cache_source": layout.cache_source,
        "backup_dir": layout.backup_dir.to_string_lossy(),
        "backup_source": layout.backup_source,
        "home_total_bytes": home_disk.as_ref().map(|disk| disk.total_bytes),
        "home_free_bytes": home_disk.map(|disk| disk.free_bytes),
        "home_free_percent": home_disk.map(|disk| disk.free_percent),
        "backup_free_bytes": backup_disk.map(|disk| disk.free_bytes),
        "backup_free_percent": backup_disk.map(|disk| disk.free_percent),
        "db_size_bytes": file_size(&db_path, None),
        "wal_size_bytes": file_size(FsPath::new(&wal_path), Some(0)),
        "last_backup_at": timestamps.last_backup_at,
        "last_quick_check_at": timestamps.last_quick_check_at,
        "active_alerts": manager.store().active_storage_alerts()?,
    }))
}

fn file_size(path: &FsPath, missing: Option<u64>) -> Option<u64> {
    match fs::metadata(path) {
        Ok(metadata) => Some(metadata.len()),
        Err(error) if error.kind() == ErrorKind::NotFound => missing,
        Err(error) => {
            tracing::warn!(path = %path.display(), %error, "could not read file size");
            None
        }
    }
}

async fn list_jobs(
    State(manager): State<JobManager>,
    ApiQuery(query): ApiQuery<JobsQuery>,
) -> Result<impl IntoResponse, ApiError> {
    let usd_to_cny = manager.usd_to_cny();
    Ok(Json(
        blocking(move || {
            manager.store().list_jobs_filtered(
                query.status,
                query.sort.unwrap_or(JobSortField::Id),
                query.order,
                usd_to_cny,
                query.limit,
                query.offset,
            )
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
        manager.submit_mining_job_with_window(req, window)
    })
    .await?;
    Ok((StatusCode::CREATED, Json(job)))
}

async fn get_job(
    State(manager): State<JobManager>,
    ApiPath(id): ApiPath<i64>,
) -> Result<impl IntoResponse, ApiError> {
    #[derive(serde::Serialize)]
    struct Detail {
        #[serde(flatten)]
        job: qsuite_jobs::Job,
        config_toml: Option<String>,
    }
    Ok(Json(
        blocking(move || -> qsuite_jobs::Result<_> {
            let job = manager.store().get_job(id)?;
            let config_toml = manager.public_mining_config(&job);
            Ok(Detail { job, config_toml })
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
    runs: Vec<RunConversation>,
}

#[derive(Debug, Serialize)]
struct RunConversation {
    wave_no: u64,
    run_id: i64,
    model: Option<String>,
    status: Option<String>,
    started_at: Option<String>,
    messages: Vec<MiningMessageRecord>,
}

async fn conversations(
    State(manager): State<JobManager>,
    ApiPath(id): ApiPath<i64>,
) -> Result<Json<JobConversationsResponse>, ApiError> {
    let references = manager.list_job_runs(id).await?;
    let response = tokio::task::spawn_blocking(move || {
        let store = factor_store(&manager);
        let mut runs = Vec::with_capacity(references.len());
        for reference in references {
            let (model, status, started_at) = match store.get_mining_run(reference.run_id) {
                Ok(run) => (
                    Some(run.model),
                    Some(run.status.to_string()),
                    Some(run.started_at),
                ),
                Err(FactorStoreError::NotFound(_)) => (None, None, None),
                Err(error) => return Err(error),
            };
            runs.push(RunConversation {
                wave_no: reference.wave_no,
                run_id: reference.run_id,
                model,
                status,
                started_at,
                messages: store.list_mining_messages(reference.run_id)?,
            });
        }
        Ok(JobConversationsResponse { job_id: id, runs })
    })
    .await
    .map_err(|error| ApiError::internal(error, "API task failed"))?
    .map_err(|error| ApiError::internal(error, "could not load job conversations"))?;
    Ok(Json(response))
}

async fn cancel(
    State(manager): State<JobManager>,
    ApiPath(id): ApiPath<i64>,
) -> Result<impl IntoResponse, ApiError> {
    Ok(Json(blocking(move || manager.cancel_job(id)).await?))
}

async fn retry_job(
    State(manager): State<JobManager>,
    ApiPath(id): ApiPath<i64>,
) -> Result<impl IntoResponse, ApiError> {
    Ok(Json(blocking(move || manager.retry_job(id)).await?))
}

async fn update_cost_policy(
    State(manager): State<JobManager>,
    ApiPath(id): ApiPath<i64>,
    ApiJson(policy): ApiJson<CostPolicy>,
) -> Result<impl IntoResponse, ApiError> {
    Ok(Json(
        blocking(move || manager.update_job_cost_policy(id, policy)).await?,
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

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ParserSetting {
    #[serde(deserialize_with = "Deserialize::deserialize")]
    model_id: Option<i64>,
}

async fn get_parser(State(manager): State<JobManager>) -> Result<impl IntoResponse, ApiError> {
    Ok(Json(ParserSetting {
        model_id: blocking(move || manager.store().get_pricing_parser_model_id()).await?,
    }))
}

async fn set_parser(
    State(manager): State<JobManager>,
    ApiJson(input): ApiJson<ParserSetting>,
) -> Result<impl IntoResponse, ApiError> {
    blocking(move || manager.store().set_pricing_parser_model_id(input.model_id)).await?;
    Ok(Json(input))
}

#[derive(serde::Serialize)]
struct MiningSettings {
    current: MiningDefaults,
    defaults: MiningDefaults,
}

impl MiningSettings {
    fn new(current: MiningDefaults) -> qsuite_jobs::Result<Self> {
        Ok(Self {
            current,
            defaults: MiningDefaults::factory()?,
        })
    }
}

async fn get_mining_defaults(
    State(manager): State<JobManager>,
) -> Result<Json<MiningSettings>, ApiError> {
    Ok(Json(
        blocking(move || MiningSettings::new(manager.store().mining_defaults()?)).await?,
    ))
}

async fn update_mining_defaults(
    State(manager): State<JobManager>,
    ApiJson(body): ApiJson<MiningDefaults>,
) -> Result<Json<MiningSettings>, ApiError> {
    Ok(Json(
        blocking(move || MiningSettings::new(manager.store().set_mining_defaults(body)?)).await?,
    ))
}

async fn get_site_settings(State(manager): State<JobManager>) -> Json<SiteSettings> {
    Json(manager.site_settings())
}

async fn update_site_settings(
    State(manager): State<JobManager>,
    ApiJson(body): ApiJson<UpdateSiteSettingsInput>,
) -> Result<Json<SiteSettings>, ApiError> {
    Ok(Json(
        blocking(move || manager.update_site_settings(body)).await?,
    ))
}

async fn list_providers(State(manager): State<JobManager>) -> Result<impl IntoResponse, ApiError> {
    Ok(Json(
        blocking(move || manager.list_providers_with_key_status()).await?,
    ))
}

async fn create_provider(
    State(manager): State<JobManager>,
    ApiJson(input): ApiJson<LlmProviderInput>,
) -> Result<impl IntoResponse, ApiError> {
    Ok((
        StatusCode::CREATED,
        Json(blocking(move || manager.store().create_provider(&input)).await?),
    ))
}

async fn update_provider(
    State(manager): State<JobManager>,
    ApiPath(id): ApiPath<String>,
    ApiJson(input): ApiJson<LlmProviderInput>,
) -> Result<impl IntoResponse, ApiError> {
    Ok(Json(
        blocking(move || manager.store().update_provider(&id, &input)).await?,
    ))
}

async fn delete_provider(
    State(manager): State<JobManager>,
    ApiPath(id): ApiPath<String>,
) -> Result<impl IntoResponse, ApiError> {
    let deleted = id.clone();
    blocking(move || manager.store().delete_provider(&id)).await?;
    Ok(Json(json!({"id":deleted,"deleted":true})))
}

async fn list_sources(State(manager): State<JobManager>) -> Result<impl IntoResponse, ApiError> {
    Ok(Json(
        blocking(move || manager.store().list_sources()).await?,
    ))
}

async fn get_source(
    State(manager): State<JobManager>,
    ApiPath(id): ApiPath<i64>,
) -> Result<impl IntoResponse, ApiError> {
    Ok(Json(
        blocking(move || manager.store().get_source(id)).await?,
    ))
}

async fn create_source(
    State(manager): State<JobManager>,
    ApiJson(input): ApiJson<PricingSourceInput>,
) -> Result<impl IntoResponse, ApiError> {
    Ok((
        StatusCode::CREATED,
        Json(blocking(move || manager.store().create_source(&input)).await?),
    ))
}

async fn update_source(
    State(manager): State<JobManager>,
    ApiPath(id): ApiPath<i64>,
    ApiJson(input): ApiJson<PricingSourceInput>,
) -> Result<impl IntoResponse, ApiError> {
    Ok(Json(
        blocking(move || manager.store().update_source(id, &input)).await?,
    ))
}

async fn delete_source(
    State(manager): State<JobManager>,
    ApiPath(id): ApiPath<i64>,
) -> Result<impl IntoResponse, ApiError> {
    blocking(move || manager.store().delete_source(id)).await?;
    Ok(Json(json!({"id": id, "deleted": true})))
}

async fn sync_source(
    State(manager): State<JobManager>,
    ApiPath(id): ApiPath<i64>,
) -> Result<impl IntoResponse, ApiError> {
    Ok(Json(manager.sync_pricing_source(id).await?))
}

async fn list_models(State(manager): State<JobManager>) -> Result<impl IntoResponse, ApiError> {
    Ok(Json(blocking(move || manager.store().list_models()).await?))
}

async fn get_model(
    State(manager): State<JobManager>,
    ApiPath(id): ApiPath<i64>,
) -> Result<impl IntoResponse, ApiError> {
    Ok(Json(blocking(move || manager.store().get_model(id)).await?))
}

async fn create_model(
    State(manager): State<JobManager>,
    ApiJson(input): ApiJson<LlmModelInput>,
) -> Result<impl IntoResponse, ApiError> {
    Ok((
        StatusCode::CREATED,
        Json(blocking(move || manager.store().create_model(&input)).await?),
    ))
}

async fn update_model(
    State(manager): State<JobManager>,
    ApiPath(id): ApiPath<i64>,
    ApiJson(input): ApiJson<LlmModelInput>,
) -> Result<impl IntoResponse, ApiError> {
    Ok(Json(
        blocking(move || manager.store().update_model(id, &input)).await?,
    ))
}

async fn delete_model(
    State(manager): State<JobManager>,
    ApiPath(id): ApiPath<i64>,
) -> Result<impl IntoResponse, ApiError> {
    blocking(move || manager.store().delete_model(id)).await?;
    Ok(Json(json!({"id": id, "deleted": true})))
}

async fn list_events(
    State(manager): State<JobManager>,
    ApiQuery(query): ApiQuery<EventsQuery>,
) -> Result<impl IntoResponse, ApiError> {
    Ok(Json(
        blocking(move || {
            manager
                .store()
                .list_events(query.status.as_deref(), query.limit, query.offset)
        })
        .await?,
    ))
}

async fn approve_event(
    State(manager): State<JobManager>,
    ApiPath(id): ApiPath<i64>,
) -> Result<impl IntoResponse, ApiError> {
    Ok(Json(
        blocking(move || manager.store().approve_event(id)).await?,
    ))
}

async fn reject_event(
    State(manager): State<JobManager>,
    ApiPath(id): ApiPath<i64>,
) -> Result<impl IntoResponse, ApiError> {
    Ok(Json(
        blocking(move || manager.store().reject_event(id)).await?,
    ))
}
