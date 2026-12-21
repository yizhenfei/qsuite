mod auth_routes;
mod backtests;
mod combine;
mod control;
mod curation;
mod factors;
mod gru;
mod mining;
mod mining_ranges;
mod research;
mod settings;
mod strategies;
mod studies;
mod universes;
mod workers;

use crate::auth::{self, AuthPrincipal, AuthService, LoginError};
use axum::{
    Extension, Json, Router,
    extract::{FromRequest, FromRequestParts, Path, Query, Request, State},
    http::{HeaderValue, Method, StatusCode, header, request::Parts},
    middleware::{self, Next},
    response::{Html, IntoResponse, Response},
    routing::{get, post, put},
};
use chrono::{DateTime, Utc};
use qsuite_factor_store::{
    CreateStudyCombineRunInput, CreateStudyFactorSetInput, CreateStudyInput, CurationOverride,
    CurationRunMode, CurationRunRecord, CurationStats, FactorCurationDetail, FactorCurationRecord,
    FactorFullDetail, FactorKind, FactorPage, FactorSetFilterSpec, FactorSetPreview,
    FactorSetStatus, FactorSortField, FactorSortOrder, FactorSource, FactorStatus, FactorStore,
    FactorStoreError, ListFactorsQuery, ListStudiesQuery, SingleFactorBenchmark,
    StudyCombineRunDetail, StudyCombineRunRecord, StudyDetail, StudyFactorSetDetail,
    StudyFactorSetPage, StudyFactorSetRecord, StudyPage, StudyPhaseBinding, StudyRecord,
    StudySeedOptions, StudySeedRunRecord, StudySegmentInput, StudySignalRole, StudySortField,
    StudyStatus, StudyTemplateRecord, UpdateFactorInput, UpdateStudyFactorSetInput,
    UpdateStudyInput,
};
use qsuite_jobs::{
    AutoscalerSnapshot, CombineRunListFilter, CostPolicy, JobManager, JobSortField, JobSortOrder,
    JobStatus, JobStatusFilter, JobsError, LlmModelInput, LlmProviderInput, MiningDefaults,
    PricingSourceInput, ServiceStatus, SiteSettings, SubmitMiningJobRequest,
    UpdateAutoscalerSettingsInput, UpdateSiteSettingsInput,
};
use qsuite_storage::config::ApiTokenRole;
use qsuite_storage::fs::disk_usage;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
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
        .merge(strategies::routes())
        .merge(control::routes())
        .merge(backtests::routes())
        .merge(workers::routes())
        .merge(studies::routes())
        .merge(factors::routes())
        .merge(combine::routes())
        .merge(curation::routes())
        .merge(mining::routes())
        .merge(mining_ranges::routes())
        .merge(settings::routes())
        .route(
            "/studies/{target}/gru-combines",
            get(gru::list).post(gru::start),
        )
        .route("/studies/{target}/gru-combines/{run_id}", get(gru::detail))
        .route(
            "/studies/{target}/gru-combines/{run_id}/cancel",
            post(gru::cancel),
        )
        .route("/capabilities", get(research::capabilities))
        .route("/strategy-sdk", get(research::sdk))
        .route("/factors/check", post(research::check))
        .route("/studies/{target}/factor-evals", post(research::submit))
        .route(
            "/studies/{target}/factor-evals/{eval_id}",
            get(research::evaluation),
        )
        .route(
            "/studies/{target}/factor-evals/{eval_id}/cancel",
            post(research::cancel_evaluation),
        )
        .route(
            "/studies/{target}/factor-score-exports",
            post(research::submit_score_export),
        )
        .route(
            "/studies/{target}/factor-score-exports/{export_id}",
            get(research::get_score_export),
        )
        .route(
            "/studies/{target}/factor-score-exports/{export_id}/cancel",
            post(research::cancel_score_export),
        )
        .route(
            "/studies/{target}/factor-score-exports/{export_id}/chunks/{part}",
            get(research::score_export_chunk),
        )
        .route(
            "/studies/{target}/factor-corrs",
            post(research::submit_factor_corr),
        )
        .route(
            "/studies/{target}/factor-corrs/{corr_id}",
            get(research::get_factor_corr),
        )
        .route(
            "/studies/{target}/factor-corrs/{corr_id}/cancel",
            post(research::cancel_factor_corr),
        )
        .route("/mining/universes", get(universes::list))
        .route("/mining/benchmarks", get(universes::benchmarks))
        .method_not_allowed_fallback(method_not_allowed)
        .fallback(|| async { ApiError::from(JobsError::NotFound("API route")) })
        .with_state::<AuthService>(manager)
        .layer(middleware::from_fn_with_state(auth.clone(), protect))
        .route(
            "/health",
            get(|| async {
                Json(json!({
                    "status": "ok",
                    "build_id": qsuite_worker_proto::QSUITE_BUILD_ID,
                    "protocol_version": qsuite_worker_proto::PROTOCOL_VERSION,
                }))
            }),
        )
        .route("/auth/me", get(auth_routes::auth_me))
        .route("/auth/login", post(auth_routes::login))
        .route("/auth/logout", post(auth_routes::logout))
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
    mut request: Request,
    next: Next,
) -> Result<Response, ApiError> {
    let principal = if let Some(auth) = service.enabled() {
        match auth.authenticate_bearer(request.headers()) {
            Some(Ok(principal)) => {
                auth::authorize(principal.role, request.method(), request.uri().path())
                    .map_err(|msg| ApiError(StatusCode::FORBIDDEN, "forbidden_role", msg.into()))?;
                principal
            }
            Some(Err(())) => {
                return Err(ApiError(
                    StatusCode::UNAUTHORIZED,
                    "unauthorized",
                    "invalid API token".into(),
                ));
            }
            None => {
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
                AuthPrincipal {
                    subject: auth.username().into(),
                    role: ApiTokenRole::Admin,
                    via_token: false,
                    principal_id: None,
                }
            }
        }
    } else {
        AuthPrincipal {
            subject: "local".into(),
            role: ApiTokenRole::Admin,
            via_token: false,
            principal_id: None,
        }
    };
    request.extensions_mut().insert(principal);
    Ok(next.run(request).await)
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
            JobsError::Forbidden(_) => (StatusCode::FORBIDDEN, "forbidden_role"),
            JobsError::NotFound(_) | JobsError::NotFoundOwned(_) => {
                (StatusCode::NOT_FOUND, "not_found")
            }
            JobsError::Conflict(_)
            | JobsError::Storage(qsuite_storage::StorageError::TaskConflict(_)) => {
                (StatusCode::CONFLICT, "conflict")
            }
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
        Self(
            status,
            code,
            qsuite_jobs::sanitize_public_text(&error.to_string()),
        )
    }
}

impl From<FactorStoreError> for ApiError {
    fn from(error: FactorStoreError) -> Self {
        let (status, code) = match &error {
            FactorStoreError::NotFound(_) | FactorStoreError::StudyNotFound(_) => {
                (StatusCode::NOT_FOUND, "not_found")
            }
            FactorStoreError::InvalidInput(_)
            | FactorStoreError::InvalidStatusTransition(_)
            | FactorStoreError::Factor(_) => (StatusCode::BAD_REQUEST, "invalid_request"),
            FactorStoreError::Interrupted(_)
            | FactorStoreError::Conflict(_)
            | FactorStoreError::StudyBoundaryViolation(_)
            | FactorStoreError::DuplicateName { .. }
            | FactorStoreError::DuplicateExprHash { .. } => (StatusCode::CONFLICT, "conflict"),
            _ => return Self::internal(error, "factor store request failed"),
        };
        Self(
            status,
            code,
            qsuite_jobs::sanitize_public_text(&error.to_string()),
        )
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

fn sanitize_error_opt(principal: &AuthPrincipal, field: &mut Option<String>) {
    if !principal.task_actor().is_admin()
        && let Some(msg) = field.as_deref()
    {
        *field = Some(qsuite_jobs::sanitize_public_text(msg));
    }
}

fn sanitize_string(principal: &AuthPrincipal, field: &mut String) {
    if !principal.task_actor().is_admin() {
        *field = qsuite_jobs::sanitize_public_text(field);
    }
}

struct ApiJson<T>(T);
struct DefaultJson<T>(T);
struct ApiQuery<T>(T);
struct ApiPath<T>(T);

impl<S: Send + Sync, T: DeserializeOwned + Default> FromRequest<S> for DefaultJson<T> {
    type Rejection = ApiError;
    async fn from_request(request: Request, state: &S) -> Result<Self, ApiError> {
        use axum::body::HttpBody;
        if request.body().is_end_stream() {
            return Ok(Self(T::default()));
        }
        let ApiJson(value) = ApiJson::<T>::from_request(request, state).await?;
        Ok(Self(value))
    }
}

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

#[derive(Deserialize, Default)]
struct WaitQuery {
    wait: Option<bool>,
}

fn resolve_wait(query_wait: Option<bool>, body_wait: Option<bool>) -> Result<bool, ApiError> {
    match (query_wait, body_wait) {
        (Some(q), Some(b)) if q != b => Err(ApiError(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "conflicting wait query parameter and request body field".into(),
        )),
        (Some(q), _) => Ok(q),
        (None, Some(b)) => Ok(b),
        (None, None) => Ok(false),
    }
}

fn reject_wait(query_wait: Option<bool>) -> Result<(), ApiError> {
    if query_wait == Some(true) {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "this endpoint does not support wait=true; poll the returned resource instead".into(),
        ));
    }
    Ok(())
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
    manager.factor_store()
}

fn non_blank(value: &str) -> Option<&str> {
    let value = value.trim();
    (!value.is_empty()).then_some(value)
}

fn page_limit(limit: Option<usize>) -> Result<usize, ApiError> {
    let limit = limit.unwrap_or(50);
    if !(1..=200).contains(&limit) {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "invalid_request",
            "limit must be between 1 and 200".into(),
        ));
    }
    Ok(limit)
}

fn control_response<T: Serialize>(
    result: Result<T, ApiError>,
    latest: impl FnOnce() -> Value,
) -> Result<Response, ApiError> {
    match result {
        Ok(value) => Ok(Json(value).into_response()),
        Err(ApiError(StatusCode::CONFLICT, code, message)) => Ok((
            StatusCode::CONFLICT,
            Json(json!({"error":{"code":code,"message":message},"current":latest()})),
        )
            .into_response()),
        Err(error) => Err(error),
    }
}
