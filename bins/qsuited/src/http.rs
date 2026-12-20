mod backtests;
mod control;
mod gru;
mod research;
mod strategies;
mod universes;

use crate::auth::{self, AuthPrincipal, AuthService, LoginError};
use axum::{
    Json, Router,
    extract::{FromRequest, FromRequestParts, Path, Query, Request, State},
    http::{HeaderValue, Method, StatusCode, header, request::Parts},
    middleware::{self, Next},
    response::{Html, IntoResponse, Response},
    routing::{get, post, put},
};
use chrono::{DateTime, Utc};
use qsuite_factor_store::{
    AdvanceWarning, CreateStudyCombineRunInput, CreateStudyFactorSetInput, CreateStudyInput,
    CurationOverride, CurationRunMode, CurationRunRecord, CurationStats, FactorCurationDetail,
    FactorCurationRecord, FactorFullDetail, FactorKind, FactorPage, FactorSetFilterSpec,
    FactorSetPreview, FactorSetStatus, FactorSortField, FactorSortOrder, FactorSource,
    FactorStatus, FactorStore, FactorStoreError, ListFactorsQuery, ListStudiesQuery,
    MiningMessageRecord, SingleFactorBenchmark, StudyCombineRunDetail, StudyCombineRunRecord,
    StudyDetail, StudyFactorSetDetail, StudyFactorSetRecord, StudyPage, StudyPhaseBinding,
    StudyRecord, StudySeedOptions, StudySeedRunRecord, StudySegmentInput, StudyStatus,
    StudyTemplateRecord, UpdateFactorInput, UpdateStudyFactorSetInput, UpdateStudyInput,
};
use qsuite_jobs::{
    AutoscalerSnapshot, BackgroundTask, BackgroundTaskFilter, BackgroundTaskKind,
    BackgroundTaskPage, CombineRunListFilter, CostPolicy, JobManager, JobSortField, JobSortOrder,
    JobStatus, JobStatusFilter, JobsError, MiningDefaults, PricingSourceInput, ServiceStatus,
    SiteSettings, SubmitBackgroundTaskInput, SubmitMiningJobRequest, UpdateAutoscalerSettingsInput,
    UpdateSiteSettingsInput,
};
use qsuite_jobs::{LlmModelInput, LlmProviderInput};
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
        .route("/status", get(status))
        .route("/workers", get(list_workers))
        .route("/workers/{id}/{action}", post(worker_action))
        .route("/autoscaler", get(autoscaler))
        .route("/autoscaler/settings", put(update_autoscaler_settings))
        .route(
            "/autoscaler/release-all",
            post(release_all_autoscaler_instances),
        )
        .route("/study-templates", get(study_templates))
        .route("/studies", get(list_studies).post(create_study))
        .route("/studies/{target}", get(get_study).put(update_study))
        .route("/studies/{target}/set-default", post(set_default_study))
        .route("/studies/{target}/advance", post(advance_study))
        .route("/studies/{target}/seed", post(seed_study))
        .route("/studies/{target}/seed-runs", get(list_seed_runs))
        .route("/studies/{target}/seed-runs/{run_id}", get(get_seed_run))
        .route(
            "/studies/{target}/factor-sets",
            get(list_factor_sets).post(create_factor_set),
        )
        .route(
            "/studies/{target}/factor-sets/preview",
            post(preview_factor_set),
        )
        .route(
            "/studies/{target}/factor-sets/{set_id}/cancel",
            post(cancel_factor_set),
        )
        .route(
            "/studies/{target}/factor-sets/{set_id}/retry",
            post(retry_factor_set),
        )
        .route(
            "/studies/{target}/factor-sets/{set_id}/accept",
            post(accept_study_factor_set),
        )
        .route(
            "/studies/{target}/factor-sets/{set_id}",
            get(get_factor_set)
                .put(update_factor_set)
                .delete(delete_factor_set),
        )
        .route(
            "/studies/{target}/gru-runs",
            get(gru::list).post(gru::start),
        )
        .route("/studies/{target}/gru-runs/{run_id}", get(gru::detail))
        .route(
            "/studies/{target}/gru-runs/{run_id}/cancel",
            post(gru::cancel),
        )
        .route(
            "/studies/{target}/combine-runs",
            get(list_combine_runs).post(start_combine_run),
        )
        .route(
            "/studies/{target}/combine-runs/{run_id}",
            get(get_combine_run),
        )
        .route(
            "/studies/{target}/combine-runs/{run_id}/cancel",
            post(cancel_combine_run),
        )
        .route(
            "/studies/{target}/single-factor-benchmark",
            get(single_factor_benchmark),
        )
        .route(
            "/studies/{target}/seed-runs/{run_id}/cancel",
            post(cancel_seed_run),
        )
        .route(
            "/studies/{target}/seed-runs/{run_id}/retry",
            post(retry_seed_run),
        )
        .route(
            "/background-tasks",
            get(list_background_tasks).post(submit_background_task),
        )
        .route("/background-tasks/{id}", get(get_background_task))
        .route("/background-tasks/{id}/pause", post(pause_background_task))
        .route(
            "/background-tasks/{id}/resume",
            post(resume_background_task),
        )
        .route(
            "/background-tasks/{id}/cancel",
            post(cancel_background_task),
        )
        .route("/curation/stats", get(curation_stats))
        .route("/curation/run", post(run_curation))
        .route("/curation/tasks/{id}", get(get_curation_task))
        .route("/curation/runs/{id}", get(get_curation_run))
        .route("/factors/{target}/curation", get(get_factor_curation))
        .route(
            "/factors/{target}/curation-override",
            put(set_curation_override),
        )
        .route("/capabilities", get(research::capabilities))
        .route("/strategy-sdk", get(research::sdk))
        .route("/factors/check", post(research::check))
        .route("/factors", get(list_factors).post(research::create))
        .route("/studies/{target}/factor-evals", post(research::submit))
        .route(
            "/studies/{target}/factor-evals/{eval_id}",
            get(research::evaluation),
        )
        .route(
            "/studies/{target}/factor-evals/{eval_id}/cancel",
            post(research::cancel_evaluation),
        )
        .route("/factors/{target}", get(get_factor).put(update_factor))
        .route("/mining/universes", get(universes::list))
        .route("/mining/benchmarks", get(universes::benchmarks))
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
        .route(
            "/jobs/{id}/reconcile-llm-request",
            post(reconcile_llm_request),
        )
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
                }
            }
        }
    } else {
        AuthPrincipal {
            subject: "local".into(),
            role: ApiTokenRole::Admin,
            via_token: false,
        }
    };
    request.extensions_mut().insert(principal);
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
    let Some(auth) = service.enabled() else {
        return auth_response(
            json!({"enabled":false,"authenticated":true,"username":null,"role":"admin","via_token":false}),
            None,
        );
    };
    let (principal, cookie) = match auth.authenticate_bearer(&parts.headers) {
        Some(result) => (result.ok(), None),
        None => match auth.remaining(&parts.headers) {
            Some(remaining) => (
                Some(AuthPrincipal {
                    subject: auth.username().into(),
                    role: ApiTokenRole::Admin,
                    via_token: false,
                }),
                auth.renew(&parts, remaining),
            ),
            None => (None, None),
        },
    };
    auth_response(
        json!({
            "enabled":true,
            "authenticated":principal.is_some(),
            "username":principal.as_ref().map(|p| &p.subject),
            "role":principal.as_ref().map(|p| p.role.as_str()),
            "via_token":principal.is_some_and(|p| p.via_token),
        }),
        cookie,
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
        Self(status, code, error.to_string())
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
struct DefaultJson<T>(T);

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
    manager.factor_store()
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

async fn study_templates(
    State(manager): State<JobManager>,
) -> Result<Json<Vec<StudyTemplateRecord>>, ApiError> {
    Ok(Json(
        blocking(move || factor_store(&manager).list_study_templates()).await?,
    ))
}

#[derive(Deserialize)]
struct ListStudiesParams {
    status: Option<StudyStatus>,
    universe: Option<String>,
    q: Option<String>,
    limit: Option<usize>,
    offset: Option<usize>,
}

async fn list_studies(
    State(manager): State<JobManager>,
    ApiQuery(params): ApiQuery<ListStudiesParams>,
) -> Result<Json<StudyPage>, ApiError> {
    let query = ListStudiesQuery {
        status: params.status,
        universe: params
            .universe
            .as_deref()
            .and_then(non_blank)
            .map(str::to_owned),
        query: params.q.as_deref().and_then(non_blank).map(str::to_owned),
        limit: page_limit(params.limit)?,
        offset: params.offset.unwrap_or_default(),
    };
    Ok(Json(
        blocking(move || factor_store(&manager).list_studies_page(&query)).await?,
    ))
}

#[derive(Deserialize)]
struct CreateStudyBody {
    name: String,
    #[serde(default)]
    description: String,
    universe: String,
    benchmark: Option<String>,
    min_list_days: Option<i32>,
    neutralize: String,
    exec_price: Option<String>,
    segments: Vec<StudySegmentInput>,
    phases: Vec<StudyPhaseBinding>,
    #[serde(default)]
    set_default: bool,
}

async fn create_study(
    State(manager): State<JobManager>,
    axum::Extension(principal): axum::Extension<AuthPrincipal>,
    ApiJson(body): ApiJson<CreateStudyBody>,
) -> Result<(StatusCode, Json<StudyRecord>), ApiError> {
    if body.set_default && principal.role != qsuite_storage::config::ApiTokenRole::Admin {
        return Err(ApiError(
            StatusCode::FORBIDDEN,
            "forbidden_role",
            "setting the default study requires admin role".into(),
        ));
    }
    let study = blocking(move || {
        let universe = body.universe.trim();
        let benchmark = body.benchmark.as_deref().unwrap_or_else(|| {
            if universe.parse::<qsuite_core::SecurityId>().is_ok() {
                universe
            } else {
                "000300.SH"
            }
        });
        factor_store(&manager).create_study(CreateStudyInput {
            name: &body.name,
            description: &body.description,
            universe,
            benchmark,
            min_list_days: body.min_list_days.unwrap_or(60),
            neutralize: &body.neutralize,
            exec_price: body.exec_price.as_deref().unwrap_or("open"),
            segments: &body.segments,
            phases: &body.phases,
            set_default: body.set_default,
        })
    })
    .await?;
    Ok((StatusCode::CREATED, Json(study)))
}

#[derive(Serialize)]
struct StudyDetailResponse {
    #[serde(flatten)]
    detail: StudyDetail,
    job_counts: BTreeMap<JobStatus, u64>,
}

fn study_detail(
    manager: &JobManager,
    store: &FactorStore,
    target: &str,
) -> Result<Json<StudyDetailResponse>, ApiError> {
    let mut detail = store.get_study_detail(target)?;
    let job_counts = manager.job_counts_in_study(Some(detail.study.id))?;
    let active_jobs = job_counts.get(&JobStatus::Queued).copied().unwrap_or(0)
        + job_counts.get(&JobStatus::Running).copied().unwrap_or(0);
    let active_bt = manager.active_backtest_tasks_in_study(detail.study.id)?;
    let can_advance = detail.study.status == StudyStatus::Active
        && detail
            .study
            .segment(detail.study.current_segment_seq + 1)
            .is_some();
    if can_advance && active_jobs > 0 {
        detail.advance_warnings.insert(
            0,
            AdvanceWarning {
                code: "active_jobs".into(),
                message: format!(
                    "当前课题仍有 {active_jobs} 个运行或排队中的挖掘任务，确认推进后将自动取消。"
                ),
            },
        );
    }
    if can_advance && active_bt > 0 {
        detail.advance_warnings.push(AdvanceWarning {
            code: "active_backtest_tasks".into(),
            message: format!(
                "当前课题仍有 {active_bt} 个运行或排队中的策略回测任务，确认推进后将自动取消。"
            ),
        });
    }
    Ok(Json(StudyDetailResponse { detail, job_counts }))
}

async fn get_study(
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
) -> Result<Json<StudyDetailResponse>, ApiError> {
    blocking(move || study_detail(&manager, &factor_store(&manager), &target)).await
}

#[derive(Deserialize)]
struct UpdateStudyBody {
    name: Option<String>,
    description: Option<String>,
    status: Option<StudyStatus>,
    universe: Option<String>,
    benchmark: Option<String>,
    min_list_days: Option<i32>,
    neutralize: Option<String>,
    exec_price: Option<String>,
    segments: Option<Vec<StudySegmentInput>>,
    phases: Option<Vec<StudyPhaseBinding>>,
}

async fn update_study(
    State(manager): State<JobManager>,
    axum::Extension(principal): axum::Extension<AuthPrincipal>,
    ApiPath(target): ApiPath<String>,
    ApiJson(body): ApiJson<UpdateStudyBody>,
) -> Result<Json<StudyDetailResponse>, ApiError> {
    if body.status.is_some() && principal.role != qsuite_storage::config::ApiTokenRole::Admin {
        return Err(ApiError(
            StatusCode::FORBIDDEN,
            "forbidden_role",
            "changing study status requires admin role (perform in Web console)".into(),
        ));
    }
    blocking(move || {
        let updated = manager.update_study(
            &target,
            UpdateStudyInput {
                name: body.name.as_deref(),
                description: body.description.as_deref(),
                status: body.status,
                universe: body.universe.as_deref(),
                benchmark: body.benchmark.as_deref(),
                min_list_days: body.min_list_days,
                neutralize: body.neutralize.as_deref(),
                exec_price: body.exec_price.as_deref(),
                segments: body.segments.as_deref(),
                phases: body.phases.as_deref(),
            },
        )?;
        study_detail(&manager, &manager.factor_store(), &updated.id.to_string())
    })
    .await
}

async fn set_default_study(
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
) -> Result<Json<StudyDetailResponse>, ApiError> {
    blocking(move || {
        let store = factor_store(&manager);
        let updated = store.set_default_study(&target)?;
        study_detail(&manager, &store, &updated.id.to_string())
    })
    .await
}

async fn advance_study(
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
) -> Result<Json<StudyDetailResponse>, ApiError> {
    blocking(move || {
        let advanced = manager.advance_study(&target)?;
        study_detail(&manager, &manager.factor_store(), &advanced.id.to_string())
    })
    .await
}

#[derive(Deserialize)]
struct ListFactorsParams {
    filter: Option<String>,
    missing_research_after: Option<i64>,
    study_id: Option<i64>,
    segment_seq: Option<i32>,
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
    let limit = page_limit(params.limit)?;
    let query = ListFactorsQuery {
        missing_research_after: params.missing_research_after,
        research: params
            .filter
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .map_err(|e| JobsError::Invalid(format!("invalid factor filter: {e}")))?
            .unwrap_or_default(),
        study_id: params.study_id,
        segment_seq: params.segment_seq,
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

#[derive(Deserialize, Default)]
struct FactorScopeParams {
    study_id: Option<i64>,
}

#[derive(Default, Deserialize)]
struct RunCurationBody {
    mode: Option<CurationRunMode>,
    #[serde(default)]
    wait: bool,
}

#[derive(Deserialize)]
struct OverrideBody {
    #[serde(rename = "override", deserialize_with = "Option::deserialize")]
    value: Option<CurationOverride>,
}

#[derive(Deserialize)]
struct BackgroundTasksQuery {
    status: Option<BackgroundTaskFilter>,
    kind: Option<BackgroundTaskKind>,
    #[serde(default = "default_limit")]
    limit: u32,
    #[serde(default)]
    offset: u64,
}

async fn list_background_tasks(
    State(manager): State<JobManager>,
    ApiQuery(query): ApiQuery<BackgroundTasksQuery>,
) -> Result<Json<BackgroundTaskPage>, ApiError> {
    Ok(Json(
        manager
            .list_background_tasks(query.status, query.kind, query.limit, query.offset)
            .await?,
    ))
}

async fn submit_background_task(
    State(manager): State<JobManager>,
    ApiJson(input): ApiJson<SubmitBackgroundTaskInput>,
) -> Result<(StatusCode, Json<BackgroundTask>), ApiError> {
    Ok((
        StatusCode::ACCEPTED,
        Json(manager.submit_background_task(input).await?),
    ))
}

async fn get_background_task(
    State(manager): State<JobManager>,
    ApiPath(id): ApiPath<i64>,
) -> Result<Json<BackgroundTask>, ApiError> {
    Ok(Json(manager.get_background_task(id).await?))
}

async fn pause_background_task(
    State(manager): State<JobManager>,
    ApiPath(id): ApiPath<i64>,
) -> Result<Json<BackgroundTask>, ApiError> {
    Ok(Json(manager.pause_background_task(id).await?))
}

async fn resume_background_task(
    State(manager): State<JobManager>,
    ApiPath(id): ApiPath<i64>,
) -> Result<Json<BackgroundTask>, ApiError> {
    Ok(Json(manager.resume_background_task(id).await?))
}

async fn cancel_background_task(
    State(manager): State<JobManager>,
    ApiPath(id): ApiPath<i64>,
) -> Result<Json<BackgroundTask>, ApiError> {
    Ok(Json(manager.cancel_background_task(id).await?))
}

async fn curation_stats(
    State(manager): State<JobManager>,
) -> Result<Json<CurationStats>, ApiError> {
    Ok(Json(
        blocking(move || factor_store(&manager).curation_stats()).await?,
    ))
}

async fn run_curation(
    State(manager): State<JobManager>,
    DefaultJson(body): DefaultJson<RunCurationBody>,
) -> Result<(StatusCode, Json<qsuite_jobs::CurationTask>), ApiError> {
    let run = manager
        .trigger_curation(body.mode.unwrap_or(CurationRunMode::Incremental), body.wait)
        .await?;
    let status = if body.wait {
        StatusCode::OK
    } else {
        StatusCode::ACCEPTED
    };
    Ok((status, Json(run)))
}

async fn get_curation_task(
    State(manager): State<JobManager>,
    ApiPath(id): ApiPath<i64>,
) -> Result<Json<qsuite_jobs::CurationTask>, ApiError> {
    Ok(Json(blocking(move || manager.get_curation_task(id)).await?))
}

async fn get_curation_run(
    State(manager): State<JobManager>,
    ApiPath(id): ApiPath<i64>,
) -> Result<Json<CurationRunRecord>, ApiError> {
    Ok(Json(
        blocking(move || factor_store(&manager).get_curation_run(id)).await?,
    ))
}

async fn get_factor_curation(
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
) -> Result<Json<FactorCurationDetail>, ApiError> {
    Ok(Json(
        blocking(move || factor_store(&manager).get_factor_curation_detail(&target)).await?,
    ))
}

async fn set_curation_override(
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
    ApiJson(body): ApiJson<OverrideBody>,
) -> Result<Json<FactorCurationRecord>, ApiError> {
    Ok(Json(
        blocking(move || factor_store(&manager).set_curation_override(&target, body.value)).await?,
    ))
}

#[derive(Deserialize)]
struct WaitQuery {
    #[serde(default)]
    wait: bool,
}

async fn seed_study(
    ApiQuery(query): ApiQuery<WaitQuery>,
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
    DefaultJson(mut options): DefaultJson<StudySeedOptions>,
) -> Result<Json<StudySeedRunRecord>, ApiError> {
    options.compute_threads = None;
    Ok(Json(
        manager
            .start_study_seed(target, options, query.wait)
            .await?,
    ))
}

async fn list_seed_runs(
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
) -> Result<Json<Vec<StudySeedRunRecord>>, ApiError> {
    Ok(Json(manager.list_study_seed_runs(target).await?))
}

async fn get_seed_run(
    State(manager): State<JobManager>,
    ApiPath((target, run_id)): ApiPath<(String, i64)>,
) -> Result<Json<StudySeedRunRecord>, ApiError> {
    Ok(Json(manager.get_study_seed_run(target, run_id).await?))
}

async fn cancel_seed_run(
    State(manager): State<JobManager>,
    ApiPath((target, run_id)): ApiPath<(String, i64)>,
) -> Result<Json<StudySeedRunRecord>, ApiError> {
    Ok(Json(manager.cancel_study_seed_run(target, run_id).await?))
}

async fn retry_seed_run(
    State(manager): State<JobManager>,
    ApiPath((target, run_id)): ApiPath<(String, i64)>,
) -> Result<Json<StudySeedRunRecord>, ApiError> {
    Ok(Json(manager.retry_study_seed_run(target, run_id).await?))
}

#[derive(Deserialize)]
struct CombineRunsQuery {
    status: Option<CombineRunListFilter>,
    limit: Option<usize>,
}

async fn list_combine_runs(
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
    ApiQuery(query): ApiQuery<CombineRunsQuery>,
) -> Result<Json<Vec<StudyCombineRunRecord>>, ApiError> {
    Ok(Json(
        manager
            .list_study_combine_runs(target, query.status, page_limit(query.limit)?)
            .await?,
    ))
}

async fn start_combine_run(
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
    ApiQuery(query): ApiQuery<WaitQuery>,
    ApiJson(input): ApiJson<CreateStudyCombineRunInput>,
) -> Result<(StatusCode, Json<StudyCombineRunRecord>), ApiError> {
    let run = manager
        .start_study_combine(target, input, query.wait)
        .await?;
    Ok((
        if query.wait {
            StatusCode::OK
        } else {
            StatusCode::CREATED
        },
        Json(run),
    ))
}

async fn get_combine_run(
    State(manager): State<JobManager>,
    ApiPath((target, run_id)): ApiPath<(String, i64)>,
) -> Result<Json<StudyCombineRunDetail>, ApiError> {
    Ok(Json(manager.get_study_combine_run(target, run_id).await?))
}

async fn cancel_combine_run(
    State(manager): State<JobManager>,
    ApiPath((target, run_id)): ApiPath<(String, i64)>,
) -> Result<Json<StudyCombineRunRecord>, ApiError> {
    Ok(Json(
        manager.cancel_study_combine_run(target, run_id).await?,
    ))
}

#[derive(Deserialize)]
struct BenchmarkQuery {
    segment_seq: Option<i32>,
}

async fn single_factor_benchmark(
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
    ApiQuery(query): ApiQuery<BenchmarkQuery>,
) -> Result<Json<Option<SingleFactorBenchmark>>, ApiError> {
    let benchmark = blocking(move || {
        let store = factor_store(&manager);
        let study = store.resolve_study(Some(&target))?;
        store.study_single_factor_benchmark(study.id, query.segment_seq)
    })
    .await?;
    Ok(Json(benchmark))
}

async fn get_factor(
    ApiQuery(params): ApiQuery<FactorScopeParams>,
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
) -> Result<Json<FactorFullDetail>, ApiError> {
    Ok(Json(
        blocking(move || {
            factor_store(&manager).get_factor_full_detail_in_study(params.study_id, &target)
        })
        .await?,
    ))
}

#[derive(Deserialize)]
struct UpdateFactorBody {
    study_id: Option<i64>,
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
    ApiQuery(params): ApiQuery<FactorScopeParams>,
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
    ApiJson(body): ApiJson<UpdateFactorBody>,
) -> Result<Json<FactorFullDetail>, ApiError> {
    Ok(Json(
        blocking(move || {
            let store = factor_store(&manager);
            let input = UpdateFactorInput {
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
            };
            if let Some(id) = params.study_id.or(body.study_id) {
                let updated = store.update_factor_in_study(id, input)?;
                store.get_factor_full_detail_in_study(Some(id), &updated.id.to_string())
            } else {
                let updated = store.update_factor(input)?;
                store.get_factor_full_detail(&updated.id.to_string())
            }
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
    study_id: Option<i64>,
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
    let timestamps = manager.store().maintenance_timestamps()?;

    Ok(json!({
        "config_path": layout.config_path.as_ref().map(|path| path.to_string_lossy()),
        "config_source": layout.config_source,
        "home_dir": layout.home_dir.to_string_lossy(),
        "home_source": layout.home_source,
        "market_dir": layout.market_dir.to_string_lossy(),
        "market_source": layout.market_source,
        "market_read_only": layout.market_read_only,
        "db_path": db_path.to_string_lossy(),
        "blobs_dir": layout.blobs_dir().to_string_lossy(),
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

async fn list_workers(
    State(manager): State<JobManager>,
    Query(q): Query<BTreeMap<String, String>>,
) -> Json<Value> {
    let mut workers = manager.cluster_status().workers;
    workers.sort_unstable_by_key(|w| {
        (
            w.hello.kind == qsuite_worker_proto::WorkerKind::Local,
            w.worker_id,
        )
    });
    let nodes: Vec<_> = workers.into_iter().map(WorkerView::from).collect();
    if q.get("summary").is_some_and(|s| s == "true") {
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
        return Json(json!({
            "node_count": nodes.len(),
            "nodes": nodes,
            "connected_threads": connected_threads,
            "effective_threads": effective_threads,
            "available_threads": demand.available_threads,
            "utilization": control::ratio(busy as f64, connected_threads),
            "remaining_core_secs": remaining,
            "eta_secs": eta_secs,
        }));
    }
    Json(json!(nodes))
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
            let jobs = if query.study_id.is_some() {
                manager.list_jobs_in_study(
                    query.study_id,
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
    Ok((StatusCode::CREATED, Json(job)))
}

async fn get_job(
    State(manager): State<JobManager>,
    ApiPath(id): ApiPath<i64>,
) -> Result<impl IntoResponse, ApiError> {
    #[derive(serde::Serialize)]
    struct Detail {
        #[serde(flatten)]
        job: JobResponse,
        config_toml: Option<String>,
    }
    Ok(Json(
        blocking(move || -> qsuite_jobs::Result<_> {
            let job = manager.store().get_job(id)?;
            let config_toml = manager.public_mining_config(&job);
            Ok(Detail {
                job: JobResponse::new(&manager, job),
                config_toml,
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
) -> Result<Json<Value>, ApiError> {
    Ok(Json(
        blocking(move || {
            let task = manager.reconcile_mining_llm_request(
                id,
                body.expected_state_version,
                body.action,
            )?;
            manager.task_view(task.task_id)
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
        blocking(move || MiningSettings::new(manager.get_mining_defaults()?)).await?,
    ))
}

async fn update_mining_defaults(
    State(manager): State<JobManager>,
    ApiJson(body): ApiJson<MiningDefaults>,
) -> Result<Json<MiningSettings>, ApiError> {
    Ok(Json(
        blocking(move || MiningSettings::new(manager.update_mining_defaults(body)?)).await?,
    ))
}

async fn autoscaler(State(manager): State<JobManager>) -> Json<AutoscalerSnapshot> {
    Json(manager.autoscaler_snapshot().await)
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

async fn get_site_settings(State(manager): State<JobManager>) -> Json<SiteSettings> {
    Json(manager.site_settings())
}

async fn update_site_settings(
    State(manager): State<JobManager>,
    ApiJson(body): ApiJson<UpdateSiteSettingsInput>,
) -> Result<Response, ApiError> {
    let writer = manager.clone();
    let result = blocking(move || writer.update_site_settings(body)).await;
    control_response(result, || json!(manager.site_settings()))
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
        Json(blocking(move || manager.create_provider(&input)).await?),
    ))
}

async fn update_provider(
    State(manager): State<JobManager>,
    ApiPath(id): ApiPath<String>,
    ApiJson(input): ApiJson<LlmProviderInput>,
) -> Result<impl IntoResponse, ApiError> {
    Ok(Json(
        blocking(move || manager.update_provider(&id, &input)).await?,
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
async fn list_factor_sets(
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
) -> Result<Json<Vec<StudyFactorSetRecord>>, ApiError> {
    let result = blocking(move || {
        let store = factor_store(&manager);
        store.list_study_factor_sets(store.resolve_study(Some(&target))?.id)
    })
    .await?;
    Ok(Json(result))
}
struct CancelOnDrop {
    flag: std::sync::Arc<std::sync::atomic::AtomicBool>,
    armed: bool,
}
impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if self.armed {
            self.flag.store(true, std::sync::atomic::Ordering::Release);
        }
    }
}

async fn preview_factor_set(
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
    ApiJson(input): ApiJson<FactorSetFilterSpec>,
) -> Result<Json<FactorSetPreview>, ApiError> {
    let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut guard = CancelOnDrop {
        flag: stop.clone(),
        armed: true,
    };
    let result = blocking(move || {
        let store = factor_store(&manager);
        store.preview_study_factor_set_cancellable(Some(&target), &input, Some(&stop))
    })
    .await;
    guard.armed = false;
    Ok(Json(result?))
}
async fn create_factor_set(
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
    ApiJson(input): ApiJson<CreateStudyFactorSetInput>,
) -> Result<(StatusCode, Json<StudyFactorSetDetail>), ApiError> {
    let result = manager.create_study_factor_set(target, input).await?;
    let status = if result.set.status == FactorSetStatus::Ready {
        StatusCode::CREATED
    } else {
        StatusCode::ACCEPTED
    };
    Ok((status, Json(result)))
}
async fn cancel_factor_set(
    State(manager): State<JobManager>,
    ApiPath((target, id)): ApiPath<(String, i64)>,
) -> Result<Json<StudyFactorSetDetail>, ApiError> {
    Ok(Json(manager.cancel_study_factor_set(target, id).await?))
}
async fn retry_factor_set(
    State(manager): State<JobManager>,
    ApiPath((target, id)): ApiPath<(String, i64)>,
) -> Result<Json<StudyFactorSetDetail>, ApiError> {
    Ok(Json(manager.retry_study_factor_set(target, id).await?))
}
async fn accept_study_factor_set(
    State(manager): State<JobManager>,
    ApiPath((target, id)): ApiPath<(String, i64)>,
) -> Result<Json<serde_json::Value>, ApiError> {
    let count =
        blocking(move || factor_store(&manager).accept_study_factor_set(Some(&target), id)).await?;
    Ok(Json(serde_json::json!({"accepted_count":count})))
}
async fn get_factor_set(
    State(manager): State<JobManager>,
    ApiPath((target, id)): ApiPath<(String, i64)>,
) -> Result<Json<StudyFactorSetDetail>, ApiError> {
    let result = blocking(move || {
        let store = factor_store(&manager);
        store.get_study_factor_set(Some(&target), id)
    })
    .await?;
    Ok(Json(result))
}
async fn update_factor_set(
    State(manager): State<JobManager>,
    ApiPath((target, id)): ApiPath<(String, i64)>,
    ApiJson(input): ApiJson<UpdateStudyFactorSetInput>,
) -> Result<Json<StudyFactorSetDetail>, ApiError> {
    let result = blocking(move || {
        let store = factor_store(&manager);
        store.update_study_factor_set(Some(&target), id, &input)
    })
    .await?;
    Ok(Json(result))
}
async fn delete_factor_set(
    State(manager): State<JobManager>,
    ApiPath((target, id)): ApiPath<(String, i64)>,
) -> Result<Json<Value>, ApiError> {
    let result = manager.delete_study_factor_set(target, id).await?;
    Ok(Json(json!({"id":id,"deleted":result})))
}
