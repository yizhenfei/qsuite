mod auth_routes;
mod backtests;
mod combine;
mod control;
mod curation;
mod data;
mod factors;
mod gru;
mod llm_proposals;
mod mining;
mod mining_arenas;
mod releases;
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
use qsuite_factor_service::{
    CreateStudyCombineRunInput, CreateStudyFactorSetInput, CreateStudyInput, CurationOverride,
    CurationRunMode, CurationRunRecord, CurationStats, FactorCurationDetail, FactorCurationRecord,
    FactorFullDetail, FactorKind, FactorPage, FactorService, FactorServiceError,
    FactorSetFilterSpec, FactorSetPreview, FactorSetSliceDetail, FactorSetStatus, FactorSortField,
    FactorSortOrder, FactorSource, FactorStatus, ListFactorsQuery, ListStudiesQuery,
    SingleFactorBenchmark, StudyCombineRunDetail, StudyCombineRunRecord, StudyDetail,
    StudyFactorSetDetail, StudyFactorSetPage, StudyFactorSetRecord, StudyPage, StudyPhaseBinding,
    StudyRecord, StudySeedOptions, StudySeedRunRecord, StudySegmentInput, StudySignalRole,
    StudySortField, StudyStatus, StudyTemplateRecord, UpdateFactorInput, UpdateStudyFactorSetInput,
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
        .merge(data::routes())
        .merge(mining::routes())
        .merge(mining_arenas::routes())
        .merge(llm_proposals::routes())
        .merge(releases::routes())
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
                    Method::POST | Method::PUT | Method::PATCH | Method::DELETE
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

struct ApiError {
    status: StatusCode,
    code: &'static str,
    message: String,
    field: Option<String>,
    suggestion: Option<String>,
}

impl ApiError {
    fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            code,
            message: message.into(),
            field: None,
            suggestion: None,
        }
    }

    fn internal(error: impl std::fmt::Display, context: &str) -> Self {
        tracing::error!(%error, "{context}");
        Self::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal_error",
            "internal service error",
        )
    }
}

#[expect(
    non_snake_case,
    reason = "preserve ApiError(...) constructor call sites"
)]
fn ApiError(status: StatusCode, code: &'static str, message: String) -> ApiError {
    ApiError::new(status, code, message)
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
            | JobsError::Cne5Pending(_)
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
        ApiError {
            status,
            code,
            message: qsuite_jobs::sanitize_public_text(&error.to_string()),
            field: None,
            suggestion: None,
        }
    }
}

impl From<FactorServiceError> for ApiError {
    fn from(error: FactorServiceError) -> Self {
        let (status, code) = match &error {
            FactorServiceError::NotFound(_) | FactorServiceError::StudyNotFound(_) => {
                (StatusCode::NOT_FOUND, "not_found")
            }
            FactorServiceError::InvalidInput(_)
            | FactorServiceError::InvalidStatusTransition(_)
            | FactorServiceError::Factor(_) => (StatusCode::BAD_REQUEST, "invalid_request"),
            FactorServiceError::Interrupted(_)
            | FactorServiceError::Cne5Pending(_)
            | FactorServiceError::Conflict(_)
            | FactorServiceError::StudyBoundaryViolation(_)
            | FactorServiceError::DuplicateName { .. }
            | FactorServiceError::DuplicateExprHash { .. }
            | FactorServiceError::DuplicateFactor { .. } => (StatusCode::CONFLICT, "conflict"),
            _ => return Self::internal(error, "factor store request failed"),
        };
        ApiError {
            status,
            code,
            message: qsuite_jobs::sanitize_public_text(&error.to_string()),
            field: None,
            suggestion: None,
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let mut err = json!({"code": self.code, "message": self.message});
        if let Some(field) = self.field {
            err["field"] = json!(field);
        }
        if let Some(suggestion) = self.suggestion {
            err["suggestion"] = json!(suggestion);
        }
        (self.status, Json(json!({"error": err}))).into_response()
    }
}

fn lineage_visibility(principal: &AuthPrincipal) -> qsuite_factor_service::LineageVisibility {
    match principal.task_actor() {
        qsuite_jobs::TaskActor::Research { principal_id } => {
            qsuite_factor_service::LineageVisibility::Research { principal_id }
        }
        qsuite_jobs::TaskActor::Admin | qsuite_jobs::TaskActor::ReadOnly => {
            qsuite_factor_service::LineageVisibility::All
        }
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

fn damerau_levenshtein(a: &str, b: &str) -> usize {
    let a: Vec<char> = a.chars().collect();
    let b: Vec<char> = b.chars().collect();
    let (m, n) = (a.len(), b.len());
    if m == 0 {
        return n;
    }
    if n == 0 {
        return m;
    }
    let mut dp = vec![vec![0usize; n + 1]; m + 1];
    for (i, row) in dp.iter_mut().enumerate() {
        row[0] = i;
    }
    for (j, cell) in dp[0].iter_mut().enumerate() {
        *cell = j;
    }
    for i in 1..=m {
        for j in 1..=n {
            let cost = usize::from(a[i - 1] != b[j - 1]);
            let mut val = (dp[i - 1][j] + 1)
                .min(dp[i][j - 1] + 1)
                .min(dp[i - 1][j - 1] + cost);
            if i > 1 && j > 1 && a[i - 1] == b[j - 2] && a[i - 2] == b[j - 1] {
                val = val.min(dp[i - 2][j - 2] + 1);
            }
            dp[i][j] = val;
        }
    }
    dp[m][n]
}

fn suggest_field(bad: &str, candidates: &[&str]) -> Option<String> {
    let max_dist = 2.max(bad.len() / 3);
    candidates
        .iter()
        .copied()
        .map(|cand| (damerau_levenshtein(bad, cand), cand))
        .filter(|(dist, _)| *dist > 0 && *dist <= max_dist)
        .min_by_key(|(dist, cand)| (*dist, cand.len()))
        .map(|(_, cand)| cand.to_owned())
}

fn parse_unknown_field_error(raw: &str) -> Option<(String, Vec<&str>)> {
    let rest = raw.strip_prefix("unknown field `")?;
    let (bad, tail) = rest.split_once('`')?;
    let mut candidates = Vec::new();
    let expected = tail
        .strip_prefix(", expected one of ")
        .or_else(|| tail.strip_prefix(", expected "));
    if let Some(list) = expected {
        let mut cursor = list;
        while let Some((_, after_open)) = cursor.split_once('`') {
            let Some((cand, after_close)) = after_open.split_once('`') else {
                break;
            };
            candidates.push(cand);
            cursor = after_close;
        }
    }
    Some((bad.to_owned(), candidates))
}

fn clean_serde_reason(raw: &str) -> String {
    match raw.rsplit_once(" at line ") {
        Some((prefix, _)) => prefix.trim().to_owned(),
        None => raw.trim().to_owned(),
    }
}

fn decode_api_json_error(err: serde_path_to_error::Error<serde_json::Error>) -> ApiError {
    let path_str = err.path().to_string();
    let inner = err.into_inner();
    if inner.is_syntax() || inner.is_eof() {
        return ApiError::new(
            StatusCode::BAD_REQUEST,
            "invalid_json",
            format!("invalid JSON syntax: {inner}"),
        );
    }
    let clean = clean_serde_reason(&inner.to_string());
    if let Some((bad, candidates)) = parse_unknown_field_error(&clean) {
        let field = if path_str.is_empty() || path_str == "." {
            bad.clone()
        } else if path_str == bad || path_str.ends_with(&format!(".{bad}")) {
            path_str
        } else {
            format!("{path_str}.{bad}")
        };
        let suggestion = suggest_field(&bad, &candidates);
        let message = if let Some(ref s) = suggestion {
            format!("invalid field \"{field}\": unknown field (did you mean \"{s}\"?)")
        } else {
            format!("invalid field \"{field}\": unknown field")
        };
        return ApiError {
            status: StatusCode::UNPROCESSABLE_ENTITY,
            code: "invalid_json",
            message,
            field: Some(field),
            suggestion,
        };
    }
    if let Some(missing) = clean
        .strip_prefix("missing field `")
        .and_then(|r| r.split_once('`').map(|(f, _)| f.to_owned()))
    {
        let field = if path_str.is_empty() || path_str == "." {
            missing
        } else {
            format!("{path_str}.{missing}")
        };
        return ApiError {
            status: StatusCode::UNPROCESSABLE_ENTITY,
            code: "invalid_json",
            message: format!("missing required field \"{field}\""),
            field: Some(field),
            suggestion: None,
        };
    }
    if !path_str.is_empty() && path_str != "." {
        return ApiError {
            status: StatusCode::UNPROCESSABLE_ENTITY,
            code: "invalid_json",
            message: format!("invalid field \"{path_str}\": {clean}"),
            field: Some(path_str),
            suggestion: None,
        };
    }
    ApiError::new(StatusCode::UNPROCESSABLE_ENTITY, "invalid_json", clean)
}

impl<S: Send + Sync, T: DeserializeOwned> FromRequest<S> for ApiJson<T> {
    type Rejection = ApiError;
    async fn from_request(request: Request, state: &S) -> Result<Self, ApiError> {
        let bytes = axum::body::Bytes::from_request(request, state)
            .await
            .map_err(|error| ApiError::new(error.status(), "invalid_json", error.body_text()))?;
        let mut de = serde_json::Deserializer::from_slice(&bytes);
        serde_path_to_error::deserialize::<_, T>(&mut de)
            .map(Self)
            .map_err(decode_api_json_error)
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

fn factor_service(manager: &JobManager) -> FactorService {
    manager.factor_service()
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
        Err(ApiError {
            status: StatusCode::CONFLICT,
            code,
            message,
            ..
        }) => Ok((
            StatusCode::CONFLICT,
            Json(json!({"error":{"code":code,"message":message},"current":latest()})),
        )
            .into_response()),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod cli_contract_tests {
    use super::*;
    use axum::{body::Body, http::Request};
    use qsuite_factor_service::CreateStudyCombineRunInput;

    #[tokio::test]
    async fn api_json_supports_partial_deep_merge_and_exact_422_suggestion() {
        let app = Router::new().route(
            "/combine",
            post(
                |ApiJson(input): ApiJson<CreateStudyCombineRunInput>| async move {
                    Json(serde_json::to_value(input).unwrap())
                },
            ),
        );

        // Partial deep-merge inherits defaults cleanly.
        let req = Request::builder()
            .method("POST")
            .uri("/combine")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{"factor_set_id":5,"combine_config":{"window_mode":"expanding","lgbm":{"max_depth":3,"lambda_l2":100}}}"#,
            ))
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["combine_config"]["window_mode"], "expanding");
        assert_eq!(body["combine_config"]["lgbm"]["max_depth"], 3);
        assert_eq!(body["combine_config"]["lgbm"]["lambda_l2"], 100.0);
        assert!(body["combine_config"]["lgbm"]["num_threads"].is_number());

        // Typo produces 422 with exact path and Damerau-Levenshtein suggestion.
        let req_bad = Request::builder()
            .method("POST")
            .uri("/combine")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{"factor_set_id":5,"combine_config":{"lgbm":{"max_depht":3}}}"#,
            ))
            .unwrap();
        let resp_bad = app.clone().oneshot(req_bad).await.unwrap();
        assert_eq!(resp_bad.status(), StatusCode::UNPROCESSABLE_ENTITY);
        let bytes = axum::body::to_bytes(resp_bad.into_body(), usize::MAX)
            .await
            .unwrap();
        let err: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(err["error"]["field"], "combine_config.lgbm.max_depht");
        assert_eq!(err["error"]["suggestion"], "max_depth");
        assert!(
            err["error"]["message"]
                .as_str()
                .unwrap()
                .contains("did you mean \"max_depth\"?"),
            "{err}"
        );

        // Malformed JSON syntax returns 400.
        let req_syntax = Request::builder()
            .method("POST")
            .uri("/combine")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from("{broken"))
            .unwrap();
        let resp_syntax = app.clone().oneshot(req_syntax).await.unwrap();
        assert_eq!(resp_syntax.status(), StatusCode::BAD_REQUEST);

        // Missing required field and type mismatch return 422 with field path.
        let req_type = Request::builder()
            .method("POST")
            .uri("/combine")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                r#"{"factor_set_id":"oops","combine_config":{}}"#,
            ))
            .unwrap();
        let resp_type = app.clone().oneshot(req_type).await.unwrap();
        assert_eq!(resp_type.status(), StatusCode::UNPROCESSABLE_ENTITY);
        let bytes = axum::body::to_bytes(resp_type.into_body(), usize::MAX)
            .await
            .unwrap();
        let err_type: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(err_type["error"]["field"], "factor_set_id");

        let app_req = Router::new().route(
            "/req",
            post(
                |ApiJson(input): ApiJson<CreateStudyFactorSetInput>| async move {
                    Json(serde_json::to_value(input).unwrap())
                },
            ),
        );
        let req_missing = Request::builder()
            .method("POST")
            .uri("/req")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from("{}"))
            .unwrap();
        let resp_missing = app_req.oneshot(req_missing).await.unwrap();
        assert_eq!(resp_missing.status(), StatusCode::UNPROCESSABLE_ENTITY);
        let bytes = axum::body::to_bytes(resp_missing.into_body(), usize::MAX)
            .await
            .unwrap();
        let err_missing: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(err_missing["error"]["field"], "name");

        assert_eq!(damerau_levenshtein("", "abc"), 3);
        assert_eq!(damerau_levenshtein("abc", ""), 3);
        assert_eq!(damerau_levenshtein("max_depht", "max_depth"), 1);
    }
}
