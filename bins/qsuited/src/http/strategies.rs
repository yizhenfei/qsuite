use super::{
    ApiError, ApiJson, ApiPath, ApiQuery, AuthPrincipal, DefaultJson, Extension, JobManager,
    JobsError, Json, Router, State, StatusCode, Value, blocking, get, json, page_limit, post,
    sanitize_string,
};
use qsuite_backtest_store::{
    BacktestStore, BacktestStoreError, CreateStrategyInput, ListStrategiesQuery,
    StrategyBuildRecord, StrategyDetail, StrategyFactorSlot, StrategyFilterStatus, StrategyPage,
    StrategyParamSpec, StrategyRecord, UpdateStrategyInput,
};
use qsuite_strategy_compiler::{StrategyTemplate, builtin_strategy_templates};
use serde::Deserialize;

fn sanitize_strategy_record(principal: &AuthPrincipal, s: &mut StrategyRecord) {
    sanitize_string(principal, &mut s.last_compile_output);
    if !principal.task_actor().is_admin() {
        for d in &mut s.last_diagnostics {
            sanitize_string(principal, &mut d.message);
            sanitize_string(principal, &mut d.rendered);
        }
    }
}

fn sanitize_strategy_detail(principal: &AuthPrincipal, detail: &mut StrategyDetail) {
    sanitize_strategy_record(principal, &mut detail.strategy);
}

pub(super) fn routes() -> Router<JobManager> {
    Router::new()
        .route("/strategy-templates", get(templates))
        .route("/strategies", get(list).post(create))
        .route(
            "/strategies/{target}",
            get(detail).put(update).delete(delete),
        )
        .route("/strategies/{target}/compile", post(compile))
        .route("/strategies/{target}/builds/{build_id}", get(build))
}

async fn templates() -> Json<Vec<StrategyTemplate>> {
    Json(builtin_strategy_templates())
}

async fn with_store<T: Send + 'static>(
    manager: JobManager,
    work: impl FnOnce(BacktestStore) -> Result<T, BacktestStoreError> + Send + 'static,
) -> Result<Json<T>, ApiError> {
    blocking(move || {
        work(manager.backtest_store())
            .map(Json)
            .map_err(JobsError::from)
    })
    .await
}

#[derive(Deserialize)]
struct ListParams {
    market: Option<String>,
    status: Option<StrategyFilterStatus>,
    q: Option<String>,
    limit: Option<usize>,
    offset: Option<usize>,
}

async fn list(
    State(manager): State<JobManager>,
    ApiQuery(params): ApiQuery<ListParams>,
) -> Result<Json<StrategyPage>, ApiError> {
    let query = ListStrategiesQuery {
        market: params.market.filter(|s| !s.trim().is_empty()),
        status: params.status,
        query: params.q,
        limit: page_limit(params.limit)?,
        offset: params.offset.unwrap_or_default(),
    };
    with_store(manager, move |store| store.list_strategies(&query)).await
}

#[derive(Deserialize)]
struct CreateBody {
    market: Option<String>,
    name: String,
    description: Option<String>,
    template_key: Option<String>,
    source_code: Option<String>,
    factor_slots: Option<Vec<StrategyFactorSlot>>,
    param_specs: Option<Vec<StrategyParamSpec>>,
}

async fn create(
    State(manager): State<JobManager>,
    ApiJson(mut body): ApiJson<CreateBody>,
) -> Result<(StatusCode, Json<StrategyDetail>), ApiError> {
    if body.source_code.is_none()
        && let Some(key) = body.template_key
    {
        let template = builtin_strategy_templates()
            .into_iter()
            .find(|t| t.key == key)
            .ok_or_else(|| JobsError::Invalid(format!("unknown strategy template {key:?}")))?;
        body.market.get_or_insert_with(|| template.market.into());
        body.source_code = Some(template.source_code.into());
        body.factor_slots.get_or_insert(template.factor_slots);
        body.param_specs.get_or_insert(template.param_specs);
    }
    let input = CreateStrategyInput {
        market: body.market.unwrap_or_else(|| "cn_a".into()),
        name: body.name,
        description: body.description.unwrap_or_default(),
        source_code: body.source_code.unwrap_or_default(),
        factor_slots: body.factor_slots.unwrap_or_default(),
        param_specs: body.param_specs.unwrap_or_default(),
    };
    let strategy = with_store(manager, move |store| store.create_strategy(&input)).await?;
    Ok((StatusCode::CREATED, strategy))
}

async fn detail(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(target): ApiPath<String>,
) -> Result<Json<StrategyDetail>, ApiError> {
    let mut detail = with_store(manager, move |store| store.get_strategy_detail(&target)).await?;
    sanitize_strategy_detail(&principal, &mut detail);
    Ok(detail)
}

async fn update(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(target): ApiPath<String>,
    ApiJson(input): ApiJson<UpdateStrategyInput>,
) -> Result<Json<StrategyDetail>, ApiError> {
    let mut detail =
        with_store(manager, move |store| store.update_strategy(&target, &input)).await?;
    sanitize_strategy_detail(&principal, &mut detail);
    Ok(detail)
}

async fn delete(
    State(manager): State<JobManager>,
    ApiPath(target): ApiPath<String>,
) -> Result<Json<Value>, ApiError> {
    with_store(manager, move |store| {
        store.delete_strategy(&target)?;
        Ok(json!({"deleted": true}))
    })
    .await
}

async fn compile(
    State(manager): State<JobManager>,
    Extension(principal): Extension<AuthPrincipal>,
    ApiPath(target): ApiPath<String>,
    DefaultJson(input): DefaultJson<UpdateStrategyInput>,
) -> Result<Json<StrategyDetail>, ApiError> {
    let update = (input != UpdateStrategyInput::default()).then_some(input);
    let mut detail = manager.compile_strategy(target, update).await?;
    sanitize_strategy_detail(&principal, &mut detail);
    Ok(Json(detail))
}

async fn build(
    State(manager): State<JobManager>,
    ApiPath((target, id)): ApiPath<(String, i64)>,
) -> Result<Json<StrategyBuildRecord>, ApiError> {
    with_store(manager, move |store| store.get_strategy_build(&target, id)).await
}
