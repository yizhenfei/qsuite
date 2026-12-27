use super::*;

pub(super) fn routes() -> Router<JobManager> {
    Router::new()
        .route("/status", get(status))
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
            put(update_provider).delete(delete_provider),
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
}

fn default_events_limit() -> u32 {
    100
}

#[derive(Deserialize)]
struct EventsQuery {
    status: Option<String>,
    #[serde(default = "default_events_limit")]
    limit: u32,
    #[serde(default)]
    offset: u64,
}

async fn status(State(manager): State<JobManager>) -> Result<impl IntoResponse, ApiError> {
    #[derive(Serialize)]
    struct StatusResponse {
        #[serde(flatten)]
        service: ServiceStatus,
        build_id: &'static str,
        protocol_version: u32,
        storage: Value,
    }
    Ok(Json(
        blocking(move || -> qsuite_jobs::Result<_> {
            Ok(StatusResponse {
                service: manager.status()?,
                build_id: qsuite_worker_proto::QSUITE_BUILD_ID,
                protocol_version: qsuite_worker_proto::PROTOCOL_VERSION,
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
