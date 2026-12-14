use super::{ApiError, blocking};
use axum::{Json, extract::State};
use qsuite_core::{
    SecurityType,
    index_registry::{IndexConstituentSource, broad_index_spec},
};
use qsuite_jobs::JobManager;
use qsuite_store::{DataStore, StoreError};
use serde::Serialize;
use std::collections::BTreeMap;

#[derive(Serialize)]
pub(super) struct Universe {
    id: String,
    name: String,
    coverage_start: Option<String>,
    monthly_approximation: bool,
}

const BUILTINS: [(&str, &str); 2] = [("all-stock", "全市场 A 股"), ("all-etf", "场内 ETF")];

fn load(manager: &JobManager) -> Result<Vec<Universe>, ApiError> {
    let store = DataStore::new(manager.layout().market_dir());
    let mut options = BUILTINS
        .into_iter()
        .map(|(id, name)| Universe {
            id: id.into(),
            name: name.into(),
            coverage_start: None,
            monthly_approximation: false,
        })
        .collect::<Vec<_>>();
    let error = |e| ApiError::internal(e, "failed to read mining universes");
    let tables = match store.read_manifest() {
        Ok(manifest) => manifest.tables,
        Err(StoreError::ManifestNotFound(_)) => return Ok(options),
        Err(e) => return Err(error(e)),
    };
    if tables.security_info.is_none()
        || tables.index_daily_bar.is_none()
        || tables.index_constituent.is_none()
    {
        return Ok(options);
    }
    let starts: BTreeMap<_, _> = store
        .read_index_info()
        .map_err(error)?
        .into_iter()
        .filter_map(|row| Some((row.index_id, row.universe_start()?)))
        .collect();
    for security in store.read_security_info().map_err(error)? {
        let id = security.security_id;
        if security.security_type == SecurityType::Index
            && let Some(start) = starts.get(&id)
        {
            options.push(Universe {
                id: id.to_string(),
                name: security.display_name,
                coverage_start: Some(start.to_string()),
                monthly_approximation: broad_index_spec(id).is_some_and(|spec| {
                    spec.constituent_source == IndexConstituentSource::MonthlyWeight
                }),
            });
        }
    }
    Ok(options)
}

#[derive(Serialize)]
pub(super) struct Benchmark {
    id: String,
    name: String,
    daily_start: String,
    daily_end: String,
}

fn load_benchmarks(manager: &JobManager) -> Result<Vec<Benchmark>, ApiError> {
    let store = DataStore::new(manager.layout().market_dir());
    let error = |e| ApiError::internal(e, "failed to read mining benchmarks");
    let tables = match store.read_manifest() {
        Ok(manifest) => manifest.tables,
        Err(StoreError::ManifestNotFound(_)) => return Ok(Vec::new()),
        Err(e) => return Err(error(e)),
    };
    if tables.security_info.is_none() || tables.index_daily_bar.is_none() {
        return Ok(Vec::new());
    }
    let ranges: BTreeMap<_, _> = store
        .read_index_info()
        .map_err(error)?
        .into_iter()
        .filter_map(|row| Some((row.index_id, (row.daily_start?, row.daily_end?))))
        .collect();
    let mut options = Vec::new();
    for security in store.read_security_info().map_err(error)? {
        let id = security.security_id;
        if security.security_type == SecurityType::Index
            && let Some((start, end)) = ranges.get(&id)
        {
            options.push(Benchmark {
                id: id.to_string(),
                name: security.display_name,
                daily_start: start.to_string(),
                daily_end: end.to_string(),
            });
        }
    }
    Ok(options)
}

pub(super) async fn list(
    State(manager): State<JobManager>,
) -> Result<Json<Vec<Universe>>, ApiError> {
    blocking(move || load(&manager).map(Json)).await
}

pub(super) async fn benchmarks(
    State(manager): State<JobManager>,
) -> Result<Json<Vec<Benchmark>>, ApiError> {
    blocking(move || load_benchmarks(&manager).map(Json)).await
}
