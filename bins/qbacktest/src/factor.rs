use std::{
    collections::{BTreeMap, BTreeSet},
    fmt, fs,
    path::Path,
};

use qsuite_backtest::BacktestConfig;
use qsuite_combine::{
    FoldModelSnapshot, StoredModelArtifact, compute_factor_signals, predict_combo_signals,
};
use qsuite_core::{SecurityId, TradeDate};
use qsuite_eval::UniverseSpec;
use qsuite_factor::FactorSpec;
use qsuite_factor_store::{FactorDetail, FactorKind, FactorStore, TargetRef};
use qsuite_storage::{StorageLayout, sqlite::SqliteConfig};
use qsuite_store::DataStore;
use qsuite_strategy_sdk::{FactorView, Symbol};
use sha2::{Digest, Sha256};

type DailyFactors = BTreeMap<TradeDate, Vec<FactorView>>;

#[derive(Debug)]
pub enum FactorError {
    InvalidTarget(String),
    Load(String),
}

impl fmt::Display for FactorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidTarget(message) | Self::Load(message) => f.write_str(message),
        }
    }
}

impl std::error::Error for FactorError {}

pub fn resolve_factors(
    targets: &[String],
    layout: &StorageLayout,
    sqlite: &SqliteConfig,
    market: &DataStore,
    config: &BacktestConfig,
    library_path: Option<&Path>,
) -> Result<BTreeMap<String, DailyFactors>, FactorError> {
    resolve_in_study(None, targets, layout, sqlite, market, config, library_path)
}
pub(super) fn resolve_in_study(
    study_id: Option<i64>,
    targets: &[String],
    layout: &StorageLayout,
    sqlite: &SqliteConfig,
    market: &DataStore,
    config: &BacktestConfig,
    library_path: Option<&Path>,
) -> Result<BTreeMap<String, DailyFactors>, FactorError> {
    let mut seen = BTreeSet::new();
    for target in targets {
        let reference = TargetRef::parse(target).map_err(|error| {
            FactorError::InvalidTarget(format!("invalid --factor {target:?}: {error}"))
        })?;
        let key = match reference {
            TargetRef::Id(id) => id.to_string(),
            TargetRef::Name(name) => name,
        };
        if !seen.insert(key) {
            return Err(FactorError::InvalidTarget(format!(
                "duplicate --factor target {target:?}"
            )));
        }
    }

    let store = FactorStore::with_config(layout.db_path(), sqlite);
    let models_dir = layout.models_artifacts_dir();
    let mut engine = qsuite_data_engine::DataEngine::new(market.clone());
    let mut factors = BTreeMap::new();
    for target in targets {
        let load_error =
            |error: &dyn fmt::Display| FactorError::Load(format!("--factor {target}: {error}"));
        let detail = store
            .get_factor_detail_in_study(study_id, target)
            .map_err(|error| load_error(&error))?;
        let daily = resolve_source(&detail, &models_dir, &mut engine, config, library_path)
            .map_err(|error| load_error(error.as_ref()))?;
        if let Some(name) = detail.factor.name
            && name != *target
        {
            factors.entry(name).or_insert_with(|| daily.clone());
        }
        factors.insert(target.clone(), daily);
    }
    Ok(factors)
}

fn resolve_source(
    detail: &FactorDetail,
    models_dir: &Path,
    market: &mut qsuite_data_engine::DataEngine,
    config: &BacktestConfig,
    library_path: Option<&Path>,
) -> Result<DailyFactors, Box<dyn std::error::Error>> {
    let start = config.start_date;
    let end = config.end_date;
    let rows = match detail.factor.kind {
        FactorKind::Lgbm => {
            let spec = detail
                .lgbm_spec
                .as_ref()
                .ok_or("missing LightGBM specification")?;
            let models = spec
                .model_artifacts
                .iter()
                .map(|artifact| load_model(models_dir, artifact))
                .collect::<Result<Vec<_>, _>>()?;
            let specs = spec
                .input_factors
                .iter()
                .map(|spec| FactorSpec::parse_toml(&spec.expr_toml))
                .collect::<Result<Vec<_>, _>>()?;
            let universe = spec.train_universe.parse()?;
            let benchmark = spec.train_benchmark.parse()?;
            predict_combo_signals(
                market,
                start,
                end,
                &universe,
                Some(benchmark),
                spec.train_min_list_days,
                spec.combine_config.preprocess,
                &specs,
                &models,
                library_path,
            )?
        }
        FactorKind::Expr => {
            let spec = FactorSpec::parse_toml(&detail.factor.expr_toml)?;
            compute_factor_signals(market, start, end, &UniverseSpec::AllStock, None, 60, &spec)?
        }
    };
    rows.into_iter()
        .map(|(date, rows)| factor_views(rows).map(|daily| (date, daily)))
        .collect()
}

fn load_model(
    models_dir: &Path,
    artifact: &StoredModelArtifact,
) -> Result<FoldModelSnapshot, Box<dyn std::error::Error>> {
    let path = models_dir.join(&artifact.model_path);
    let bytes = fs::read(&path).map_err(|error| format!("{}: {error}", path.display()))?;
    let actual = format!("{:x}", Sha256::digest(&bytes));
    if actual != artifact.sha256 {
        return Err(format!(
            "SHA-256 mismatch for {} (expected {}, got {actual})",
            path.display(),
            artifact.sha256
        )
        .into());
    }
    Ok(FoldModelSnapshot {
        fold_index: artifact.fold_index,
        pred_start: artifact.pred_start,
        pred_end: artifact.pred_end,
        best_iteration: artifact.best_iteration,
        model_str: String::from_utf8(bytes)
            .map_err(|error| format!("{}: {error}", path.display()))?,
    })
}

fn factor_views(
    rows: Vec<(SecurityId, f64)>,
) -> Result<Vec<FactorView>, Box<dyn std::error::Error>> {
    let mut daily = rows
        .into_iter()
        .map(|(id, value)| {
            id.to_string()
                .parse()
                .map(|symbol: Symbol| FactorView { symbol, value })
        })
        .collect::<Result<Vec<_>, _>>()?;
    daily.sort_by_key(|factor| factor.symbol);
    Ok(daily)
}
