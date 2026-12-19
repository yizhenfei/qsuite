use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    path::Path,
};

use qsuite_backtest::BacktestConfig;
use qsuite_backtest_store::{BacktestFactorBinding, valid_strategy_slot};
use qsuite_combine::{compute_factor_signals, decode_fold_models_blob, predict_combo_signals};
use qsuite_core::{SecurityId, TradeDate};
use qsuite_eval::UniverseSpec;
use qsuite_factor::FactorSpec;
use qsuite_factor_store::StudyRecord;
use qsuite_factor_store::{FactorDetail, FactorKind, FactorStore, TargetRef};
use qsuite_storage::{StorageLayout, sqlite::SqliteConfig};
use qsuite_store::DataStore;
use qsuite_strategy_sdk::{FactorView, Symbol};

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
        .map(|(map, _)| map)
}
type MountedFactors = (BTreeMap<String, DailyFactors>, Vec<BacktestFactorBinding>);
pub fn resolve_in_study(
    study: Option<&StudyRecord>,
    targets: &[String],
    layout: &StorageLayout,
    sqlite: &SqliteConfig,
    market: &DataStore,
    config: &BacktestConfig,
    library_path: Option<&Path>,
) -> Result<MountedFactors, FactorError> {
    let mut seen = BTreeSet::new();
    let mut parsed = Vec::new();
    for raw in targets {
        let (slot, target) = match raw.split_once('=') {
            Some((slot, target)) if valid_strategy_slot(slot) => (Some(slot), target),
            Some(_) => {
                return Err(FactorError::InvalidTarget(format!(
                    "invalid --factor slot {raw:?}"
                )));
            }
            None => (None, raw.as_str()),
        };
        let reference = TargetRef::parse(target)
            .map_err(|e| FactorError::InvalidTarget(format!("invalid --factor {raw:?}: {e}")))?;
        let key = match reference {
            TargetRef::Id(id) => id.to_string(),
            TargetRef::Name(n) => n,
        };
        if !seen.insert(slot.unwrap_or(&key).to_owned()) {
            return Err(FactorError::InvalidTarget(format!(
                "duplicate --factor target {raw:?}"
            )));
        }
        parsed.push((slot, target));
    }
    let mut bindings = Vec::new();
    let mut resolved = BTreeSet::new();
    let store = FactorStore::open_cli_lazy(layout.db_path(), sqlite);
    let blobs_dir = layout.blobs_dir();
    let mut engine = qsuite_data_engine::DataEngine::new(market.clone());
    let mut factors = BTreeMap::new();
    for (slot, target) in parsed {
        let load_error =
            |error: &dyn fmt::Display| FactorError::Load(format!("--factor {target}: {error}"));
        let detail = store
            .get_factor_detail_in_study(study.map(|s| s.id), target)
            .map_err(|error| load_error(&error))?;
        let factor = &detail.factor;
        let key = slot.unwrap_or(target);
        let name = factor.name.as_deref().unwrap_or(target);
        if factors.contains_key(key)
            || (slot.is_none() && (!resolved.insert(factor.id) || factors.contains_key(name)))
        {
            return Err(FactorError::InvalidTarget(format!(
                "duplicate --factor target {key:?}"
            )));
        }
        let daily = resolve_source(
            &detail,
            &blobs_dir,
            &mut engine,
            config,
            library_path,
            study,
        )
        .map_err(|e| load_error(e.as_ref()))?;
        if slot.is_none() && name != target {
            factors.insert(name.to_owned(), daily.clone());
        }
        factors.insert(key.to_owned(), daily);
        bindings.push(BacktestFactorBinding {
            slot: slot.unwrap_or(name).into(),
            factor_id: factor.id,
            factor_name: factor.name.clone(),
            factor_kind: factor.kind.to_string(),
        });
    }
    Ok((factors, bindings))
}

fn resolve_source(
    detail: &FactorDetail,
    blobs_dir: &Path,
    market: &mut qsuite_data_engine::DataEngine,
    config: &BacktestConfig,
    library_path: Option<&Path>,
    study: Option<&StudyRecord>,
) -> Result<DailyFactors, Box<dyn std::error::Error>> {
    let start = config.start_date;
    let end = config.end_date;
    let rows = match detail.factor.kind {
        FactorKind::Gru => {
            let spec = detail
                .gru_spec
                .as_ref()
                .ok_or("missing GRU specification")?;
            let bytes = qsuite_storage::blobs::read_blob(blobs_dir, &spec.model_blob_sha256)?;
            let models = qsuite_gru::decode_gru_models_blob(&bytes)?;
            let inputs = spec
                .extra_factors
                .iter()
                .map(|f| FactorSpec::parse_toml(&f.expr_toml))
                .collect::<Result<Vec<_>, _>>()?;
            let mut eval = qsuite_eval::EvalConfig::new(start);
            eval.end = Some(end);
            eval.universe = spec.train_universe.parse()?;
            eval.benchmark = Some(spec.train_benchmark.parse()?);
            eval.min_list_days = spec.train_min_list_days;
            qsuite_gru::predict_gru_signals_for_backtest(
                market,
                &eval,
                &inputs,
                &spec.gru_config,
                &models,
                &std::sync::atomic::AtomicBool::new(false),
            )?
        }
        FactorKind::Lgbm => {
            let spec = detail
                .lgbm_spec
                .as_ref()
                .ok_or("missing LightGBM specification")?;
            let bundle = qsuite_storage::blobs::read_blob(blobs_dir, &spec.model_blob_sha256)?;
            let models = decode_fold_models_blob(&bundle)?;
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
            let (universe, benchmark, min_days) = match study {
                Some(s) => (
                    s.universe.parse()?,
                    Some(s.benchmark.parse()?),
                    s.min_list_days,
                ),
                None => (UniverseSpec::AllStock, None, 60),
            };
            compute_factor_signals(market, start, end, &universe, benchmark, min_days, &spec)?
        }
    };
    rows.into_iter()
        .map(|(date, rows)| factor_views(rows).map(|daily| (date, daily)))
        .collect()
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
