use super::{EvalOptions, Failure, report};
use clap::Args;
use qsuite_combine::{
    CombineConfig, CombineError, CombineInputFactor, FeatureImportanceRow, FeaturePreprocess,
    FoldModelSnapshot, LabelMode, StoredModelArtifact, WindowMode, predict_on_view,
    run_combine_with_library,
};
use qsuite_data_engine::DataEngine;
use qsuite_eval::{EvalConfig, EvalContext, EvalError, FactorEvalReport};
use qsuite_factor::FactorSpec;
use qsuite_factor::{FieldSet, check_factor};
use qsuite_factor_store::{
    CreateLgbmFactorInput, FactorKind, FactorRecord, FactorStatus, FactorStore, FactorStoreError,
    LgbmFactorSpec, LgbmInputFactorSnapshot, ListFactorsQuery, PhaseKind, validate_factor_name,
};
use qsuite_lgbm::{LgbmError, Objective, TrainParams};
use qsuite_storage::{
    StorageLayout,
    fs::{atomic_write_bytes, ensure_dir},
};
use report::Align::{Left, Right};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet},
    fs::{self, File},
    io::{self, Write},
    path::{Path, PathBuf},
};

#[derive(Args)]
pub(super) struct CombineArgs {
    #[arg(conflicts_with_all = ["status", "all"])]
    targets: Vec<String>,
    #[arg(long, conflicts_with = "all")]
    status: Option<FactorStatus>,
    #[arg(long)]
    all: bool,
    #[arg(long)]
    name: Option<String>,
    #[arg(long)]
    desc: Option<String>,
    #[arg(long)]
    no_save: bool,
    #[command(flatten)]
    eval: EvalOptions,
    #[arg(long, default_value_t = CombineConfig::default().window_mode)]
    window_mode: WindowMode,
    #[arg(long, default_value_t = CombineConfig::default().train_window)]
    train_window: usize,
    #[arg(long, default_value_t = CombineConfig::default().valid_window)]
    valid_window: usize,
    #[arg(long, default_value_t = CombineConfig::default().retrain_every)]
    retrain_every: usize,
    #[arg(long)]
    embargo_days: Option<usize>,
    #[arg(long, default_value_t = CombineConfig::default().label_horizon)]
    label_horizon: usize,
    #[arg(long, default_value_t = CombineConfig::default().label_mode)]
    label_mode: LabelMode,
    #[arg(long, default_value_t = CombineConfig::default().preprocess)]
    preprocess: FeaturePreprocess,
    #[arg(long, default_value_t = TrainParams::default().objective)]
    objective: Objective,
    #[arg(long, default_value_t = TrainParams::default().num_boost_round)]
    num_boost_round: usize,
    #[arg(long, default_value_t = TrainParams::default().early_stopping_rounds)]
    early_stopping_rounds: usize,
    #[arg(long, default_value_t = TrainParams::default().learning_rate)]
    learning_rate: f64,
    #[arg(long, default_value_t = TrainParams::default().num_leaves)]
    num_leaves: i32,
    #[arg(long, default_value_t = TrainParams::default().max_depth, allow_negative_numbers = true)]
    max_depth: i32,
    #[arg(long, default_value_t = TrainParams::default().min_data_in_leaf)]
    min_data_in_leaf: i32,
    #[arg(long, default_value_t = TrainParams::default().feature_fraction)]
    feature_fraction: f64,
    #[arg(long, default_value_t = TrainParams::default().bagging_fraction)]
    bagging_fraction: f64,
    #[arg(long, default_value_t = TrainParams::default().bagging_freq)]
    bagging_freq: i32,
    #[arg(long, default_value_t = TrainParams::default().lambda_l1)]
    lambda_l1: f64,
    #[arg(long, default_value_t = TrainParams::default().lambda_l2)]
    lambda_l2: f64,
    #[arg(long, default_value_t = TrainParams::default().seed, allow_negative_numbers = true)]
    seed: i32,
    #[arg(long, default_value_t = TrainParams::default().num_threads)]
    num_threads: i32,
    #[arg(long)]
    json: Option<PathBuf>,
    #[arg(long)]
    daily_csv: Option<PathBuf>,
    #[arg(long)]
    ic_csv: Option<PathBuf>,
}

impl CombineArgs {
    fn config(&self) -> CombineConfig {
        CombineConfig {
            window_mode: self.window_mode,
            train_window: self.train_window,
            valid_window: self.valid_window,
            retrain_every: self.retrain_every,
            embargo_days: self.embargo_days,
            label_horizon: self.label_horizon,
            label_mode: self.label_mode,
            preprocess: self.preprocess,
            lgbm: TrainParams {
                objective: self.objective,
                num_boost_round: self.num_boost_round,
                early_stopping_rounds: self.early_stopping_rounds,
                learning_rate: self.learning_rate,
                num_leaves: self.num_leaves,
                max_depth: self.max_depth,
                min_data_in_leaf: self.min_data_in_leaf,
                feature_fraction: self.feature_fraction,
                bagging_fraction: self.bagging_fraction,
                bagging_freq: self.bagging_freq,
                lambda_l1: self.lambda_l1,
                lambda_l2: self.lambda_l2,
                seed: self.seed,
                num_threads: self.num_threads,
            },
        }
    }
}

impl From<CombineError> for Failure {
    fn from(error: CombineError) -> Self {
        let code = match error {
            CombineError::InvalidConfig(_)
            | CombineError::Eval(EvalError::InvalidConfig(_))
            | CombineError::Lgbm(LgbmError::InvalidInput(_)) => 1,
            _ => 2,
        };
        Self(code, error.to_string())
    }
}

pub(super) fn execute(
    mut args: CombineArgs,
    target_study: Option<&str>,
    store: &FactorStore,
    market: &mut DataEngine,
    layout: &StorageLayout,
    library_path: Option<&Path>,
    out: &mut dyn Write,
) -> Result<(), Failure> {
    if !args.no_save
        && let Some(name) = &args.name
    {
        validate_factor_name(name)?;
    }
    let study = match store.resolve_study(target_study) {
        Ok(s) => Some(s),
        Err(FactorStoreError::StudyNotFound(_)) if args.no_save && target_study.is_none() => None,
        Err(e) => return Err(e.into()),
    };
    let phase = PhaseKind::FactorCombine;
    if !args.no_save && !study.as_ref().unwrap().is_phase_active(phase) {
        return Err(FactorStoreError::StudyBoundaryViolation(
            "factor_combine phase is not active".into(),
        )
        .into());
    }
    let seq = study.as_ref().and_then(|s| s.phase_segment_seq(phase));
    let scope = args.eval.resolve(study.as_ref(), seq, Vec::new())?;
    let study_id = scope.study_id;
    if args.targets.is_empty() && args.status.is_none() && !args.all {
        if study.is_none() {
            return Err(Failure(1, "provide targets, --status or --all".into()));
        }
        args.status = Some(FactorStatus::Accepted);
    }
    let config = args.config();
    config
        .validate()
        .map_err(qsuite_combine::CombineError::from)?;
    let factors = if args.targets.is_empty() {
        store
            .list_factors(&ListFactorsQuery {
                study_id,
                status: args.status,
                kind: Some(FactorKind::Expr),
                limit: usize::MAX,
                ..Default::default()
            })?
            .into_iter()
            .map(|item| item.factor)
            .collect()
    } else {
        args.targets
            .iter()
            .map(|target| store.get_factor_in_study(study_id, target))
            .collect::<Result<Vec<_>, _>>()?
    };
    let mut seen = HashSet::new();
    let factors: Vec<_> = factors
        .into_iter()
        .filter(|factor| seen.insert(factor.id))
        .collect();
    let inputs = factors
        .iter()
        .map(|factor| {
            if factor.kind == FactorKind::Lgbm {
                return Err(Failure(
                    1,
                    format!(
                        "factor #{} ({}) is LightGBM. combine accepts only expression factors",
                        factor.id,
                        factor.name.as_deref().unwrap_or("-")
                    ),
                ));
            }
            Ok(CombineInputFactor {
                id: Some(factor.id),
                name: factor
                    .name
                    .clone()
                    .unwrap_or_else(|| format!("#{}", factor.id)),
                spec: FactorSpec::parse_toml(&factor.expr_toml)?,
            })
        })
        .collect::<Result<Vec<_>, Failure>>()?;
    if inputs.len() < 2 {
        return Err(Failure(
            1,
            "at least two distinct input factors are required".into(),
        ));
    }
    let result = run_combine_with_library(market, &inputs, &scope.config, &config, library_path)?;
    if !args.no_save {
        let parent_ids: Vec<_> = factors.iter().map(|factor| factor.id).collect();
        let input_factors: Vec<_> = result
            .factors
            .iter()
            .zip(&factors)
            .map(|(meta, factor)| LgbmInputFactorSnapshot {
                id: meta.id,
                name: meta.name.clone(),
                expr_hash: meta.expr_hash.clone(),
                warmup_days: meta.warmup_days,
                expr_toml: factor.expr_toml.clone(),
            })
            .collect();
        let prefix = &result.combo_hash[..16];
        let models_dir = layout.models_artifacts_dir();
        let combo_dir = models_dir.join(prefix);
        let storage_error = |error: qsuite_storage::StorageError| Failure(2, error.to_string());
        ensure_dir(&combo_dir, 0o750).map_err(storage_error)?;
        let archive_lock = File::open(&combo_dir)?;
        archive_lock.lock()?;
        let mut written = Vec::new();
        let model_artifacts = result
            .fold_models
            .iter()
            .map(|model| {
                let model_path = format!("{prefix}/fold_{}.txt", model.fold_index);
                let path = models_dir.join(&model_path);
                let bytes = model.model_str.as_bytes();
                match fs::read(&path) {
                    Ok(existing) if existing == bytes => {}
                    Ok(_) => {
                        return Err(Failure(
                            2,
                            format!("model archive differs at {}", path.display()),
                        ));
                    }
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {
                        atomic_write_bytes(&path, bytes).map_err(storage_error)?;
                        written.push(path);
                    }
                    Err(error) => return Err(error.into()),
                }
                Ok(StoredModelArtifact {
                    fold_index: model.fold_index,
                    pred_start: model.pred_start,
                    pred_end: model.pred_end,
                    best_iteration: model.best_iteration,
                    model_path,
                    sha256: format!("{:x}", Sha256::digest(bytes)),
                })
            })
            .collect::<Result<Vec<_>, Failure>>();
        let saved = model_artifacts.and_then(|model_artifacts| {
            Ok(store.create_lgbm_factor_in_study(
                study_id.unwrap(),
                CreateLgbmFactorInput {
                    name: args.name.as_deref(),
                    description: args.desc.as_deref(),
                    parent_ids: &parent_ids,
                    train_min_list_days: scope.config.min_list_days,
                    input_factors: &input_factors,
                    model_artifacts: &model_artifacts,
                    report: &result,
                },
            )?)
        });
        if saved.is_err() {
            for path in written {
                let _ = fs::remove_file(path);
            }
        }
        drop(archive_lock);
        let (saved, _) = saved?;
        report::record(out, &saved)?;
    }
    if let Some(path) = args.json {
        report::export(path, |out| report::json(out, &result))?;
    }
    report::exports(&result.eval, None, args.daily_csv, args.ic_csv)?;
    writeln!(
        out,
        "Factors: {}\nFolds: {}",
        result.factors.len(),
        result.folds.len()
    )?;
    let eval = &result.eval.config;
    writeln!(
        out,
        "Period: {}..{}\nUniverse: {}\nBenchmark: {}\nOOS predicted cells: {}",
        eval.start_date, eval.end_date, eval.universe, eval.benchmark, result.oos_predicted_cells
    )?;
    report::evaluation_metrics(out, &result.eval)?;
    feature_importance(out, &result.feature_importance)?;
    Ok(())
}

pub(super) fn show(out: &mut dyn Write, spec: &LgbmFactorSpec) -> io::Result<()> {
    writeln!(
        out,
        "\nLightGBM training\nPeriod: {}..{}\nUniverse: {}\nBenchmark: {}\nMin list days: {}\nOOS predicted cells: {}",
        spec.train_start_date,
        spec.train_end_date,
        spec.train_universe,
        spec.train_benchmark,
        spec.train_min_list_days,
        spec.oos_predicted_cells
    )?;
    report::json(out, &spec.combine_config)?;
    writeln!(out, "Saved models: {}", spec.model_artifacts.len())?;
    writeln!(out, "\nWalk-forward folds ({})", spec.folds.len())?;
    let folds = spec
        .folds
        .iter()
        .map(|fold| {
            let validation = fold
                .valid_start
                .zip(fold.valid_end)
                .map_or_else(|| "-".into(), |(start, end)| format!("{start}..{end}"));
            vec![
                fold.fold_index.to_string(),
                format!("{}..{}", fold.train_start, fold.train_end),
                validation,
                format!("{}..{}", fold.pred_start, fold.pred_end),
                format!(
                    "{}/{}/{}",
                    fold.train_samples, fold.valid_samples, fold.pred_samples
                ),
                format!("{}/{}", fold.best_iteration, fold.iterations_run),
                report::number(fold.best_valid_loss),
            ]
        })
        .collect::<Vec<_>>();
    report::write_table(
        out,
        &[
            ("Fold", Right),
            ("Training", Left),
            ("Validation", Left),
            ("Prediction", Left),
            ("Train/Valid/Pred samples", Right),
            ("Best/Run iterations", Right),
            ("Valid loss", Right),
        ],
        &folds,
    )?;
    feature_importance(out, &spec.feature_importance)
}

fn feature_importance(out: &mut dyn Write, values: &[FeatureImportanceRow]) -> io::Result<()> {
    #[allow(clippy::float_arithmetic)]
    fn percent(share: f64) -> String {
        format!("{:.2}%", share * 100.0)
    }

    let mut sorted = values.iter().collect::<Vec<_>>();
    sorted.sort_by(|a, b| b.gain.total_cmp(&a.gain));
    let rows = sorted
        .into_iter()
        .map(|row| {
            vec![
                row.name.clone(),
                report::number(Some(row.gain)),
                percent(row.gain_share),
                report::number(Some(row.split)),
                percent(row.split_share),
            ]
        })
        .collect::<Vec<_>>();
    writeln!(out, "\nFeature importance")?;
    report::write_table(
        out,
        &[
            ("Name", Left),
            ("Gain", Right),
            ("Gain share", Right),
            ("Split", Right),
            ("Split share", Right),
        ],
        &rows,
    )
}

pub(super) fn evaluate(
    layout: &StorageLayout,
    library_path: Option<&Path>,
    context: &EvalContext,
    config: &EvalConfig,
    factor: &FactorRecord,
    spec: &LgbmFactorSpec,
) -> Result<FactorEvalReport, Failure> {
    let models_dir = layout.models_artifacts_dir();
    let models = spec
        .model_artifacts
        .iter()
        .map(|artifact| {
            let relative = Path::new(&artifact.model_path);
            if relative.as_os_str().is_empty()
                || relative
                    .components()
                    .any(|c| !matches!(c, std::path::Component::Normal(_)))
            {
                return Err(Failure(
                    2,
                    format!("invalid model artifact path: {}", relative.display()),
                ));
            }
            let path = models_dir.join(relative);
            let bytes = fs::read(&path).map_err(|error| {
                Failure(2, format!("cannot read model {}: {error}", path.display()))
            })?;
            if format!("{:x}", Sha256::digest(&bytes)) != artifact.sha256 {
                return Err(Failure(
                    2,
                    format!("SHA-256 mismatch for model {}", path.display()),
                ));
            }
            let model_str = String::from_utf8(bytes).map_err(|error| {
                Failure(2, format!("invalid model text {}: {error}", path.display()))
            })?;
            Ok(FoldModelSnapshot {
                fold_index: artifact.fold_index,
                pred_start: artifact.pred_start,
                pred_end: artifact.pred_end,
                best_iteration: artifact.best_iteration,
                model_str,
            })
        })
        .collect::<Result<Vec<_>, Failure>>()?;
    let checked = inputs(spec)?;
    let dates = context.obs_dates();
    let signals = predict_on_view(
        context.0,
        spec.combine_config.preprocess,
        &checked,
        &models,
        library_path,
    )?;
    let securities = &context.panel().securities;
    let columns: HashMap<_, _> = securities
        .iter()
        .enumerate()
        .map(|(column, security)| (security.security_id, column))
        .collect();
    let mut values = vec![f64::NAN; dates.len() * securities.len()];
    for (row, date) in dates.iter().enumerate() {
        if let Some(daily) = signals.get(date) {
            for (security, value) in daily {
                if let Some(&column) = columns.get(security) {
                    values[row * securities.len() + column] = *value;
                }
            }
        }
    }
    Ok(context.evaluate_signal_matrix(&values, &factor.expr_hash, warmup_days(spec), config)?)
}

pub(super) fn warmup_days(spec: &LgbmFactorSpec) -> usize {
    spec.input_factors
        .iter()
        .map(|factor| factor.warmup_days)
        .max()
        .unwrap_or(0)
}
fn inputs(spec: &LgbmFactorSpec) -> Result<Vec<qsuite_factor::CheckedFactor>, Failure> {
    spec.input_factors
        .iter()
        .map(|s| Ok(check_factor(&FactorSpec::parse_toml(&s.expr_toml)?)?))
        .collect()
}
pub(super) fn fields(spec: &LgbmFactorSpec) -> Result<FieldSet, Failure> {
    Ok(FieldSet::from_batch(&inputs(spec)?))
}
