use super::{EvalOptions, Failure, report};
use clap::Args;
use qsuite_combine::{
    CombineConfig, CombineError, CombineInputFactor, FeatureImportanceRow, FeaturePreprocess,
    LabelMode, WindowMode, run_combine_with_library,
};
use qsuite_data_engine::DataEngine;
use qsuite_eval::{EvalConfig, EvalContext, EvalError, FactorEvalReport};
use qsuite_factor::FactorSpec;
use qsuite_factor::FieldSet;
use qsuite_factor_store::{
    CreateLgbmFactorInput, FactorKind, FactorRecord, FactorStatus, FactorStore, FactorStoreError,
    LgbmFactorSpec, LgbmInputFactorSnapshot, ListFactorsQuery, PhaseKind, validate_factor_name,
};
use qsuite_lgbm::{LgbmError, Objective, TrainParams};
use qsuite_research::{FactorResearchExt, evaluate_archived_lgbm_factor};
use qsuite_storage::StorageLayout;
use report::Align::{Left, Right};

use std::{
    collections::HashSet,
    io::{self, Write},
    path::{Path, PathBuf},
};

#[derive(Args)]
pub(super) struct CombineArgs {
    #[arg(long,value_name="ID_OR_NAME",conflicts_with_all=["targets","status","all"])]
    factor_set: Option<String>,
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
    let scope = args
        .eval
        .resolve(study.as_ref(), seq, !args.no_save, Vec::new())?;
    let study_id = scope.study_id;
    let factor_set_id = if let Some(key) = args.factor_set.as_deref() {
        let sid = study_id.ok_or_else(|| Failure(1, "--factor-set requires a study".into()))?;
        let id = match key.parse::<i64>() {
            Ok(id) => id,
            Err(_) => {
                store
                    .list_study_factor_sets(sid)?
                    .into_iter()
                    .find(|set| set.name == key)
                    .ok_or_else(|| Failure(1, format!("unknown factor set {key}")))?
                    .id
            }
        };
        let set = store.get_study_factor_set(Some(&sid.to_string()), id)?;
        if set.factor_ids.is_empty() {
            return Err(Failure(1, "empty factor set".into()));
        }
        args.targets = set.factor_ids.iter().map(ToString::to_string).collect();
        Some(id)
    } else {
        None
    };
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
            if factor_set_id.is_some()
                && !matches!(
                    factor.status,
                    FactorStatus::Evaluated | FactorStatus::Accepted
                )
            {
                return Err(Failure(
                    1,
                    format!("factor #{} is not evaluated or accepted", factor.id),
                ));
            }
            if factor.kind != FactorKind::Expr {
                return Err(Failure(
                    1,
                    format!(
                        "factor #{} ({}) is {}. combine accepts only expression factors",
                        factor.id,
                        factor.name.as_deref().unwrap_or("-"),
                        if factor.kind == FactorKind::Gru {
                            "GRU"
                        } else {
                            "LightGBM"
                        }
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
        let (saved, _) = store.archive_lgbm_factor_in_study(
            study_id.unwrap(),
            &layout.blobs_dir(),
            CreateLgbmFactorInput {
                factor_set_id,
                base_factor_id: None,
                name: args.name.as_deref(),
                description: args.desc.as_deref(),
                parent_ids: &parent_ids,
                train_min_list_days: scope.config.min_list_days,
                input_factors: &input_factors,
                model_blob_sha256: "",
                report: &result,
            },
        )?;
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
    writeln!(out, "Saved models: {}", spec.folds.len())?;
    writeln!(out, "Model blob: {}", spec.model_blob_sha256)?;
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
    evaluate_archived_lgbm_factor(
        spec,
        &layout.blobs_dir(),
        library_path,
        context,
        config,
        factor,
    )
    .map_err(|error| match error {
        FactorStoreError::Storage(message) => Failure(2, message),
        other => other.into(),
    })
}

pub(super) fn warmup_days(spec: &LgbmFactorSpec) -> usize {
    spec.warmup_days()
}
pub(super) fn fields(spec: &LgbmFactorSpec) -> Result<FieldSet, Failure> {
    Ok(FieldSet::from_batch(&spec.checked_inputs()?))
}
