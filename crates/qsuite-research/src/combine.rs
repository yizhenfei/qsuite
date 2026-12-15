use super::{Result, invalid, parse_stored};
use qsuite_combine::{
    CombineError, CombineFoldProgress, CombineInputFactor, CombineReport, FoldModelSnapshot,
    StoredModelArtifact, predict_on_view, run_combine_with_runtime,
};
use qsuite_data_engine::DataEngine;
use qsuite_eval::{
    EvalConfig, EvalConfigExt, EvalContext, EvalError, FactorEvalReport, NeutralizeMode,
    UniverseSpec,
};
use qsuite_factor::{FactorSpec, FieldSet};
use qsuite_factor_store::*;
use qsuite_storage::fs::{atomic_write_bytes, ensure_dir};
use sha2::{Digest, Sha256};
use std::{
    cell::Cell,
    collections::HashMap,
    fs::{self, File},
    io,
    path::Path,
    sync::atomic::{AtomicBool, Ordering},
};

fn eval_error(error: EvalError) -> FactorStoreError {
    match error {
        EvalError::InvalidConfig(message) => invalid(message),
        EvalError::Factor(e) => FactorStoreError::Factor(e),
        EvalError::DataError(message) => FactorStoreError::Storage(message),
    }
}

fn combine_error(error: CombineError) -> FactorStoreError {
    match error {
        CombineError::Factor(e) => FactorStoreError::Factor(e),
        CombineError::Eval(e) => eval_error(e),
        CombineError::Lgbm(qsuite_lgbm::LgbmError::LibraryLoad(_)) => {
            FactorStoreError::Storage(error.to_string())
        }
        CombineError::Cancelled => FactorStoreError::Interrupted(error.to_string()),
        CombineError::InvalidConfig(_)
        | CombineError::InsufficientHistory { .. }
        | CombineError::Data(_)
        | CombineError::Lgbm(_) => invalid(error),
    }
}

fn segment_config(study: &StudyRecord, seq: i32, data: &mut DataEngine) -> Result<EvalConfig> {
    let seg = study
        .segment(seq)
        .ok_or_else(|| invalid("missing study segment"))?;
    let mut calendar = EvalConfig::new(parse_stored("1990-01-01".into())?);
    calendar.universe = UniverseSpec::AllStock;
    let mut req = calendar
        .data_request(0, FieldSet::new())
        .map_err(eval_error)?;
    req.sim_context = None;
    let dates = &data.prepare(&req).map_err(eval_error)?.eval_dates;
    if dates.len() < 3 {
        return Err(invalid("evaluation requires three trading days"));
    }
    let latest = *dates.last().unwrap();
    let end = seg
        .end_date
        .clone()
        .map(parse_stored)
        .transpose()?
        .unwrap_or(latest);
    let mut cfg = EvalConfig::new(dates[1].max(parse_stored(seg.start_date.clone())?));
    cfg.end = Some(end.min(latest));
    cfg.universe = parse_stored(study.universe.clone())?;
    cfg.benchmark = Some(parse_stored(study.benchmark.clone())?);
    cfg.min_list_days = study.min_list_days;
    cfg.neutralize = Some(if study.neutralize == "none" {
        NeutralizeMode::None
    } else {
        parse_stored(study.neutralize.clone())?
    });
    cfg.exec_price = parse_stored(study.exec_price.clone())?;
    Ok(cfg)
}

fn with_archive<T>(
    models_dir: &Path,
    result: &CombineReport,
    save: impl FnOnce(&[StoredModelArtifact]) -> Result<Option<T>>,
) -> Result<Option<T>> {
    let prefix = &result.combo_hash[..16];

    let combo_dir = models_dir.join(prefix);

    ensure_dir(&combo_dir, 0o750)?;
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
                    return Err(FactorStoreError::Storage(format!(
                        "model archive differs at {}",
                        path.display()
                    )));
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    atomic_write_bytes(&path, bytes)?;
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
        .collect::<Result<Vec<_>>>();

    let saved = model_artifacts.and_then(|artifacts| save(&artifacts));
    if !matches!(saved, Ok(Some(_))) {
        for path in written {
            let _ = fs::remove_file(path);
        }
    }
    drop(archive_lock);
    saved
}

pub(super) fn archive_lgbm_factor_in_study(
    store: &FactorStore,
    study_id: i64,
    models_dir: &Path,
    input: CreateLgbmFactorInput<'_>,
) -> Result<(FactorRecord, i64)> {
    with_archive(models_dir, input.report, |model_artifacts| {
        store
            .create_lgbm_factor_in_study(
                study_id,
                CreateLgbmFactorInput {
                    model_artifacts,
                    ..input
                },
            )
            .map(Some)
    })?
    .ok_or_else(|| FactorStoreError::Storage("archive interrupted".into()))
}
pub fn evaluate_archived_lgbm_factor(
    spec: &LgbmFactorSpec,
    models_dir: &Path,
    library_path: Option<&Path>,
    context: &EvalContext,
    config: &EvalConfig,
    factor: &FactorRecord,
) -> Result<FactorEvalReport> {
    evaluate_checked(
        spec,
        models_dir,
        library_path,
        context,
        config,
        factor,
        &spec.checked_inputs()?,
    )
}
fn evaluate_checked(
    spec: &LgbmFactorSpec,
    models_dir: &Path,
    library_path: Option<&Path>,
    context: &EvalContext,
    config: &EvalConfig,
    factor: &FactorRecord,
    checked: &[qsuite_factor::CheckedFactor],
) -> Result<FactorEvalReport> {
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
                return Err(FactorStoreError::Storage(format!(
                    "invalid model artifact path: {}",
                    relative.display()
                )));
            }
            let path = models_dir.join(relative);
            let bytes = fs::read(&path).map_err(|error| {
                FactorStoreError::Storage(format!("cannot read model {}: {error}", path.display()))
            })?;
            if format!("{:x}", Sha256::digest(&bytes)) != artifact.sha256 {
                return Err(FactorStoreError::Storage(format!(
                    "SHA-256 mismatch for model {}",
                    path.display()
                )));
            }
            let model_str = String::from_utf8(bytes).map_err(|error| {
                FactorStoreError::Storage(format!("invalid model text {}: {error}", path.display()))
            })?;
            Ok(FoldModelSnapshot {
                fold_index: artifact.fold_index,
                pred_start: artifact.pred_start,
                pred_end: artifact.pred_end,
                best_iteration: artifact.best_iteration,
                model_str,
            })
        })
        .collect::<Result<Vec<_>>>()?;

    let dates = context.obs_dates();
    let signals = predict_on_view(
        context.0,
        spec.combine_config.preprocess,
        checked,
        &models,
        library_path,
    )
    .map_err(|e| FactorStoreError::Storage(e.to_string()))?;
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
    context
        .evaluate_signal_matrix(&values, &factor.expr_hash, spec.warmup_days(), config)
        .map_err(eval_error)
}

fn stopped(stop: Option<&AtomicBool>) -> bool {
    stop.is_some_and(|s| s.load(Ordering::Acquire))
}

pub(super) fn execute_study_combine_run(
    store: &FactorStore,
    run_id: i64,
    market: &mut DataEngine,
    models_dir: &Path,
    library_path: Option<&Path>,
    compute_threads: Option<usize>,
    stop: Option<&AtomicBool>,
) -> Result<StudyCombineRunRecord> {
    let run = store.mark_study_combine_run_running(run_id)?;
    if run.status != StudyCombineRunStatus::Running || stopped(stop) {
        return Ok(run);
    }
    let (study, factors) = store.study_combine_inputs(&run)?;
    let cfg = segment_config(&study, run.segment_seq, market)?;
    let inputs = factors
        .iter()
        .map(|f| {
            Ok(CombineInputFactor {
                id: Some(f.id),
                name: f.name.clone().unwrap_or_else(|| format!("#{}", f.id)),
                spec: FactorSpec::parse_toml(&f.expr_toml).map_err(FactorStoreError::Factor)?,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let failure = Cell::new(None);
    let cancelled = Cell::new(false);
    let mut progress = |p: CombineFoldProgress| {
        let line = format!(
            "Fold {}/{}  {}..{}  best_iteration={}\n",
            p.done_folds, p.total_folds, p.fold.pred_start, p.fold.pred_end, p.fold.best_iteration
        );

        match store.record_study_combine_run_progress(run_id, p.done_folds, p.total_folds, &line) {
            Ok(true) => {}
            Ok(false) => cancelled.set(true),
            Err(e) => {
                failure.set(Some(e));
                cancelled.set(true);
            }
        }
    };
    let should_stop = || stopped(stop) || cancelled.get();
    let result = run_combine_with_runtime(
        market,
        &inputs,
        &cfg,
        &run.combine_config,
        library_path,
        compute_threads,
        should_stop,
        Some(&mut progress),
    );
    if let Some(e) = failure.take() {
        return Err(e);
    }

    if should_stop() || matches!(result, Err(CombineError::Cancelled)) {
        return Ok(store.get_study_combine_run(run_id)?.run);
    }
    let report = result.map_err(combine_error)?;
    let snapshots = report
        .factors
        .iter()
        .zip(&factors)
        .map(|(meta, f)| LgbmInputFactorSnapshot {
            id: meta.id,
            name: meta.name.clone(),
            expr_hash: meta.expr_hash.clone(),
            warmup_days: meta.warmup_days,
            expr_toml: f.expr_toml.clone(),
        })
        .collect::<Vec<_>>();
    let saved = with_archive(models_dir, &report, |model_artifacts| {
        store.complete_study_combine_run(run_id, &report, &snapshots, model_artifacts, stop)
    });
    match saved {
        Ok(Some(run)) => Ok(run),
        Ok(None) | Err(FactorStoreError::Interrupted(_)) => {
            Ok(store.get_study_combine_run(run_id)?.run)
        }
        Err(e) => Err(e),
    }
}

pub(super) fn evaluate_accepted_lgbm_on_segment(
    store: &FactorStore,
    study_id: i64,
    segment_seq: i32,
    market: &mut DataEngine,
    models_dir: &Path,
    library_path: Option<&Path>,
    stop: Option<&AtomicBool>,
) -> Result<usize> {
    let (study, models) = store.pending_lgbm_evaluations(study_id, segment_seq)?;
    if models.is_empty() || stopped(stop) {
        return Ok(0);
    }
    let cfg = segment_config(&study, segment_seq, market)?;
    let mut count = 0;
    for (factor, spec) in models {
        if stopped(stop) {
            break;
        }
        let id = factor.id;
        let checked = spec.checked_inputs()?;
        let ctx = EvalContext::prepare(
            market,
            &cfg,
            spec.warmup_days(),
            FieldSet::from_batch(&checked),
        )
        .map_err(eval_error)?;
        let report = evaluate_checked(
            &spec,
            models_dir,
            library_path,
            &ctx,
            &cfg,
            &factor,
            &checked,
        )?;
        if stopped(stop) {
            break;
        }
        store.save_factor_eval_in_study(study_id, Some(segment_seq), &id.to_string(), &report)?;
        count += 1;
    }
    Ok(count)
}
