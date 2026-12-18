use super::{Result, invalid, parse_stored};
use qsuite_combine::{CombineReport, FoldModelSnapshot, StoredModelArtifact, predict_on_view};
use qsuite_eval::{EvalConfig, EvalContext, EvalError, FactorEvalReport, NeutralizeMode};
use qsuite_factor_store::*;
use qsuite_storage::fs::{atomic_write_bytes, ensure_dir};
use qsuite_worker_proto::{
    ComputeRequest, ComputeResponse, EvalLgbmRequest, KernelBackend, KernelProgress, ProtoError,
    RunCombineRequest, WireCombineInputFactor,
};
use sha2::{Digest, Sha256};
use std::{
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

fn combine_error(error: ProtoError) -> FactorStoreError {
    match error {
        ProtoError::Eval(e) => eval_error(e),
        ProtoError::TooLarge => invalid(error),
        other => super::proto_error(other),
    }
}

fn segment_template(study: &StudyRecord, seq: i32) -> Result<EvalConfig> {
    let seg = study
        .segment(seq)
        .ok_or_else(|| invalid("missing study segment"))?;
    let mut cfg = EvalConfig::new(parse_stored(seg.start_date.clone())?);
    cfg.end = seg.end_date.clone().map(parse_stored).transpose()?;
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
    let checked = spec.checked_inputs()?;
    let models = read_models(spec, models_dir)?;
    let signals = predict_on_view(
        context.0,
        spec.combine_config.preprocess,
        &checked,
        &models,
        library_path,
    )
    .map_err(|e| FactorStoreError::Storage(e.to_string()))?;
    let values = qsuite_combine::signal_matrix(context, signals);
    context
        .evaluate_signal_matrix(&values, &factor.expr_hash, spec.warmup_days(), config)
        .map_err(eval_error)
}
fn read_models(spec: &LgbmFactorSpec, models_dir: &Path) -> Result<Vec<FoldModelSnapshot>> {
    spec.model_artifacts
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
        .collect()
}

pub(super) fn execute_study_combine_run_with_backend(
    store: &FactorStore,
    run_id: i64,
    backend: &mut dyn KernelBackend,
    models_dir: &Path,
    stop: Option<&AtomicBool>,
) -> Result<StudyCombineRunRecord> {
    let local = AtomicBool::new(false);
    let stop = stop.unwrap_or(&local);
    let run = store.mark_study_combine_run_running(run_id)?;
    if run.status != StudyCombineRunStatus::Running || stop.load(Ordering::Acquire) {
        return Ok(run);
    }
    let (study, factors) = store.study_combine_inputs(&run)?;
    let eval_template = segment_template(&study, run.segment_seq)?;
    let inputs = factors
        .iter()
        .map(|f| WireCombineInputFactor {
            id: Some(f.id),
            name: f.name.clone().unwrap_or_else(|| format!("#{}", f.id)),
            expr_toml: f.expr_toml.clone(),
        })
        .collect();
    let req = ComputeRequest::RunCombine(RunCombineRequest {
        segment_start: eval_template.start,
        segment_end: eval_template.end,
        eval_template,
        combine_config: run.combine_config,
        inputs,
    });
    let mut failure = None;
    let mut progress = |p: KernelProgress| {
        if stop.load(Ordering::Acquire) {
            return;
        }
        match store.record_study_combine_run_progress(run_id, p.done, p.total, &p.line) {
            Ok(true) => {}
            Ok(false) => stop.store(true, Ordering::Release),
            Err(e) => {
                failure = Some(e);
                stop.store(true, Ordering::Release);
            }
        }
    };
    let result = backend.execute_request_with_progress(req, stop, Some(&mut progress));
    if let Some(e) = failure {
        return Err(e);
    }
    if stop.load(Ordering::Acquire) || matches!(result, Err(ProtoError::Cancelled)) {
        return Ok(store.get_study_combine_run(run_id)?.run);
    }
    let ComputeResponse::CombineCompleted(output) = result.map_err(combine_error)? else {
        return Err(invalid("expected CombineCompleted"));
    };
    let mut report = output.report;
    report.fold_models = output.fold_models;
    if report.combo_hash.len() != 64
        || !report.combo_hash.bytes().all(|b| b.is_ascii_hexdigit())
        || report.factors.len() != factors.len()
        || report.fold_models.is_empty()
        || report.fold_models.len() != report.folds.len()
    {
        return Err(invalid("invalid combination result"));
    }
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
        store.complete_study_combine_run(run_id, &report, &snapshots, model_artifacts, Some(stop))
    });
    match saved {
        Ok(Some(run)) => Ok(run),
        Ok(None) | Err(FactorStoreError::Interrupted(_)) => {
            Ok(store.get_study_combine_run(run_id)?.run)
        }
        Err(e) => Err(e),
    }
}

pub(super) fn evaluate_accepted_lgbm_on_segment_with_backend(
    store: &FactorStore,
    study_id: i64,
    segment_seq: i32,
    backend: &mut dyn KernelBackend,
    models_dir: &Path,
    stop: Option<&AtomicBool>,
) -> Result<usize> {
    let local = AtomicBool::new(false);
    let stop = stop.unwrap_or(&local);
    let (study, models) = store.pending_lgbm_evaluations(study_id, segment_seq)?;
    if models.is_empty() || stop.load(Ordering::Acquire) {
        return Ok(0);
    }
    let eval_template = segment_template(&study, segment_seq)?;
    let mut count = 0;
    for (factor, spec) in models {
        if stop.load(Ordering::Acquire) {
            break;
        }
        let fold_models = read_models(&spec, models_dir)?;
        let inputs = spec
            .input_factors
            .into_iter()
            .map(|f| WireCombineInputFactor {
                id: f.id,
                name: f.name,
                expr_toml: f.expr_toml,
            })
            .collect();
        let req = ComputeRequest::EvalLgbm(EvalLgbmRequest {
            segment_start: eval_template.start,
            segment_end: eval_template.end,
            eval_template: eval_template.clone(),
            factor_expr_hash: factor.expr_hash,
            preprocess: spec.combine_config.preprocess,
            inputs,
            fold_models,
        });
        let result = backend.execute_request_with_progress(req, stop, None);
        if stop.load(Ordering::Acquire) {
            break;
        }
        let ComputeResponse::LgbmEvaluated(output) = result.map_err(combine_error)? else {
            return Err(invalid("expected LgbmEvaluated"));
        };
        store.save_factor_eval_in_study(
            study_id,
            Some(segment_seq),
            &factor.id.to_string(),
            &output.report,
        )?;
        count += 1;
    }
    Ok(count)
}
