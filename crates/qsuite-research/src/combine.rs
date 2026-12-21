use super::{Result, invalid, parse_stored};
use qsuite_combine::{
    FoldModelSnapshot, decode_fold_models_blob, encode_fold_models_blob, predict_on_view,
};
use qsuite_eval::{EvalConfig, EvalContext, EvalError, FactorEvalReport, NeutralizeMode};
use qsuite_factor_store::*;
use qsuite_storage::blobs::{put_blob, read_blob};
use qsuite_worker_proto::{
    ComputeRequest, ComputeResponse, EvalLgbmRequest, KernelBackend, KernelProgress, ProtoError,
    RunCombineRequest, WireCombineInputFactor,
};
use std::{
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

pub fn segment_template(study: &StudyRecord, seq: i32) -> Result<EvalConfig> {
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

fn write_models(blobs_dir: &Path, folds: &[FoldModelSnapshot]) -> Result<String> {
    let bundle = encode_fold_models_blob(folds).map_err(invalid)?;
    Ok(put_blob(blobs_dir, &bundle)?)
}

pub(super) fn archive_lgbm_factor_in_study(
    store: &FactorStore,
    study_id: i64,
    blobs_dir: &Path,
    input: CreateLgbmFactorInput<'_>,
) -> Result<(FactorRecord, i64)> {
    let sha = write_models(blobs_dir, &input.report.fold_models)?;
    store.create_lgbm_factor_in_study(
        study_id,
        CreateLgbmFactorInput {
            model_blob_sha256: &sha,
            ..input
        },
    )
}

pub fn evaluate_archived_lgbm_factor(
    spec: &LgbmFactorSpec,
    blobs_dir: &Path,
    library_path: Option<&Path>,
    context: &EvalContext,
    config: &EvalConfig,
    factor: &FactorRecord,
) -> Result<FactorEvalReport> {
    let checked = spec.checked_inputs()?;
    let models = read_models(spec, blobs_dir)?;
    let signals = predict_on_view(
        context.0,
        spec.combine_config.projection(),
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
fn read_models(spec: &LgbmFactorSpec, blobs_dir: &Path) -> Result<Vec<FoldModelSnapshot>> {
    let bytes = read_blob(blobs_dir, &spec.model_blob_sha256)?;
    decode_fold_models_blob(&bytes).map_err(|e| FactorStoreError::Storage(e.to_string()))
}

pub(super) fn execute_study_combine_run_with_backend(
    store: &FactorStore,
    run_id: i64,
    backend: &mut dyn KernelBackend,
    blobs_dir: &Path,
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
    let expected_sampling = run.combine_config.sampling();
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
    let demand_spec = qsuite_worker_proto::ComputeDemandSpec::from_request(&req, 64);
    let demand_units = req.estimated_units().max(1);
    backend.report_supply_spec("combine", demand_spec.clone(), demand_units, 1);
    let result = backend.execute_request_with_progress(req, stop, Some(&mut progress));
    backend.report_supply_spec("combine", demand_spec, 0, 0);
    if let Some(e) = failure {
        return Err(e);
    }
    if stop.load(Ordering::Acquire) || matches!(result, Err(ProtoError::Cancelled)) {
        return Ok(store.get_study_combine_run(run_id)?.run);
    }
    let ComputeResponse::CombineCompleted(output) = result.map_err(combine_error)? else {
        return Err(invalid("expected CombineCompleted"));
    };
    let report = output.report;
    let model_bytes = output
        .model_blob
        .bytes(&output.blobs)
        .map_err(combine_error)?;
    qsuite_worker_proto::verify_blob_sha256(model_bytes, &output.model_sha256)
        .map_err(combine_error)?;
    if report.combine_config.sampling() != expected_sampling
        || report
            .folds
            .iter()
            .any(|fold| fold.pool.is_some() != expected_sampling.is_some())
        || report.combo_hash.len() != 64
        || !report.combo_hash.bytes().all(|b| b.is_ascii_hexdigit())
        || report.factors.len() != factors.len()
        || output.fold_summaries.is_empty()
        || output.fold_summaries.len() != report.folds.len()
        || !output
            .fold_summaries
            .iter()
            .zip(&report.folds)
            .all(|(s, f)| {
                s.fold_index == f.fold_index
                    && s.pred_start == f.pred_start
                    && s.pred_end == f.pred_end
            })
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
    let sha = put_blob(blobs_dir, model_bytes)?;
    if !sha.eq_ignore_ascii_case(&output.model_sha256) {
        return Err(invalid("combination model CAS digest mismatch"));
    }
    let saved = store.complete_study_combine_run(run_id, &report, &snapshots, &sha, Some(stop));
    match saved {
        Ok(Some(run)) => Ok(run),
        Ok(None) | Err(FactorStoreError::Interrupted(_)) => {
            Ok(store.get_study_combine_run(run_id)?.run)
        }
        Err(e) => Err(e),
    }
}

pub fn lgbm_eval_request(
    spec: LgbmFactorSpec,
    factor_expr_hash: String,
    eval_template: EvalConfig,
    blobs_dir: &Path,
) -> Result<ComputeRequest> {
    let blobs = read_blob(blobs_dir, &spec.model_blob_sha256)?;
    let model_sha256 = spec.model_blob_sha256.to_ascii_lowercase();
    qsuite_worker_proto::verify_blob_sha256(&blobs, &model_sha256).map_err(combine_error)?;
    let model_blob = qsuite_worker_proto::BlobRef {
        offset: 0,
        len: u32::try_from(blobs.len()).map_err(invalid)?,
    };
    let inputs = spec
        .input_factors
        .into_iter()
        .map(|f| WireCombineInputFactor {
            id: f.id,
            name: f.name,
            expr_toml: f.expr_toml,
        })
        .collect();
    Ok(ComputeRequest::EvalLgbm(EvalLgbmRequest {
        segment_start: eval_template.start,
        segment_end: eval_template.end,
        eval_template,
        factor_expr_hash,
        preprocess: spec.combine_config.preprocess,
        sampling: spec.combine_config.sampling(),
        signal_ema_halflife: spec.combine_config.signal_ema_halflife,
        inputs,
        fold_count: None,
        model_sha256,
        model_blob,
        blobs,
    }))
}

pub(super) fn evaluate_accepted_lgbm_on_segment_with_backend(
    store: &FactorStore,
    study_id: i64,
    segment_seq: i32,
    backend: &mut dyn KernelBackend,
    blobs_dir: &Path,
    stop: Option<&AtomicBool>,
) -> Result<usize> {
    let mut save = |factor_id: i64,
                    _done: usize,
                    _total: usize,
                    report: &qsuite_factor_types::eval::FactorEvalReport| {
        store.save_factor_eval_in_study(
            study_id,
            Some(segment_seq),
            &factor_id.to_string(),
            report,
        )?;
        Ok(true)
    };
    evaluate_frozen_lgbm_on_segment_with_backend(
        store,
        study_id,
        segment_seq,
        None,
        backend,
        blobs_dir,
        stop,
        &mut save,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn evaluate_frozen_lgbm_on_segment_with_backend(
    store: &FactorStore,
    study_id: i64,
    segment_seq: i32,
    frozen_ids: Option<&[i64]>,
    backend: &mut dyn KernelBackend,
    blobs_dir: &Path,
    stop: Option<&AtomicBool>,
    on_model: &mut dyn FnMut(
        i64,
        usize,
        usize,
        &qsuite_factor_types::eval::FactorEvalReport,
    ) -> Result<bool>,
) -> Result<usize> {
    let local = AtomicBool::new(false);
    let stop = stop.unwrap_or(&local);
    let (study, mut lgbm_models) = store.pending_lgbm_evaluations(study_id, segment_seq)?;
    let (_, mut gru_models) = store.pending_gru_evaluations(study_id, segment_seq)?;
    if let Some(allowed) = frozen_ids {
        let allowed_set: std::collections::BTreeSet<i64> = allowed.iter().copied().collect();
        lgbm_models.retain(|(factor, _)| allowed_set.contains(&factor.id));
        gru_models.retain(|(factor, _)| allowed_set.contains(&factor.id));
    }
    let pending_len = lgbm_models.len() + gru_models.len();
    if pending_len == 0 || stop.load(Ordering::Acquire) {
        return Ok(0);
    }
    let total = frozen_ids.map_or(pending_len, <[i64]>::len);
    let already_done = total.saturating_sub(pending_len);
    let eval_template = segment_template(&study, segment_seq)?;
    let mut count = 0;
    let mut idx = 0;
    for (factor, spec) in lgbm_models {
        if stop.load(Ordering::Acquire) {
            break;
        }
        let mut cfg = eval_template.clone();
        if let Some(locked) =
            store.holdout_locked_eval_settings(study_id, factor.id, segment_seq)?
        {
            cfg.decay = locked.decay;
            cfg.truncation = locked.truncation;
            cfg.booksize = locked.booksize;
            cfg.ic_horizon = locked.ic_horizon;
        }
        let req = lgbm_eval_request(spec, factor.expr_hash, cfg, blobs_dir)?;
        let result = backend.execute_request_with_progress(req, stop, None);
        if stop.load(Ordering::Acquire) {
            break;
        }
        let ComputeResponse::LgbmEvaluated(output) = result.map_err(combine_error)? else {
            return Err(invalid("expected LgbmEvaluated"));
        };
        if !on_model(factor.id, already_done + idx + 1, total, &output.report)? {
            break;
        }
        count += 1;
        idx += 1;
    }
    for (factor, spec) in gru_models {
        if stop.load(Ordering::Acquire) {
            break;
        }
        let mut cfg = eval_template.clone();
        if let Some(locked) =
            store.holdout_locked_eval_settings(study_id, factor.id, segment_seq)?
        {
            cfg.decay = locked.decay;
            cfg.truncation = locked.truncation;
            cfg.booksize = locked.booksize;
            cfg.ic_horizon = locked.ic_horizon;
        }
        let mut blobs = Vec::new();
        let source = crate::gru::archived_source(spec, factor.expr_hash, blobs_dir, &mut blobs)
            .map_err(|e| invalid(e.to_string()))?;
        let req = ComputeRequest::EvalGru(qsuite_worker_proto::EvalGruRequest {
            eval: cfg,
            fp: Default::default(),
            task: qsuite_worker_proto::GruEvalTask::Evaluate(Box::new(source)),
            blobs,
        });
        let result = backend.execute_request_with_progress(req, stop, None);
        if stop.load(Ordering::Acquire) {
            break;
        }
        let ComputeResponse::EvalGru(out) = result.map_err(combine_error)? else {
            return Err(invalid("expected EvalGru"));
        };
        let qsuite_worker_proto::EvalGruResponse::Evaluated(report) = *out else {
            return Err(invalid("expected EvalGru Evaluated report"));
        };
        if !on_model(factor.id, already_done + idx + 1, total, &report)? {
            break;
        }
        count += 1;
        idx += 1;
    }
    Ok(count)
}
