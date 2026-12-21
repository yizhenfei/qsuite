use super::{Result, invalid, parse_stored};
use qsuite_combine::{
    FoldModelSnapshot, decode_fold_models_blob, encode_fold_models_blob, predict_on_view,
};
use qsuite_eval::{EvalConfig, EvalContext, EvalError, FactorEvalReport, NeutralizeMode};
use qsuite_factor_store::*;
use qsuite_storage::blobs::{put_blob, read_blob};
use qsuite_worker_proto::{
    BlobRef, ComputeDemandSpec, ComputeKind, ComputeRequest, ComputeResponse, EvalCombineRequest,
    FinalizeCombineRequest, KernelBackend, KernelProgress, MAX_MESSAGE_BYTES, OrderedItemSpec,
    OrderedRequestSource, PrepareCombineRequest, ProtoError, RequestStream, RunCombineRequest,
    RunCombineShardRequest, StreamDecision, WireCombineInputFactor, WireCombineShardPart,
};
use std::{
    ops::Range,
    path::Path,
    sync::atomic::{AtomicBool, Ordering},
};

const MIN_SHARD_FOLDS: usize = 8;
const FINALIZE_BLOB_BUDGET: usize = MAX_MESSAGE_BYTES - 4 * 1024 * 1024;

pub fn plan_combine_shards(
    total_folds: usize,
    seeds: usize,
    num_factors: usize,
) -> Vec<Range<usize>> {
    if total_folds < MIN_SHARD_FOLDS {
        return std::iter::once(0..total_folds).collect();
    }
    let factor_weight = num_factors.max(1).div_ceil(20);
    let effective_work = total_folds
        .saturating_mul(seeds.max(1))
        .saturating_mul(factor_weight);
    let shard_count = (effective_work / 32)
        .clamp(2, 12)
        .min(total_folds / 4)
        .max(1);
    if shard_count <= 1 {
        return std::iter::once(0..total_folds).collect();
    }
    let base = total_folds / shard_count;
    let rem = total_folds % shard_count;
    let mut ranges = Vec::with_capacity(shard_count);
    let mut start = 0usize;
    for i in 0..shard_count {
        let len = base + usize::from(i < rem);
        let end = start + len;
        ranges.push(start..end);
        start = end;
    }
    ranges
}

struct CombineSupplyClear<'a>(&'a mut dyn KernelBackend, ComputeDemandSpec);

impl Drop for CombineSupplyClear<'_> {
    fn drop(&mut self) {
        self.0.report_supply_spec("combine", self.1.clone(), 0, 0);
    }
}

struct CombineShardSource {
    segment_start: qsuite_core::TradeDate,
    segment_end: Option<qsuite_core::TradeDate>,
    eval_template: EvalConfig,
    combine_config: qsuite_combine::CombineConfig,
    inputs: Vec<WireCombineInputFactor>,
    ranges: Vec<Range<usize>>,
    total_folds: usize,
    seeds: usize,
}

impl OrderedRequestSource for CombineShardSource {
    fn len(&self) -> usize {
        self.ranges.len()
    }
    fn kind(&self) -> ComputeKind {
        ComputeKind::RunCombine
    }
    fn item_spec(&self, index: usize) -> OrderedItemSpec {
        let units = self.ranges[index]
            .len()
            .max(1)
            .saturating_mul(self.seeds.max(1));
        OrderedItemSpec {
            kind: ComputeKind::RunCombine,
            work_units: units,
            max_parallelism: units,
            requires_lightgbm: !self.combine_config.is_linear(),
            device_preference: None,
            required_gru_backend: None,
            required_target_abi: None,
        }
    }
    fn build_request(&mut self, index: usize) -> std::result::Result<ComputeRequest, ProtoError> {
        let range = self.ranges[index].clone();
        Ok(ComputeRequest::RunCombineShard(RunCombineShardRequest {
            segment_start: self.segment_start,
            segment_end: self.segment_end,
            eval_template: self.eval_template.clone(),
            combine_config: self.combine_config.clone(),
            inputs: self.inputs.clone(),
            fold_start: range.start,
            fold_end: range.end,
            total_folds: self.total_folds,
        }))
    }
}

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
    let single_req = RunCombineRequest {
        segment_start: eval_template.start,
        segment_end: eval_template.end,
        eval_template: eval_template.clone(),
        combine_config: run.combine_config.clone(),
        inputs,
    };
    let seeds_count = run
        .combine_config
        .resolved_seeds()
        .map_err(invalid)?
        .len()
        .max(1);
    let estimated_folds = single_req
        .segment_end
        .map(|end| {
            let days = ((end.as_naive_date() - single_req.segment_start.as_naive_date())
                .num_days()
                .max(0)
                * 5
                / 7) as usize;
            days.div_ceil(single_req.combine_config.retrain_every.max(1))
                .max(1)
        })
        .unwrap_or(MIN_SHARD_FOLDS);
    let mut failure = None;
    let output = if estimated_folds >= MIN_SHARD_FOLDS {
        let prep_req = ComputeRequest::PrepareCombine(PrepareCombineRequest {
            segment_start: single_req.segment_start,
            segment_end: single_req.segment_end,
            eval_template: single_req.eval_template.clone(),
            combine_config: single_req.combine_config.clone(),
            inputs: single_req.inputs.clone(),
        });
        let prep_result = backend.execute_request_with_progress(prep_req, stop, None);
        if stop.load(Ordering::Acquire) || matches!(prep_result, Err(ProtoError::Cancelled)) {
            return Ok(store.get_study_combine_run(run_id)?.run);
        }
        let ComputeResponse::CombinePrepared(prepared) = prep_result.map_err(combine_error)? else {
            return Err(invalid("expected CombinePrepared"));
        };
        let shard_ranges =
            plan_combine_shards(prepared.total_folds, seeds_count, single_req.inputs.len());
        if shard_ranges.len() <= 1 {
            let req = ComputeRequest::RunCombine(single_req);
            let demand_spec = ComputeDemandSpec::from_request(&req, 64);
            let demand_units = req.estimated_units().max(1);
            backend.report_supply_spec("combine", demand_spec.clone(), demand_units, 1);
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
            *output
        } else {
            let total_folds = prepared.total_folds;
            let total_units = total_folds.max(1).saturating_mul(seeds_count);
            let demand_spec = ComputeDemandSpec::for_kind(ComputeKind::RunCombine);
            let init_line = format!(
                "已按 {} 个折分片并发派发（共 {total_folds} 折，{} 种子）...\n",
                shard_ranges.len(),
                seeds_count
            );
            match store.record_study_combine_run_progress(run_id, 0, total_folds, &init_line) {
                Ok(true) => {}
                Ok(false) => {
                    stop.store(true, Ordering::Release);
                    return Ok(store.get_study_combine_run(run_id)?.run);
                }
                Err(e) => return Err(e),
            }
            let mut source = CombineShardSource {
                segment_start: single_req.segment_start,
                segment_end: single_req.segment_end,
                eval_template: single_req.eval_template.clone(),
                combine_config: single_req.combine_config.clone(),
                inputs: single_req.inputs.clone(),
                ranges: shard_ranges.clone(),
                total_folds,
                seeds: seeds_count,
            };
            let mut per_shard_done = vec![0usize; shard_ranges.len()];
            let mut last_global_done = 0usize;
            let mut on_shard_progress = |shard_idx: usize, p: KernelProgress| {
                if stop.load(Ordering::Acquire) {
                    return;
                }
                if shard_idx < per_shard_done.len() {
                    per_shard_done[shard_idx] = per_shard_done[shard_idx].max(p.done);
                }
                let global_done = per_shard_done.iter().sum::<usize>().min(total_folds);
                last_global_done = last_global_done.max(global_done);
                let line = if p.line.is_empty() {
                    String::new()
                } else {
                    format!("[分片 {}/{}] {}", shard_idx + 1, shard_ranges.len(), p.line)
                };
                match store.record_study_combine_run_progress(
                    run_id,
                    last_global_done,
                    total_folds,
                    &line,
                ) {
                    Ok(true) => {}
                    Ok(false) => stop.store(true, Ordering::Release),
                    Err(e) => {
                        failure = Some(e);
                        stop.store(true, Ordering::Release);
                    }
                }
            };
            let mut finalize_factors = None;
            let mut finalize_parts = Vec::with_capacity(shard_ranges.len());
            let mut finalize_blobs = Vec::new();
            let mut on_chunk = |_b: &mut dyn KernelBackend,
                                range: Range<usize>,
                                res: std::result::Result<ComputeResponse, ProtoError>|
             -> std::result::Result<StreamDecision, ProtoError> {
                let out = res?;
                let ComputeResponse::CombineShardCompleted(shard) = out else {
                    return Err(ProtoError::Invalid("expected CombineShardCompleted"));
                };
                let expected = &shard_ranges[range.start];
                if shard.fold_start != expected.start || shard.fold_end != expected.end {
                    return Err(ProtoError::Invalid("combine shard range mismatch"));
                }
                let model_bytes = shard.model_blob.bytes(&shard.blobs)?;
                qsuite_worker_proto::verify_blob_sha256(model_bytes, &shard.model_sha256)?;
                let signal_bytes = shard.signal_blob.bytes(&shard.blobs)?;
                qsuite_worker_proto::verify_blob_sha256(signal_bytes, &shard.signal_sha256)?;
                let next_total = finalize_blobs
                    .len()
                    .checked_add(model_bytes.len())
                    .and_then(|n| n.checked_add(signal_bytes.len()))
                    .ok_or(ProtoError::TooLarge)?;
                if next_total > FINALIZE_BLOB_BUDGET {
                    return Err(ProtoError::TooLarge);
                }
                let model_offset =
                    u32::try_from(finalize_blobs.len()).map_err(|_| ProtoError::TooLarge)?;
                let model_len =
                    u32::try_from(model_bytes.len()).map_err(|_| ProtoError::TooLarge)?;
                finalize_blobs.extend_from_slice(model_bytes);
                let signal_offset =
                    u32::try_from(finalize_blobs.len()).map_err(|_| ProtoError::TooLarge)?;
                let signal_len =
                    u32::try_from(signal_bytes.len()).map_err(|_| ProtoError::TooLarge)?;
                finalize_blobs.extend_from_slice(signal_bytes);
                if finalize_factors.is_none() {
                    finalize_factors = Some(shard.factors);
                }
                finalize_parts.push(WireCombineShardPart {
                    fold_start: shard.fold_start,
                    fold_end: shard.fold_end,
                    oos_row_start: shard.oos_row_start,
                    oos_row_end: shard.oos_row_end,
                    securities_count: shard.securities_count,
                    folds: shard.folds,
                    fold_summaries: shard.fold_summaries,
                    per_fold_gain: shard.per_fold_gain,
                    per_fold_split: shard.per_fold_split,
                    model_sha256: shard.model_sha256,
                    model_blob: BlobRef {
                        offset: model_offset,
                        len: model_len,
                    },
                    signal_sha256: shard.signal_sha256,
                    signal_blob: BlobRef {
                        offset: signal_offset,
                        len: signal_len,
                    },
                });
                Ok(StreamDecision::Continue)
            };
            backend.report_supply_spec("combine", demand_spec.clone(), total_units, total_units);
            let stream_result = {
                let _clear = CombineSupplyClear(backend, demand_spec.clone());
                _clear.0.execute_request_stream(
                    RequestStream::Ordered {
                        source: &mut source,
                        on_progress: Some(&mut on_shard_progress),
                    },
                    stop,
                    &mut on_chunk,
                )
            };
            if let Some(e) = failure {
                return Err(e);
            }
            if stop.load(Ordering::Acquire) || matches!(stream_result, Err(ProtoError::Cancelled)) {
                return Ok(store.get_study_combine_run(run_id)?.run);
            }
            stream_result.map_err(combine_error)?;
            let fin_req = ComputeRequest::FinalizeCombine(FinalizeCombineRequest {
                segment_start: single_req.segment_start,
                segment_end: single_req.segment_end,
                eval_template: single_req.eval_template,
                combine_config: single_req.combine_config,
                inputs: single_req.inputs,
                factors: finalize_factors
                    .ok_or_else(|| invalid("missing finalized combine factors"))?,
                shards: finalize_parts,
                blobs: finalize_blobs,
            });
            let fin_res = backend.execute_request_with_progress(fin_req, stop, None);
            if stop.load(Ordering::Acquire) || matches!(fin_res, Err(ProtoError::Cancelled)) {
                return Ok(store.get_study_combine_run(run_id)?.run);
            }
            let ComputeResponse::CombineCompleted(output) = fin_res.map_err(combine_error)? else {
                return Err(invalid("expected CombineCompleted"));
            };
            *output
        }
    } else {
        let req = ComputeRequest::RunCombine(single_req);
        let demand_spec = ComputeDemandSpec::from_request(&req, 64);
        let demand_units = req.estimated_units().max(1);
        backend.report_supply_spec("combine", demand_spec.clone(), demand_units, 1);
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
        *output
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
    Ok(ComputeRequest::EvalCombine(EvalCombineRequest {
        segment_start: eval_template.start,
        segment_end: eval_template.end,
        eval_template,
        factor_expr_hash,
        model_kind: spec.combine_config.model_kind(),
        preprocess: spec.combine_config.effective_preprocess(),
        sampling: spec.combine_config.sampling(),
        signal_ema_halflife: spec.combine_config.signal_ema_halflife,
        winsor_clip_sigma: spec.combine_config.effective_winsor_clip_sigma(),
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
        let ComputeResponse::CombineEvaluated(output) = result.map_err(combine_error)? else {
            return Err(invalid("expected CombineEvaluated"));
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
