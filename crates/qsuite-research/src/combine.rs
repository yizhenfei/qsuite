use super::{Result, invalid, parse_stored};
use qsuite_combine::{
    FoldModelSnapshot, decode_fold_models_blob, encode_fold_models_blob,
    predict_on_view_with_progress,
};
use qsuite_eval::{EvalConfig, EvalContext, EvalError, FactorEvalReport, NeutralizeMode};
use qsuite_factor_service::*;
use qsuite_storage::blobs::{put_blob, read_blob};
use qsuite_worker_proto::{
    Cne5Attachment, ComputeDemandSpec, ComputeKind, ComputeRequest, ComputeResponse,
    EvalCombineRequest, FinalizeCombineRequest, KernelBackend, KernelProgress, MAX_MESSAGE_BYTES,
    OrderedItemSpec, OrderedRequestSource, PrepareCombineRequest, ProtoError, RequestStream,
    RunCombineRequest, RunCombineShardRequest, StreamDecision, WireCombineInputFactor,
    WireCombineShardPart, WireFactorSetSlice,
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
    extra_inputs: Vec<WireCombineInputFactor>,
    factor_set_slices: Vec<WireFactorSetSlice>,
    fold_index_offset: usize,
    all_ranges: Vec<Range<usize>>,
    pending_indices: Vec<usize>,
    total_folds: usize,
    seeds: usize,
}

impl OrderedRequestSource for CombineShardSource {
    fn len(&self) -> usize {
        self.pending_indices.len()
    }
    fn kind(&self) -> ComputeKind {
        ComputeKind::RunCombine
    }
    fn deliver_out_of_order(&self) -> bool {
        true
    }
    fn item_spec(&self, index: usize) -> OrderedItemSpec {
        let orig_idx = self.pending_indices[index];
        let units = self.all_ranges[orig_idx]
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
        let orig_idx = self.pending_indices[index];
        let range = self.all_ranges[orig_idx].clone();
        Ok(ComputeRequest::RunCombineShard(RunCombineShardRequest {
            segment_start: self.segment_start,
            segment_end: self.segment_end,
            eval_template: self.eval_template.clone(),
            combine_config: self.combine_config.clone(),
            inputs: self.inputs.clone(),
            extra_inputs: self.extra_inputs.clone(),
            factor_set_slices: self.factor_set_slices.clone(),
            fold_index_offset: self.fold_index_offset,
            fold_start: range.start,
            fold_end: range.end,
            total_folds: self.total_folds,
        }))
    }
}

fn eval_error(error: EvalError) -> FactorServiceError {
    match error {
        EvalError::InvalidConfig(message) => invalid(message),
        EvalError::Factor(e) => FactorServiceError::Factor(e),
        EvalError::DataError(message) => FactorServiceError::Storage(message),
    }
}

fn combine_error(error: ProtoError) -> FactorServiceError {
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
    cfg.fee_bps = qsuite_eval::normalize_fee_bps(study.fee_bps);
    Ok(cfg)
}

fn write_models(blobs_dir: &Path, folds: &[FoldModelSnapshot]) -> Result<String> {
    let bundle = encode_fold_models_blob(folds).map_err(invalid)?;
    Ok(put_blob(blobs_dir, &bundle)?)
}

pub(super) fn prepare_cne5_archive(
    study_id: i64,
    segment_seq: i32,
    report: &FactorEvalReport,
    attachment: Option<&Cne5Attachment>,
    warning: Option<&str>,
    blobs: &[u8],
    blobs_dir: &Path,
) -> Result<Option<Cne5Archive>> {
    let Some(attachment) = attachment else {
        if let Some(warning) = warning {
            tracing::warn!(
                study_id,
                segment_seq,
                warning,
                "CNE5 diagnostic unavailable"
            );
        }
        return Ok(None);
    };
    let out = attachment.unpack(blobs).map_err(combine_error)?;
    let daily_blob_sha256 = put_blob(blobs_dir, &out.blobs)?;
    Ok(Some(Cne5Archive {
        study_id,
        segment_seq,
        start_date: out.start_date,
        end_date: out.end_date,
        data_latest_date: report.config.data_latest_date,
        // The stored source pins any index scope. The archive records the parent study.
        universe: report
            .config
            .universe
            .split_once('&')
            .map_or(report.config.universe.as_str(), |(parent, _)| parent)
            .to_owned(),
        ret_kind: qsuite_core::cne5::Cne5ReturnKind::O2o,
        eval_config_hash: out.eval_config_hash,
        cne5_spec_hash: out.cne5_spec_hash,
        summary: out.summary,
        daily_blob_sha256,
    }))
}

pub(super) fn archive_lgbm_factor_in_study(
    store: &FactorService,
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
    spec.require_verified_inputs()?;
    if let Some(feature) = &spec.combine_config.feature_neutralize {
        feature
            .validate_universe(&config.universe.to_string())
            .map_err(invalid)?;
    }
    if let Some(pn) = &spec.combine_config.post_neutralize {
        pn.validate_for_universe(&config.universe)
            .map_err(invalid)?;
    }
    let mut checked = spec.checked_inputs()?;
    let seen_ids: std::collections::BTreeSet<i64> =
        spec.input_factors.iter().filter_map(|f| f.id).collect();
    for (snap, c) in spec.extra_factors.iter().zip(spec.checked_extra_inputs()?) {
        if snap.id.is_none_or(|id| !seen_ids.contains(&id)) {
            checked.push(c);
        }
    }
    let models = read_models(spec, blobs_dir)?;
    let ts_cols = spec.ts_zscore_col_indices();
    let projection = qsuite_combine::Projection {
        preprocess: spec.combine_config.effective_preprocess(),
        sampling: spec.combine_config.sampling(),
        signal_ema_halflife: spec.combine_config.signal_ema_halflife,
        post_neutralize: spec.combine_config.post_neutralize.clone(),
        feature_neutralize: spec.combine_config.feature_neutralize.clone(),
        winsor_clip_sigma: spec.combine_config.effective_winsor_clip_sigma(),
        ts_norm_window: (!ts_cols.is_empty())
            .then(|| spec.combine_config.resolved_ts_norm_window()),
        ts_zscore_col_indices: ts_cols,
    };
    let signals = predict_on_view_with_progress(
        context.0,
        projection,
        &checked,
        &models,
        library_path,
        None,
        || false,
        None,
    )
    .map_err(|e| FactorServiceError::Storage(e.to_string()))?;
    let values = qsuite_combine::signal_matrix(context, signals);
    let mut report = context
        .evaluate_signal_matrix(&values, &factor.expr_hash, spec.warmup_days(), config)
        .map_err(eval_error)?;
    context
        .record_scope_coverage(&mut report, &values, spec.combine_config.sampling())
        .map_err(eval_error)?;
    Ok(report)
}
fn read_models(spec: &LgbmFactorSpec, blobs_dir: &Path) -> Result<Vec<FoldModelSnapshot>> {
    let bytes = read_blob(blobs_dir, &spec.model_blob_sha256)?;
    decode_fold_models_blob(&bytes).map_err(|e| FactorServiceError::Storage(e.to_string()))
}

pub(super) fn execute_study_combine_run_with_backend(
    store: &FactorService,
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
    // The scheduler owns first binding, including publication backoff,
    // epoch checks and reuse of an already pinned recovery checkpoint.
    backend.bind_market_snapshot(stop).map_err(combine_error)?;
    let CombineExecution {
        study,
        factors,
        slices,
        reuse,
    } = store.combine_execution(&run)?;
    let eval_template = segment_template(&study, run.segment_seq)?;
    if let Some(id) = reuse {
        let detail = store.get_factor_detail_in_study(Some(study.id), &id.to_string())?;
        let spec = detail
            .lgbm_spec
            .ok_or_else(|| invalid("missing archived combine specification"))?;
        let fee = eval_template.fee_bps;
        let mut request = if spec.has_non_expr_inputs() {
            meta_combine_eval_request(
                store,
                id,
                study.id,
                run.segment_seq,
                &detail.factor.expr_hash,
                eval_template,
                blobs_dir,
            )?
        } else {
            lgbm_eval_request(spec, detail.factor.expr_hash, eval_template, blobs_dir)?
        };
        if let ComputeRequest::EvalCombine(req) = &mut request {
            req.diagnose_cne5 = true;
        }
        let result = backend.execute_request_with_progress(request, stop, None);
        if stop.load(Ordering::Acquire) || matches!(result, Err(ProtoError::Cancelled)) {
            return Ok(store.get_study_combine_run(run_id)?.run);
        }
        let ComputeResponse::CombineEvaluated(output) = result.map_err(combine_error)? else {
            return Err(invalid("expected CombineEvaluated"));
        };
        qsuite_worker_proto::gate::verify_eval_report_fee_bps(&output.report, fee)
            .map_err(combine_error)?;
        let cne5 = prepare_cne5_archive(
            run.study_id,
            run.segment_seq,
            &output.report,
            output.cne5.as_deref(),
            output.cne5_warning.as_deref(),
            &output.blobs,
            blobs_dir,
        )?;
        return match store.complete_combine_reevaluation(
            run_id,
            id,
            &output.report,
            cne5.as_ref(),
            Some(stop),
        ) {
            Ok(Some(done)) => Ok(done),
            Ok(None) | Err(FactorServiceError::Interrupted(_)) => {
                Ok(store.get_study_combine_run(run_id)?.run)
            }
            Err(e) => Err(e),
        };
    }
    let extra_factors = store.study_combine_extra_inputs(&run)?;
    let factor_set_slices = slices
        .into_iter()
        .map(|s| {
            Ok(WireFactorSetSlice {
                slice_seq: s.slice_seq,
                effective_date: parse_stored(s.effective_date)?,
                factor_ids: s.factor_ids,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let to_wire = |f: &FactorRecord| {
        Ok::<_, FactorServiceError>(WireCombineInputFactor {
            id: Some(f.id),
            name: f.name.clone().unwrap_or_else(|| format!("#{}", f.id)),
            expr_toml: f.expr_toml.clone().ok_or_else(|| {
                FactorServiceError::InvalidInput(format!("factor #{} missing expr_toml", f.id))
            })?,
        })
    };
    let has_non_expr_legs = factors.iter().any(|f| f.kind != FactorKind::Expr);
    let (inputs, leg_sources, req_blobs) = if has_non_expr_legs {
        let mut builder = qsuite_worker_proto::BlobAttachmentBuilder::new();
        let mut legs = Vec::with_capacity(factors.len());
        for f in &factors {
            let source_spec =
                store.get_factor_source_spec_for_study_segment(f.id, study.id, run.segment_seq)?;
            let source =
                qsuite_worker_proto::pack_wire_factor_source(source_spec, blobs_dir, &mut builder)
                    .map_err(combine_error)?;
            let warmup_days = match f.kind {
                FactorKind::Expr => f
                    .expr_toml
                    .as_deref()
                    .and_then(|s| qsuite_factor::FactorSpec::parse_toml(s).ok())
                    .and_then(|spec| qsuite_factor::check_factor(&spec).ok())
                    .map_or(0, |c| c.warmup_days),
                FactorKind::Lgbm | FactorKind::Linear => store
                    .get_factor_detail_in_study(Some(study.id), &f.id.to_string())
                    .ok()
                    .and_then(|d| d.lgbm_spec)
                    .map_or(0, |s| s.warmup_days()),
                FactorKind::Gru => store
                    .get_factor_detail_in_study(Some(study.id), &f.id.to_string())
                    .ok()
                    .and_then(|d| d.gru_spec)
                    .map_or(0, |s| {
                        s.extra_factors
                            .iter()
                            .map(|e| e.warmup_days)
                            .max()
                            .unwrap_or(0)
                            .max(s.gru_config.seq_len.saturating_sub(1))
                    }),
            };
            legs.push(qsuite_worker_proto::WireCombineLeg {
                factor_id: f.id,
                name: f.name.clone().unwrap_or_else(|| format!("#{}", f.id)),
                expr_hash: f.expr_hash.clone(),
                warmup_days,
                source,
            });
        }
        (Vec::new(), legs, builder.into_bytes())
    } else {
        (
            factors.iter().map(to_wire).collect::<Result<_>>()?,
            Vec::new(),
            Vec::new(),
        )
    };
    let extra_inputs = extra_factors.iter().map(to_wire).collect::<Result<_>>()?;
    let expected_sampling = run.combine_config.sampling();
    let single_req = RunCombineRequest {
        segment_start: eval_template.start,
        segment_end: eval_template.end,
        eval_template: eval_template.clone(),
        combine_config: run.combine_config.clone(),
        inputs,
        extra_inputs,
        factor_set_slices,
        fold_index_offset: 0,
        leg_sources,
        blobs: req_blobs,
    };
    let seeds_count = run
        .combine_config
        .resolved_seeds()
        .map_err(invalid)?
        .len()
        .max(1);
    let estimated_folds =
        if single_req.combine_config.is_fixed_weights() || !single_req.leg_sources.is_empty() {
            1
        } else {
            single_req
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
                .unwrap_or(MIN_SHARD_FOLDS)
        };
    let mut failure = None;
    let output = if estimated_folds >= MIN_SHARD_FOLDS {
        let prep_req = ComputeRequest::PrepareCombine(PrepareCombineRequest {
            segment_start: single_req.segment_start,
            segment_end: single_req.segment_end,
            eval_template: single_req.eval_template.clone(),
            combine_config: single_req.combine_config.clone(),
            inputs: single_req.inputs.clone(),
            extra_inputs: single_req.extra_inputs.clone(),
            factor_set_slices: single_req.factor_set_slices.clone(),
            fold_index_offset: single_req.fold_index_offset,
            leg_sources: Vec::new(),
            blobs: Vec::new(),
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
            let shard_count = shard_ranges.len();
            let total_units = total_folds.max(1).saturating_mul(seeds_count);
            let mut demand_spec = ComputeDemandSpec::for_kind(ComputeKind::RunCombine);
            if single_req.combine_config.feature_neutralize.is_some() {
                demand_spec.requires_lightgbm = !single_req.combine_config.is_linear();
            }
            let ckpt_state = store.load_shard_checkpoint(run_id)?;
            let run_epoch = ckpt_state.as_ref().map(|s| s.run_epoch);
            let snapshot_ref = ckpt_state.as_ref().and_then(|s| s.snapshot_ref.as_deref());
            let plan_hash = crate::shard_checkpoint::compute_combine_plan_hash(
                single_req.segment_start,
                single_req.segment_end,
                &single_req.eval_template,
                &single_req.combine_config,
                &single_req.inputs,
                &single_req.extra_inputs,
                &single_req.factor_set_slices,
                single_req.fold_index_offset,
                prepared.resolved_start,
                prepared.resolved_end,
                total_folds,
                &shard_ranges,
                snapshot_ref,
            )?;
            let (mut shard_ckpt, ckpt_dirty) =
                crate::shard_checkpoint::CombineShardCheckpoint::restore(
                    ckpt_state.as_ref().and_then(|s| s.payload.as_ref()),
                    &plan_hash,
                    total_folds,
                    &shard_ranges,
                    blobs_dir,
                );
            if ckpt_dirty && let Some(epoch) = run_epoch {
                let value = if shard_ckpt.completed.is_empty() {
                    None
                } else {
                    Some(serde_json::to_value(&shard_ckpt)?)
                };
                let _ = store.save_shard_checkpoint(run_id, epoch, value.as_ref())?;
            }
            let pending_indices: Vec<usize> = (0..shard_count)
                .filter(|idx| !shard_ckpt.completed.contains_key(idx))
                .collect();
            let restored_shards = shard_ckpt.completed.len();
            let mut per_shard_done = vec![0usize; shard_count];
            for &idx in shard_ckpt.completed.keys() {
                per_shard_done[idx] = shard_ranges[idx].len();
            }
            let restored_folds = per_shard_done.iter().sum::<usize>().min(total_folds);
            let remaining_units =
                total_units.saturating_sub(restored_folds.saturating_mul(seeds_count));
            let init_line = if restored_shards > 0 {
                format!(
                    "已从断点恢复 {restored_shards}/{shard_count} 分片（{restored_folds}/{total_folds} 折），继续派发剩余 {} 分片...\n",
                    pending_indices.len()
                )
            } else {
                format!(
                    "已按 {shard_count} 个折分片并发派发（共 {total_folds} 折，{seeds_count} 种子）...\n"
                )
            };
            match store.record_study_combine_run_progress(
                run_id,
                restored_folds,
                total_folds,
                &init_line,
            ) {
                Ok(true) => {}
                Ok(false) => {
                    stop.store(true, Ordering::Release);
                    return Ok(store.get_study_combine_run(run_id)?.run);
                }
                Err(e) => return Err(e),
            }
            if !pending_indices.is_empty() {
                let forecast = pending_indices.iter().fold(
                    qsuite_worker_proto::FeatureDemand::default(),
                    |sum, &idx| {
                        let days = shard_ranges[idx]
                            .len()
                            .saturating_mul(single_req.combine_config.retrain_every)
                            .min(prepared.obs_days);
                        sum.merge(
                            single_req
                                .feature_demand(days as u64, prepared.securities_count as u64),
                        )
                    },
                );
                forecast.apply(&mut demand_spec, remaining_units);
                let mut source = CombineShardSource {
                    segment_start: single_req.segment_start,
                    segment_end: single_req.segment_end,
                    eval_template: single_req.eval_template.clone(),
                    combine_config: single_req.combine_config.clone(),
                    inputs: single_req.inputs.clone(),
                    extra_inputs: single_req.extra_inputs.clone(),
                    factor_set_slices: single_req.factor_set_slices.clone(),
                    fold_index_offset: single_req.fold_index_offset,
                    all_ranges: shard_ranges.clone(),
                    pending_indices: pending_indices.clone(),
                    total_folds,
                    seeds: seeds_count,
                };
                let mut last_global_done = restored_folds;
                let mut on_shard_progress = |stream_idx: usize, p: KernelProgress| {
                    if stop.load(Ordering::Acquire) {
                        return;
                    }
                    let orig_idx = pending_indices
                        .get(stream_idx)
                        .copied()
                        .unwrap_or(stream_idx);
                    if orig_idx < per_shard_done.len() {
                        per_shard_done[orig_idx] = per_shard_done[orig_idx].max(p.done);
                    }
                    let global_done = per_shard_done.iter().sum::<usize>().min(total_folds);
                    last_global_done = last_global_done.max(global_done);
                    let line = if p.line.is_empty() {
                        String::new()
                    } else {
                        format!("[分片 {}/{}] {}", orig_idx + 1, shard_count, p.line)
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
                let mut chunk_failure: Option<FactorServiceError> = None;
                let mut on_chunk =
                    |_b: &mut dyn KernelBackend,
                     range: Range<usize>,
                     res: std::result::Result<ComputeResponse, ProtoError>|
                     -> std::result::Result<StreamDecision, ProtoError> {
                        let out = res?;
                        let ComputeResponse::CombineShardCompleted(shard) = out else {
                            return Err(ProtoError::Invalid("expected CombineShardCompleted"));
                        };
                        let orig_idx = pending_indices[range.start];
                        let expected = &shard_ranges[orig_idx];
                        if shard.fold_start != expected.start || shard.fold_end != expected.end {
                            return Err(ProtoError::Invalid("combine shard range mismatch"));
                        }
                        let model_bytes = shard.model_blob.bytes(&shard.blobs)?;
                        let signal_bytes = shard.signal_blob.bytes(&shard.blobs)?;
                        if model_bytes.len().saturating_add(signal_bytes.len())
                            > FINALIZE_BLOB_BUDGET
                        {
                            return Err(ProtoError::TooLarge);
                        }
                        crate::shard_checkpoint::persist_shard_blobs(
                            blobs_dir,
                            model_bytes,
                            &shard.model_sha256,
                            signal_bytes,
                            &shard.signal_sha256,
                        )?;
                        if shard_ckpt.factors.is_none() {
                            shard_ckpt.factors = Some(shard.factors);
                        }
                        if shard_ckpt.extra_factors.is_none() {
                            shard_ckpt.extra_factors = Some(shard.extra_factors);
                        }
                        shard_ckpt.completed.insert(
                            orig_idx,
                            crate::shard_checkpoint::SavedCombineShard {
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
                                signal_sha256: shard.signal_sha256,
                            },
                        );
                        if let Some(epoch) = run_epoch {
                            let val = serde_json::to_value(&shard_ckpt).map_err(|e| {
                                ProtoError::Storage(format!(
                                    "serialize combine shard checkpoint: {e}"
                                ))
                            })?;
                            match store.save_shard_checkpoint(run_id, epoch, Some(&val)) {
                                Ok(true) => {}
                                Ok(false) => {
                                    stop.store(true, Ordering::Release);
                                    return Ok(StreamDecision::Stop);
                                }
                                Err(e) => {
                                    chunk_failure = Some(e);
                                    stop.store(true, Ordering::Release);
                                    return Ok(StreamDecision::Stop);
                                }
                            }
                        }
                        Ok(StreamDecision::Continue)
                    };
                backend.report_supply_spec(
                    "combine",
                    demand_spec.clone(),
                    remaining_units,
                    remaining_units.max(pending_indices.len()),
                );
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
                if let Some(e) = failure.or(chunk_failure) {
                    return Err(e);
                }
                if stop.load(Ordering::Acquire)
                    || matches!(stream_result, Err(ProtoError::Cancelled))
                {
                    return Ok(store.get_study_combine_run(run_id)?.run);
                }
                stream_result.map_err(combine_error)?;
            }
            let mut ordered_shards = Vec::with_capacity(shard_count);
            for idx in 0..shard_count {
                let s = shard_ckpt
                    .completed
                    .get(&idx)
                    .ok_or_else(|| invalid("missing completed combine shard"))?;
                ordered_shards.push(s);
            }
            let pairs: Vec<(&str, &str)> = ordered_shards
                .iter()
                .map(|s| (s.model_sha256.as_str(), s.signal_sha256.as_str()))
                .collect();
            let (refs, finalize_blobs) = crate::shard_checkpoint::pack_cas_shard_blobs(
                blobs_dir,
                FINALIZE_BLOB_BUDGET,
                &pairs,
            )
            .map_err(combine_error)?;
            let finalize_parts: Vec<WireCombineShardPart> = ordered_shards
                .into_iter()
                .zip(refs)
                .map(|(s, (model_blob, signal_blob))| WireCombineShardPart {
                    fold_start: s.fold_start,
                    fold_end: s.fold_end,
                    oos_row_start: s.oos_row_start,
                    oos_row_end: s.oos_row_end,
                    securities_count: s.securities_count,
                    folds: s.folds.clone(),
                    fold_summaries: s.fold_summaries.clone(),
                    per_fold_gain: s.per_fold_gain.clone(),
                    per_fold_split: s.per_fold_split.clone(),
                    model_sha256: s.model_sha256.clone(),
                    model_blob,
                    signal_sha256: s.signal_sha256.clone(),
                    signal_blob,
                })
                .collect();
            let fin_req = ComputeRequest::FinalizeCombine(FinalizeCombineRequest {
                segment_start: single_req.segment_start,
                segment_end: single_req.segment_end,
                eval_template: single_req.eval_template,
                combine_config: single_req.combine_config,
                inputs: single_req.inputs,
                extra_inputs: single_req.extra_inputs,
                factor_set_slices: single_req.factor_set_slices,
                factors: shard_ckpt
                    .factors
                    .ok_or_else(|| invalid("missing finalized combine factors"))?,
                extra_factors: shard_ckpt.extra_factors.unwrap_or_default(),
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
    qsuite_worker_proto::gate::verify_eval_report_fee_bps(&report.eval, eval_template.fee_bps)
        .map_err(combine_error)?;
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
        || report.extra_factors.len() != extra_factors.len()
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
    let snapshots = archive_inputs(
        &report.factors,
        &factors,
        run.combine_config.is_fixed_weights(),
    )?;
    let extra_snapshots = archive_inputs(&report.extra_factors, &extra_factors, false)?;
    let sha = put_blob(blobs_dir, model_bytes)?;
    if !sha.eq_ignore_ascii_case(&output.model_sha256) {
        return Err(invalid("combination model CAS digest mismatch"));
    }
    let cne5 = prepare_cne5_archive(
        run.study_id,
        run.segment_seq,
        &report.eval,
        output.cne5.as_deref(),
        output.cne5_warning.as_deref(),
        &output.blobs,
        blobs_dir,
    )?;
    let saved = store.complete_study_combine_run_with_cne5(
        run_id,
        &report,
        &snapshots,
        &extra_snapshots,
        &sha,
        cne5.as_ref(),
        Some(stop),
    );
    match saved {
        Ok(Some(run)) => Ok(run),
        Ok(None) | Err(FactorServiceError::Interrupted(_)) => {
            Ok(store.get_study_combine_run(run_id)?.run)
        }
        Err(e) => Err(e),
    }
}

// Report metadata is in feature order, which can differ from request
// order when an extra marks a primary column. Use only the input records
// captured for this execution, never a fresh lookup by name or position.
fn archive_inputs(
    metadata: &[qsuite_factor_types::combine::CombineFactorMeta],
    inputs: &[FactorRecord],
    allow_non_expr: bool,
) -> Result<Vec<LgbmInputFactorSnapshot>> {
    let mut records: std::collections::BTreeMap<_, _> = inputs.iter().map(|f| (f.id, f)).collect();
    if records.len() != inputs.len() || metadata.len() != inputs.len() {
        return Err(invalid("missing or ambiguous combination inputs"));
    }
    metadata
        .iter()
        .map(|meta| {
            let f = meta
                .id
                .and_then(|id| records.remove(&id))
                .filter(|f| meta.expr_hash == f.expr_hash)
                .ok_or_else(|| {
                    invalid(
                        "combination feature ID or expression does not match its training input",
                    )
                })?;
            let expr_toml = if f.kind == FactorKind::Expr || !allow_non_expr {
                f.expr_toml
                    .clone()
                    .ok_or_else(|| invalid(format!("factor #{} missing expr_toml", f.id)))?
            } else {
                String::new()
            };
            Ok(LgbmInputFactorSnapshot {
                id: meta.id,
                name: meta.name.clone(),
                expr_hash: meta.expr_hash.clone(),
                warmup_days: meta.warmup_days,
                expr_toml,
            })
        })
        .collect()
}

fn meta_combine_eval_request(
    store: &FactorService,
    factor_id: i64,
    study_id: i64,
    segment_seq: i32,
    factor_expr_hash: &str,
    eval_template: EvalConfig,
    blobs_dir: &Path,
) -> Result<ComputeRequest> {
    let source_spec =
        store.get_factor_source_spec_for_study_segment(factor_id, study_id, segment_seq)?;
    let mut builder = qsuite_worker_proto::BlobAttachmentBuilder::new();
    let source = qsuite_worker_proto::pack_wire_factor_source(source_spec, blobs_dir, &mut builder)
        .map_err(combine_error)?;
    let qsuite_worker_proto::WireFactorSource::Combine {
        model_kind,
        preprocess,
        sampling,
        signal_ema_halflife,
        post_neutralize,
        feature_neutralize,
        winsor_clip_sigma,
        leg_sources,
        model_sha256,
        model_blob,
        ..
    } = source
    else {
        return Err(invalid("expected Combine source for meta-combine eval"));
    };
    Ok(ComputeRequest::EvalCombine(EvalCombineRequest {
        diagnose_cne5: false,
        scope_parent: None,
        segment_start: eval_template.start,
        segment_end: eval_template.end,
        eval_template,
        factor_expr_hash: factor_expr_hash.to_owned(),
        model_kind,
        preprocess,
        sampling,
        signal_ema_halflife,
        post_neutralize,
        feature_neutralize,
        winsor_clip_sigma,
        ts_norm_window: None,
        ts_zscore_col_indices: Vec::new(),
        inputs: Vec::new(),
        extra_inputs: Vec::new(),
        leg_sources,
        fold_count: None,
        model_sha256,
        model_blob,
        blobs: builder.into_bytes(),
    }))
}

fn scope_parent(spec: &LgbmFactorSpec) -> Result<Option<(qsuite_core::SecurityId, i32)>> {
    spec.combine_config
        .scope_universe
        .as_ref()
        .map(|_| {
            Ok((
                parse_stored(spec.train_benchmark.clone())?,
                spec.train_min_list_days,
            ))
        })
        .transpose()
}

pub fn lgbm_eval_request(
    spec: LgbmFactorSpec,
    factor_expr_hash: String,
    eval_template: EvalConfig,
    blobs_dir: &Path,
) -> Result<ComputeRequest> {
    spec.require_verified_inputs()?;
    let ts_zscore_col_indices = spec.ts_zscore_col_indices();
    let parent = scope_parent(&spec)?;
    lgbm_eval_request_for_model(
        parent,
        spec.input_factors,
        spec.extra_factors,
        spec.model_blob_sha256,
        spec.combine_config,
        ts_zscore_col_indices,
        factor_expr_hash,
        eval_template,
        blobs_dir,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "builds EvalCombineRequest from either base LgbmFactorSpec or SegmentCombineModelRecord"
)]
pub fn lgbm_eval_request_for_model(
    scope_parent: Option<(qsuite_core::SecurityId, i32)>,
    input_factors: Vec<LgbmInputFactorSnapshot>,
    extra_factors: Vec<LgbmInputFactorSnapshot>,
    model_blob_sha256: String,
    combine_config: qsuite_combine::CombineConfig,
    ts_zscore_col_indices: Vec<usize>,
    factor_expr_hash: String,
    eval_template: EvalConfig,
    blobs_dir: &Path,
) -> Result<ComputeRequest> {
    if let Some(feature) = &combine_config.feature_neutralize {
        feature
            .validate_universe(&eval_template.universe.to_string())
            .map_err(invalid)?;
    }
    if let Some(pn) = &combine_config.post_neutralize {
        pn.validate_for_universe(&eval_template.universe)
            .map_err(invalid)?;
    }
    let blobs = read_blob(blobs_dir, &model_blob_sha256)?;
    let model_sha256 = model_blob_sha256.to_ascii_lowercase();
    qsuite_worker_proto::verify_blob_sha256(&blobs, &model_sha256).map_err(combine_error)?;
    let model_blob = qsuite_worker_proto::BlobRef {
        offset: 0,
        len: u32::try_from(blobs.len()).map_err(invalid)?,
    };
    let ts_norm_window =
        (!ts_zscore_col_indices.is_empty()).then(|| combine_config.resolved_ts_norm_window());
    let seen_input_ids: std::collections::BTreeSet<i64> =
        input_factors.iter().filter_map(|f| f.id).collect();
    let inputs = input_factors
        .into_iter()
        .map(|f| WireCombineInputFactor {
            id: f.id,
            name: f.name,
            expr_toml: f.expr_toml,
        })
        .collect();
    let extra_inputs = extra_factors
        .into_iter()
        .filter(|f| f.id.is_none_or(|id| !seen_input_ids.contains(&id)))
        .map(|f| WireCombineInputFactor {
            id: f.id,
            name: f.name,
            expr_toml: f.expr_toml,
        })
        .collect();
    Ok(ComputeRequest::EvalCombine(EvalCombineRequest {
        diagnose_cne5: false,
        scope_parent,
        segment_start: eval_template.start,
        segment_end: eval_template.end,
        eval_template,
        factor_expr_hash,
        model_kind: combine_config.model_kind(),
        preprocess: combine_config.effective_preprocess(),
        sampling: combine_config.sampling(),
        signal_ema_halflife: combine_config.signal_ema_halflife,
        post_neutralize: combine_config.post_neutralize.clone(),
        feature_neutralize: combine_config.feature_neutralize.clone(),
        winsor_clip_sigma: combine_config.effective_winsor_clip_sigma(),
        ts_norm_window,
        ts_zscore_col_indices,
        inputs,
        extra_inputs,
        leg_sources: Vec::new(),
        fold_count: None,
        model_sha256,
        model_blob,
        blobs,
    }))
}

fn unified_snapshot_ids(
    inputs: &[LgbmInputFactorSnapshot],
    extra: &[LgbmInputFactorSnapshot],
) -> Vec<Option<i64>> {
    let mut seen = std::collections::BTreeSet::new();
    let mut out = Vec::with_capacity(inputs.len() + extra.len());
    for f in inputs.iter().chain(extra.iter()) {
        if let Some(id) = f.id
            && !seen.insert(id)
        {
            continue;
        }
        out.push(f.id);
    }
    out
}

fn load_continuation_factor_set_slices(
    store: &FactorService,
    study_id: i64,
    factor_set_id: Option<i64>,
    segment_seq: i32,
    backend: &mut dyn KernelBackend,
    stop: &AtomicBool,
) -> Result<(Vec<FactorSetSliceRecord>, Vec<WireFactorSetSlice>)> {
    let Some(set_id) = factor_set_id else {
        return Ok((Vec::new(), Vec::new()));
    };
    let is_rolling = match store.get_study_factor_set(Some(&study_id.to_string()), set_id) {
        Ok(fs) => fs.set.spec.is_rolling(),
        Err(FactorServiceError::NotFound(_)) => {
            if !store.load_factor_set_slices(set_id)?.is_empty() {
                return Err(invalid(format!(
                    "rolling factor set #{set_id} does not belong to study #{study_id} and cannot be extended for segment #{segment_seq}"
                )));
            }
            return Ok((Vec::new(), Vec::new()));
        }
        Err(err) => return Err(err),
    };
    if !is_rolling {
        return Ok((Vec::new(), Vec::new()));
    }
    let slice_records = crate::factor_sets::extend_rolling_factor_set_slices(
        store,
        study_id,
        set_id,
        segment_seq,
        backend,
        Some(stop),
    )?;
    wire_continuation_slices(slice_records)
}

fn wire_continuation_slices(
    slice_records: Vec<FactorSetSliceRecord>,
) -> Result<(Vec<FactorSetSliceRecord>, Vec<WireFactorSetSlice>)> {
    let wire_slices = slice_records
        .iter()
        .map(|s| {
            Ok(WireFactorSetSlice {
                slice_seq: s.slice_seq,
                effective_date: parse_stored(s.effective_date.clone())?,
                factor_ids: s.factor_ids.clone(),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok((slice_records, wire_slices))
}

#[expect(
    clippy::too_many_arguments,
    reason = "builds segment continuation model by extending rolling slices and concatenating prior and new folds"
)]
pub(crate) fn ensure_segment_continuation_model(
    store: &FactorService,
    study: &StudyRecord,
    segment_seq: i32,
    factor: &FactorRecord,
    spec: &LgbmFactorSpec,
    backend: &mut dyn KernelBackend,
    blobs_dir: &Path,
    stop: &AtomicBool,
) -> Result<SegmentCombineModelRecord> {
    ensure_segment_continuation_model_depth(
        store,
        study,
        segment_seq,
        factor,
        spec,
        backend,
        blobs_dir,
        stop,
        0,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "recursively ensures causal continuation for unaccepted ancestor combine/GRU legs"
)]
fn ensure_leg_continuation_in_study(
    store: &FactorService,
    study: &StudyRecord,
    segment_seq: i32,
    leg_id: i64,
    backend: &mut dyn KernelBackend,
    blobs_dir: &Path,
    stop: &AtomicBool,
    depth: usize,
) -> Result<()> {
    if depth > qsuite_factor_types::combine::MAX_COMBINE_DEPTH {
        return Err(invalid(format!(
            "meta-combine continuation depth exceeds MAX_COMBINE_DEPTH at factor #{leg_id}"
        )));
    }
    let leg_rec = store.get_factor_in_study(Some(study.id), &leg_id.to_string())?;
    match leg_rec.kind {
        FactorKind::Expr => Ok(()),
        FactorKind::Lgbm | FactorKind::Linear => {
            let train_seg = store
                .factor_combine_train_segment_seq(study.id, leg_id)?
                .unwrap_or(1);
            if segment_seq <= train_seg {
                return Ok(());
            }
            if store
                .get_segment_combine_model(leg_id, study.id, segment_seq)?
                .is_some()
            {
                return Ok(());
            }
            let detail = store.get_factor_detail_in_study(Some(study.id), &leg_id.to_string())?;
            let leg_spec = detail.lgbm_spec.ok_or_else(|| {
                FactorServiceError::Storage(format!(
                    "combine leg #{leg_id} missing factor_combine_specs"
                ))
            })?;
            for seq in (train_seg + 1)..=segment_seq {
                if store
                    .get_segment_combine_model(leg_id, study.id, seq)?
                    .is_none()
                {
                    let _ = ensure_segment_continuation_model_depth(
                        store, study, seq, &leg_rec, &leg_spec, backend, blobs_dir, stop, depth,
                    )?;
                }
            }
            Ok(())
        }
        FactorKind::Gru => {
            let train_seg = store
                .factor_gru_train_segment_seq(study.id, leg_id)?
                .unwrap_or(1);
            if segment_seq <= train_seg {
                return Ok(());
            }
            if store
                .get_segment_gru_model(leg_id, study.id, segment_seq)?
                .is_some()
            {
                return Ok(());
            }
            let detail = store.get_factor_detail_in_study(Some(study.id), &leg_id.to_string())?;
            let gru_spec = detail.gru_spec.ok_or_else(|| {
                FactorServiceError::Storage(format!("GRU leg #{leg_id} missing factor_gru_specs"))
            })?;
            for seq in (train_seg + 1)..=segment_seq {
                if store
                    .get_segment_gru_model(leg_id, study.id, seq)?
                    .is_none()
                {
                    let _ = ensure_segment_gru_continuation_model(
                        store, study, seq, &leg_rec, &gru_spec, backend, blobs_dir, stop,
                    )?;
                }
            }
            Ok(())
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "builds segment continuation model by extending rolling slices and concatenating prior and new folds"
)]
fn ensure_segment_continuation_model_depth(
    store: &FactorService,
    study: &StudyRecord,
    segment_seq: i32,
    factor: &FactorRecord,
    spec: &LgbmFactorSpec,
    backend: &mut dyn KernelBackend,
    blobs_dir: &Path,
    stop: &AtomicBool,
    depth: usize,
) -> Result<SegmentCombineModelRecord> {
    spec.require_verified_inputs()?;
    if let Some(existing) = store.get_segment_combine_model(factor.id, study.id, segment_seq)? {
        spec.check_segment_inputs(&existing.input_factors, &existing.extra_factors)?;
        return Ok(existing);
    }
    let previous =
        store.latest_segment_combine_model_up_to(factor.id, study.id, segment_seq - 1)?;
    if let Some(prev) = &previous {
        spec.check_segment_inputs(&prev.input_factors, &prev.extra_factors)?;
    }
    let slice_records = if let Some(plan) =
        store.combine_continuation_plan(study, factor.id, segment_seq)?
    {
        crate::factor_sets::extend_combine_slices(store, study, &plan, segment_seq, backend, stop)?
    } else {
        if let Some(id) = spec.factor_set_id
            && !store.load_factor_set_slices(id)?.is_empty()
        {
            return Err(invalid(format!(
                "rolling factor set #{id} is inconsistent with fixed columns in study #{}",
                study.id
            )));
        }
        Vec::new()
    };
    let wire_slices = slice_records
        .iter()
        .map(|s| {
            Ok(WireFactorSetSlice {
                slice_seq: s.slice_seq,
                effective_date: parse_stored(s.effective_date.clone())?,
                factor_ids: s.factor_ids.clone(),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let (prev_inputs, prev_extra, prev_sha, prev_summaries, prev_cells) =
        if let Some(prev) = previous {
            (
                prev.input_factors,
                prev.extra_factors,
                prev.model_blob_sha256,
                prev.folds,
                prev.oos_predicted_cells,
            )
        } else {
            (
                spec.input_factors.clone(),
                spec.extra_factors.clone(),
                spec.model_blob_sha256.clone(),
                spec.folds.clone(),
                spec.oos_predicted_cells,
            )
        };
    let prev_bytes = read_blob(blobs_dir, &prev_sha)?;
    qsuite_worker_proto::verify_blob_sha256(&prev_bytes, &prev_sha).map_err(combine_error)?;
    let mut prev_folds = decode_fold_models_blob(&prev_bytes)
        .map_err(|e| FactorServiceError::Storage(e.to_string()))?;
    let mut new_inputs = prev_inputs.clone();
    let mut known_ids: std::collections::BTreeSet<i64> =
        new_inputs.iter().filter_map(|f| f.id).collect();
    if !slice_records.is_empty() {
        let mut extra_needed = Vec::new();
        for s in &slice_records {
            for &fid in &s.factor_ids {
                if known_ids.insert(fid) {
                    extra_needed.push(fid);
                }
            }
        }
        for fid in extra_needed {
            // A newly selected primary can already be an archived extra.
            // Keep its original formula when moving it into the primary matrix.
            if let Some(archived) = prev_extra.iter().find(|f| f.id == Some(fid)) {
                new_inputs.push(archived.clone());
                continue;
            }
            let rec = store.get_factor_in_study(Some(study.id), &fid.to_string())?;
            let expr_toml = rec.expr_toml.ok_or_else(|| {
                FactorServiceError::InvalidInput(format!("factor #{fid} missing expr_toml"))
            })?;
            let checked = qsuite_factor::check_factor(
                &qsuite_factor::FactorSpec::parse_toml(&expr_toml)
                    .map_err(FactorServiceError::Factor)?,
            )
            .map_err(FactorServiceError::Factor)?;
            new_inputs.push(LgbmInputFactorSnapshot {
                id: Some(rec.id),
                name: rec.name.unwrap_or_else(|| format!("#{fid}")),
                expr_hash: rec.expr_hash,
                warmup_days: checked.warmup_days,
                expr_toml,
            });
        }
    }
    let old_unified = unified_snapshot_ids(&prev_inputs, &prev_extra);
    let new_unified = unified_snapshot_ids(&new_inputs, &prev_extra);
    let new_pos_by_id: std::collections::HashMap<i64, usize> = new_unified
        .iter()
        .enumerate()
        .filter_map(|(i, id)| id.map(|fid| (fid, i)))
        .collect();
    if new_unified != old_unified {
        let old_to_new: Vec<u16> = old_unified
            .iter()
            .enumerate()
            .map(|(old_idx, id_opt)| {
                let mapped = id_opt
                    .and_then(|fid| new_pos_by_id.get(&fid).copied())
                    .unwrap_or(old_idx);
                u16::try_from(mapped).map_err(|_| invalid("feature index exceeds u16"))
            })
            .collect::<Result<Vec<_>>>()?;
        for fold in &mut prev_folds {
            if let Some(indices) = &mut fold.active_input_indices {
                for idx in indices.iter_mut() {
                    let old_i = usize::from(*idx);
                    if let Some(&new_i) = old_to_new.get(old_i) {
                        *idx = new_i;
                    }
                }
            } else {
                fold.active_input_indices = Some(old_to_new.clone());
            }
        }
    }
    let to_wire = |f: &LgbmInputFactorSnapshot| WireCombineInputFactor {
        id: f.id,
        name: f.name.clone(),
        expr_toml: f.expr_toml.clone(),
    };
    let seen_input_ids: std::collections::BTreeSet<i64> =
        new_inputs.iter().filter_map(|f| f.id).collect();
    let mut eval_template = segment_template(study, segment_seq)?;
    if let Some((benchmark, days)) = scope_parent(spec)? {
        eval_template.universe = qsuite_eval::UniverseSpec::AllStock;
        eval_template.benchmark = Some(benchmark);
        eval_template.min_list_days = days;
    }
    let (req_inputs, req_extra_inputs, req_leg_sources, req_blobs) = if spec.has_non_expr_inputs() {
        let mut builder = qsuite_worker_proto::BlobAttachmentBuilder::new();
        let mut legs = Vec::with_capacity(new_inputs.len());
        for inp in &new_inputs {
            let leg_id = inp.id.ok_or_else(|| {
                FactorServiceError::InvalidInput(
                    "meta-combine continuation leg missing factor id".into(),
                )
            })?;
            // Ensure full ancestor transitive closure (including unaccepted combine/GRU legs)
            // is causally continued onto `segment_seq` before packing this meta-combine's legs.
            ensure_leg_continuation_in_study(
                store,
                study,
                segment_seq,
                leg_id,
                backend,
                blobs_dir,
                stop,
                depth + 1,
            )?;
            let source_spec =
                store.get_factor_source_spec_for_study_segment(leg_id, study.id, segment_seq)?;
            let source =
                qsuite_worker_proto::pack_wire_factor_source(source_spec, blobs_dir, &mut builder)
                    .map_err(combine_error)?;
            legs.push(qsuite_worker_proto::WireCombineLeg {
                factor_id: leg_id,
                name: inp.name.clone(),
                expr_hash: inp.expr_hash.clone(),
                warmup_days: inp.warmup_days,
                source,
            });
        }
        (Vec::new(), Vec::new(), legs, builder.into_bytes())
    } else {
        (
            new_inputs.iter().map(to_wire).collect(),
            prev_extra
                .iter()
                .filter(|f| f.id.is_none_or(|id| !seen_input_ids.contains(&id)))
                .map(to_wire)
                .collect(),
            Vec::new(),
            Vec::new(),
        )
    };
    let req = ComputeRequest::RunCombine(RunCombineRequest {
        segment_start: eval_template.start,
        segment_end: eval_template.end,
        eval_template,
        combine_config: spec.combine_config.clone(),
        inputs: req_inputs,
        extra_inputs: req_extra_inputs,
        factor_set_slices: wire_slices,
        fold_index_offset: prev_folds.len(),
        leg_sources: req_leg_sources,
        blobs: req_blobs,
    });
    let demand = ComputeDemandSpec::from_request(&req, 64);
    let res = if demand.feature_millis_per_unit.is_some() {
        backend.report_supply_spec("combine", demand.clone(), req.estimated_units(), 1);
        let guard = CombineSupplyClear(backend, demand);
        guard.0.execute_request_with_progress(req, stop, None)
    } else {
        backend.execute_request_with_progress(req, stop, None)
    };
    let ComputeResponse::CombineCompleted(out) = res.map_err(combine_error)? else {
        return Err(invalid("expected CombineCompleted for continuation"));
    };
    let new_model_bytes = out.model_blob.bytes(&out.blobs).map_err(combine_error)?;
    qsuite_worker_proto::verify_blob_sha256(new_model_bytes, &out.model_sha256)
        .map_err(combine_error)?;
    let new_folds = decode_fold_models_blob(new_model_bytes)
        .map_err(|e| FactorServiceError::Storage(e.to_string()))?;
    let mut combined_folds = prev_folds;
    combined_folds.extend(new_folds);
    let mut combined_summaries = prev_summaries;
    combined_summaries.extend(out.report.folds);
    let combined_bytes = encode_fold_models_blob(&combined_folds).map_err(invalid)?;
    let combined_sha = put_blob(blobs_dir, &combined_bytes)?;
    let rec = SegmentCombineModelRecord {
        factor_id: factor.id,
        study_id: study.id,
        segment_seq,
        input_factors: new_inputs,
        extra_factors: prev_extra,
        model_blob_sha256: combined_sha,
        folds: combined_summaries,
        oos_predicted_cells: prev_cells.saturating_add(out.report.oos_predicted_cells),
        created_at: String::new(),
    };
    store.save_segment_combine_with_slices(&rec, &slice_records)?;
    Ok(rec)
}

struct GruContinuationSupplyClear<'a>(
    &'a mut dyn KernelBackend,
    ComputeDemandSpec,
    qsuite_worker_proto::observe::Scope,
);

impl Drop for GruContinuationSupplyClear<'_> {
    fn drop(&mut self) {
        self.0
            .report_supply_spec("gru_continuation", self.1.clone(), 0, 0);
        self.0.set_observation(self.2);
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "builds segment GRU continuation model by extending rolling slices and concatenating prior and new folds"
)]
pub(crate) fn ensure_segment_gru_continuation_model(
    store: &FactorService,
    study: &StudyRecord,
    segment_seq: i32,
    factor: &FactorRecord,
    spec: &FactorGruSpec,
    backend: &mut dyn KernelBackend,
    blobs_dir: &Path,
    stop: &AtomicBool,
) -> Result<SegmentGruModelRecord> {
    if let Some(existing) = store.get_segment_gru_model(factor.id, study.id, segment_seq)? {
        return Ok(existing);
    }
    let frozen_plan =
        spec.gru_config.scope_universe.is_some() || spec.gru_config.feature_neutralize.is_some();
    let (slice_records, wire_slices) = if frozen_plan {
        let records = match store.gru_continuation_plan(study, factor.id, segment_seq, spec)? {
            Some(plan) => crate::factor_sets::extend_combine_slices(
                store,
                study,
                &plan,
                segment_seq,
                backend,
                stop,
            )?,
            None => Vec::new(),
        };
        wire_continuation_slices(records)?
    } else {
        load_continuation_factor_set_slices(
            store,
            study.id,
            spec.factor_set_id,
            segment_seq,
            backend,
            stop,
        )?
    };
    let (prev_extra, prev_sha, prev_folds, prev_cells) = if let Some(prev) =
        store.latest_segment_gru_model_up_to(factor.id, study.id, segment_seq - 1)?
    {
        (
            prev.extra_factors,
            prev.model_blob_sha256,
            prev.folds,
            prev.oos_predicted_cells,
        )
    } else {
        (
            spec.extra_factors.clone(),
            spec.model_blob_sha256.clone(),
            spec.folds.clone(),
            spec.oos_predicted_cells,
        )
    };
    let prev_bytes = read_blob(blobs_dir, &prev_sha)?;
    qsuite_worker_proto::verify_blob_sha256(&prev_bytes, &prev_sha).map_err(combine_error)?;
    let mut prev_models = qsuite_factor_types::gru::decode_gru_models_blob(&prev_bytes)
        .map_err(|e| FactorServiceError::Storage(e.to_string()))?;
    let mut new_extra = prev_extra.clone();
    let mut known_ids: std::collections::BTreeSet<i64> =
        new_extra.iter().filter_map(|f| f.id).collect();
    if !slice_records.is_empty() {
        let mut extra_needed = Vec::new();
        for s in &slice_records {
            for &fid in &s.factor_ids {
                if known_ids.insert(fid) {
                    extra_needed.push(fid);
                }
            }
        }
        for fid in extra_needed {
            let rec = store.get_factor_in_study(Some(study.id), &fid.to_string())?;
            let expr_toml = rec.expr_toml.ok_or_else(|| {
                FactorServiceError::InvalidInput(format!("factor #{fid} missing expr_toml"))
            })?;
            let checked = qsuite_factor::check_factor(
                &qsuite_factor::FactorSpec::parse_toml(&expr_toml)
                    .map_err(FactorServiceError::Factor)?,
            )
            .map_err(FactorServiceError::Factor)?;
            new_extra.push(GruExtraFactorSnapshot {
                id: Some(rec.id),
                name: rec.name.unwrap_or_else(|| format!("#{fid}")),
                expr_hash: rec.expr_hash,
                expr_toml,
                warmup_days: checked.warmup_days,
            });
        }
    }
    if new_extra.len() != prev_extra.len() {
        let prev_indices: Vec<u16> = (0..prev_extra.len())
            .map(|i| u16::try_from(i).map_err(|_| invalid("GRU extra factor index exceeds u16")))
            .collect::<Result<Vec<_>>>()?;
        for model in &mut prev_models {
            if model.active_extra_indices.is_none() {
                model.active_extra_indices = Some(prev_indices.clone());
            }
        }
    }
    let mut train_eval = segment_template(study, segment_seq)?;
    train_eval.universe = qsuite_factor_types::combine::projection_universe(
        &parse_stored(spec.train_universe.clone())?,
        spec.gru_config.scope_universe.as_deref(),
    );
    train_eval.benchmark = Some(parse_stored(spec.train_benchmark.clone())?);
    train_eval.min_list_days = spec.train_min_list_days;
    let mut train_cfg = spec.gru_config.clone();
    train_cfg.gru.device = qsuite_factor_types::gru::DevicePreference::Auto;
    let extra_wire = crate::gru::inputs(&new_extra);
    let fold_offset = prev_folds.len();
    let single_req = qsuite_worker_proto::RunGruTrainRequest {
        diagnose_cne5: false,
        eval: train_eval.clone(),
        gru_config: train_cfg.clone(),
        extra_factors: extra_wire.clone(),
        device_preference: qsuite_factor_types::gru::DevicePreference::Auto,
        fingerprint: None,
        factor_set_slices: wire_slices.clone(),
        fold_index_offset: fold_offset,
    };
    let request = ComputeRequest::RunGruTrain(single_req.clone());
    let demand_spec = ComputeDemandSpec::from_request(&request, 0);
    let units = request.estimated_units().max(1);
    backend.report_supply_spec("gru_continuation", demand_spec.clone(), units, units);
    let previous = backend.observation();
    let scope = qsuite_worker_proto::observe::Scope {
        segment: Some(segment_seq),
        continuation: Some(factor.id),
        model: None,
        ..previous
    };
    backend.set_observation(scope);
    let _supply_clear = GruContinuationSupplyClear(backend, demand_spec, previous);
    let seeds = train_cfg.gru.seeds.len().max(1);
    let epochs = train_cfg.gru.epochs.max(1);
    let estimated_folds = units / seeds;
    let out = if crate::gru::should_prepare_gru_continuation(
        train_eval.end.is_none(),
        estimated_folds,
        seeds,
        epochs,
    ) {
        let prep_res = _supply_clear
            .0
            .execute_request(ComputeRequest::PrepareGru(single_req.clone()), stop);
        let ComputeResponse::GruPrepared(prep) = prep_res.map_err(crate::gru::gru_proto_error)?
        else {
            return Err(invalid("expected GruPrepared for continuation"));
        };
        let total_units = prep.total_folds.max(1).saturating_mul(seeds);
        _supply_clear.0.report_supply_spec(
            "gru_continuation",
            _supply_clear.1.clone(),
            total_units,
            total_units,
        );
        let shard_ranges =
            crate::gru::plan_gru_continuation_shards(prep.total_folds, seeds, epochs);
        if shard_ranges.len() > 1 {
            let mut source = crate::gru::GruShardSource {
                eval: train_eval.clone(),
                gru_config: train_cfg.clone(),
                extra_factors: extra_wire.clone(),
                device_preference: qsuite_factor_types::gru::DevicePreference::Auto,
                factor_set_slices: wire_slices.clone(),
                fold_index_offset: fold_offset,
                all_ranges: shard_ranges.clone(),
                pending_indices: (0..shard_ranges.len()).collect(),
                total_folds: prep.total_folds,
                seeds,
            };
            let mut parts: Vec<Option<qsuite_worker_proto::WireGruShardPart>> =
                vec![None; shard_ranges.len()];
            let mut shard_blobs: Vec<u8> = Vec::new();
            let mut shard_err: Option<ProtoError> = None;
            let stream_res = _supply_clear.0.execute_request_stream(
                RequestStream::Ordered {
                    source: &mut source,
                    on_progress: None,
                },
                stop,
                &mut |_b, range, res| {
                    let s = match res {
                        Ok(ComputeResponse::GruShardCompleted(s)) => s,
                        Ok(_) => {
                            shard_err = Some(ProtoError::Invalid("expected GruShardCompleted"));
                            return Ok(StreamDecision::Stop);
                        }
                        Err(ProtoError::Cancelled) => return Err(ProtoError::Cancelled),
                        Err(err) => {
                            shard_err = Some(err);
                            return Ok(StreamDecision::Stop);
                        }
                    };
                    let orig_idx = range.start;
                    let expected = &shard_ranges[orig_idx];
                    if s.fold_start != expected.start || s.fold_end != expected.end {
                        shard_err =
                            Some(ProtoError::Invalid("GRU continuation shard range mismatch"));
                        return Ok(StreamDecision::Stop);
                    }
                    let model_bytes = s.model_blob.bytes(&s.blobs)?;
                    let signal_bytes = s.signal_blob.bytes(&s.blobs)?;
                    qsuite_worker_proto::verify_blob_sha256(model_bytes, &s.model_sha256)?;
                    qsuite_worker_proto::verify_blob_sha256(signal_bytes, &s.signal_sha256)?;
                    let next_total = shard_blobs
                        .len()
                        .saturating_add(model_bytes.len())
                        .saturating_add(signal_bytes.len());
                    if next_total > crate::gru::FINALIZE_BLOB_BUDGET {
                        shard_err = Some(ProtoError::TooLarge);
                        return Ok(StreamDecision::Stop);
                    }
                    let model_offset =
                        u32::try_from(shard_blobs.len()).map_err(|_| ProtoError::TooLarge)?;
                    let model_len =
                        u32::try_from(model_bytes.len()).map_err(|_| ProtoError::TooLarge)?;
                    shard_blobs.extend_from_slice(model_bytes);
                    let signal_offset =
                        u32::try_from(shard_blobs.len()).map_err(|_| ProtoError::TooLarge)?;
                    let signal_len =
                        u32::try_from(signal_bytes.len()).map_err(|_| ProtoError::TooLarge)?;
                    shard_blobs.extend_from_slice(signal_bytes);
                    parts[orig_idx] = Some(qsuite_worker_proto::WireGruShardPart {
                        fold_start: s.fold_start,
                        fold_end: s.fold_end,
                        oos_row_start: s.oos_row_start,
                        oos_row_end: s.oos_row_end,
                        securities_count: s.securities_count,
                        oos_predicted_cells: s.oos_predicted_cells,
                        folds: s.folds,
                        model_sha256: s.model_sha256,
                        model_blob: qsuite_worker_proto::BlobRef {
                            offset: model_offset,
                            len: model_len,
                        },
                        signal_sha256: s.signal_sha256,
                        signal_blob: qsuite_worker_proto::BlobRef {
                            offset: signal_offset,
                            len: signal_len,
                        },
                    });
                    Ok(StreamDecision::Continue)
                },
            );
            stream_res.map_err(crate::gru::gru_proto_error)?;
            if let Some(err) = shard_err {
                return Err(crate::gru::gru_proto_error(err));
            }
            let ordered_parts = parts
                .into_iter()
                .map(|p| p.ok_or_else(|| invalid("missing GRU continuation shard")))
                .collect::<Result<Vec<_>>>()?;
            let fin_req = ComputeRequest::FinalizeGru(qsuite_worker_proto::FinalizeGruRequest {
                diagnose_cne5: false,
                eval: train_eval.clone(),
                gru_config: train_cfg,
                extra_factors: extra_wire,
                device_preference: qsuite_factor_types::gru::DevicePreference::Auto,
                fingerprint: None,
                shards: ordered_parts,
                factor_set_slices: wire_slices,
                fold_index_offset: fold_offset,
                blobs: shard_blobs,
            });
            let fin_res = _supply_clear.0.execute_request(fin_req, stop);
            let ComputeResponse::RunGruTrain(out) = fin_res.map_err(crate::gru::gru_proto_error)?
            else {
                return Err(invalid("expected RunGruTrain for continuation finalize"));
            };
            *out
        } else {
            let res = _supply_clear.0.execute_request_with_progress(
                ComputeRequest::RunGruTrain(single_req),
                stop,
                None,
            );
            let ComputeResponse::RunGruTrain(out) = res.map_err(crate::gru::gru_proto_error)?
            else {
                return Err(invalid("expected RunGruTrain for continuation"));
            };
            *out
        }
    } else {
        let res = _supply_clear.0.execute_request_with_progress(
            ComputeRequest::RunGruTrain(single_req),
            stop,
            None,
        );
        let ComputeResponse::RunGruTrain(out) = res.map_err(crate::gru::gru_proto_error)? else {
            return Err(invalid("expected RunGruTrain for continuation"));
        };
        *out
    };
    let new_model_bytes = out
        .model_blob
        .bytes(&out.blobs)
        .map_err(crate::gru::gru_proto_error)?;
    qsuite_worker_proto::verify_blob_sha256(new_model_bytes, &out.model_sha256)
        .map_err(crate::gru::gru_proto_error)?;
    let new_models = qsuite_factor_types::gru::decode_gru_models_blob(new_model_bytes)
        .map_err(|e| FactorServiceError::Storage(e.to_string()))?;
    if out.folds.is_empty() {
        return Err(invalid("GRU continuation produced no folds"));
    }
    for (offset, fold) in out.folds.iter().enumerate() {
        let monotone = if offset == 0 {
            prev_folds
                .last()
                .is_none_or(|prev| fold.pred_start >= prev.pred_start)
        } else {
            fold.pred_start >= out.folds[offset - 1].pred_start
        };
        if fold.fold_index != fold_offset + offset
            || fold.train_end >= fold.pred_start
            || fold.valid_end.is_some_and(|v| v >= fold.pred_start)
            || fold.pred_end < train_eval.start
            || !monotone
        {
            return Err(invalid(format!(
                "GRU continuation fold failed causality check: idx={} expected={} train_end={} valid_end={:?} pred_start={} pred_end={} seg_start={}",
                fold.fold_index,
                fold_offset + offset,
                fold.train_end,
                fold.valid_end,
                fold.pred_start,
                fold.pred_end,
                train_eval.start
            )));
        }
    }
    let mut combined_models = prev_models;
    combined_models.extend(new_models);
    let mut combined_folds = prev_folds;
    combined_folds.extend(out.folds);
    let combined_bytes =
        qsuite_factor_types::gru::encode_gru_models_blob(&combined_models).map_err(invalid)?;
    let mut save = scope.span("gru_save");
    let combined_sha = put_blob(blobs_dir, &combined_bytes)?;
    let rec = SegmentGruModelRecord {
        factor_id: factor.id,
        study_id: study.id,
        segment_seq,
        extra_factors: new_extra,
        model_blob_sha256: combined_sha,
        folds: combined_folds,
        oos_predicted_cells: prev_cells.saturating_add(out.oos_predicted_cells),
        created_at: String::new(),
    };
    if frozen_plan {
        store.save_segment_gru_with_slices(&rec, &slice_records)?;
    } else {
        store.save_segment_gru_model(&rec)?;
    }
    save.status = "committed";
    Ok(rec)
}

pub(super) fn evaluate_accepted_lgbm_on_segment_with_backend(
    store: &FactorService,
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
    store: &FactorService,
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
    for (_, spec) in &lgbm_models {
        spec.require_verified_inputs()?;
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
    // Partition lgbm_models into base (expr-input) models and meta-combine (multi-leg) models.
    // Evaluate base lgbm_models + gru_models BEFORE meta-combine models, and sort meta-combine
    // models in topological dependency order (legs before parent) so rolling_continuation sub-legs
    // are guaranteed ready before any meta-combine model referencing them.
    let (mut meta_models, base_lgbm_models): (Vec<_>, Vec<_>) = lgbm_models
        .into_iter()
        .partition(|(_, spec)| spec.has_non_expr_inputs());
    if meta_models.len() > 1 {
        let mut ordered = Vec::with_capacity(meta_models.len());
        let mut placed = std::collections::BTreeSet::new();
        let meta_ids: std::collections::BTreeSet<i64> =
            meta_models.iter().map(|(f, _)| f.id).collect();
        while !meta_models.is_empty() {
            let mut progressed = false;
            let mut remaining = Vec::new();
            for item in meta_models {
                let ready = item.1.input_factors.iter().all(|leg| {
                    leg.id
                        .is_none_or(|lid| !meta_ids.contains(&lid) || placed.contains(&lid))
                });
                if ready {
                    placed.insert(item.0.id);
                    ordered.push(item);
                    progressed = true;
                } else {
                    remaining.push(item);
                }
            }
            if !progressed {
                ordered.extend(remaining);
                break;
            }
            meta_models = remaining;
        }
        meta_models = ordered;
    }
    let build_eval_req_for_study_factor = |factor: &FactorRecord,
                                           spec: &LgbmFactorSpec,
                                           cfg: EvalConfig,
                                           backend: &mut dyn KernelBackend|
     -> Result<ComputeRequest> {
        let train_seg = store
            .factor_combine_train_segment_seq(study_id, factor.id)?
            .unwrap_or(1);
        if study.holdout_policy == HoldoutCombinePolicy::RollingContinuation
            && segment_seq > train_seg
        {
            let seg_model = ensure_segment_continuation_model(
                store,
                &study,
                segment_seq,
                factor,
                spec,
                backend,
                blobs_dir,
                stop,
            )?;
            if spec.has_non_expr_inputs() {
                return meta_combine_eval_request(
                    store,
                    factor.id,
                    study_id,
                    segment_seq,
                    &factor.expr_hash,
                    cfg,
                    blobs_dir,
                );
            }
            let ts_cols = resolve_ts_zscore_col_indices(
                &seg_model.input_factors,
                &seg_model.extra_factors,
                &spec.combine_config,
            );
            lgbm_eval_request_for_model(
                scope_parent(spec)?,
                seg_model.input_factors,
                seg_model.extra_factors,
                seg_model.model_blob_sha256,
                spec.combine_config.clone(),
                ts_cols,
                factor.expr_hash.clone(),
                cfg,
                blobs_dir,
            )
        } else if spec.has_non_expr_inputs() {
            meta_combine_eval_request(
                store,
                factor.id,
                study_id,
                segment_seq,
                &factor.expr_hash,
                cfg,
                blobs_dir,
            )
        } else {
            lgbm_eval_request(spec.clone(), factor.expr_hash.clone(), cfg, blobs_dir)
        }
    };
    for (factor, spec) in base_lgbm_models {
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
        let expected_fee_bps = cfg.fee_bps;
        let req = build_eval_req_for_study_factor(&factor, &spec, cfg, backend)?;
        let result = backend.execute_request_with_progress(req, stop, None);
        if stop.load(Ordering::Acquire) {
            break;
        }
        let ComputeResponse::CombineEvaluated(output) = result.map_err(combine_error)? else {
            return Err(invalid("expected CombineEvaluated"));
        };
        qsuite_worker_proto::gate::verify_eval_report_fee_bps(&output.report, expected_fee_bps)
            .map_err(combine_error)?;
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
        let train_seg = store
            .factor_gru_train_segment_seq(study_id, factor.id)?
            .unwrap_or(1);
        let mut blobs = Vec::new();
        let source = if study.holdout_policy == HoldoutCombinePolicy::RollingContinuation
            && segment_seq > train_seg
        {
            let seg_model = ensure_segment_gru_continuation_model(
                store,
                &study,
                segment_seq,
                &factor,
                &spec,
                backend,
                blobs_dir,
                stop,
            )?;
            crate::gru::archived_source_for_model(
                spec.train_universe,
                spec.train_benchmark,
                spec.train_min_list_days,
                spec.gru_config,
                seg_model.extra_factors,
                seg_model.model_blob_sha256,
                factor.expr_hash,
                blobs_dir,
                &mut blobs,
            )
            .map_err(|e| invalid(e.to_string()))?
        } else {
            crate::gru::archived_source(spec, factor.expr_hash, blobs_dir, &mut blobs)
                .map_err(|e| invalid(e.to_string()))?
        };
        let expected_fee_bps = cfg.fee_bps;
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
        qsuite_worker_proto::gate::verify_eval_report_fee_bps(&report, expected_fee_bps)
            .map_err(combine_error)?;
        if !on_model(factor.id, already_done + idx + 1, total, &report)? {
            break;
        }
        count += 1;
        idx += 1;
    }
    for (factor, spec) in meta_models {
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
        let expected_fee_bps = cfg.fee_bps;
        let req = build_eval_req_for_study_factor(&factor, &spec, cfg, backend)?;
        let result = backend.execute_request_with_progress(req, stop, None);
        if stop.load(Ordering::Acquire) {
            break;
        }
        let ComputeResponse::CombineEvaluated(output) = result.map_err(combine_error)? else {
            return Err(invalid("expected CombineEvaluated"));
        };
        qsuite_worker_proto::gate::verify_eval_report_fee_bps(&output.report, expected_fee_bps)
            .map_err(combine_error)?;
        if !on_model(factor.id, already_done + idx + 1, total, &output.report)? {
            break;
        }
        count += 1;
        idx += 1;
    }
    Ok(count)
}

#[cfg(test)]
mod archive_inputs_tests;
