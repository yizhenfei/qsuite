use super::*;
use qsuite_combine::{
    CombineInputFactor, CombineRuntimeOptions, CombineShardFinalInput, CombineSlice,
    combine_fields_for_projection, combine_inference_warmup_for_projection,
    compute_factor_signals_cancellable, decode_signals_blob, encode_signals_blob,
    finalize_combine_with_signals, predict_on_view_for_window, predict_on_view_with_progress,
    predict_precomputed_legs_on_view, prepare_combine_schedule_with_extra,
    run_combine_shard_with_extra_options, run_combine_with_signals, run_fixed_weights_with_signals,
    signal_matrix,
};
use qsuite_core::{SecurityId, TradeDate};
use qsuite_data_engine::DataRequest;
use qsuite_factor_types::combine::{CombineFactorMeta, MAX_COMBINE_DEPTH};
use qsuite_gru::{GruError, gru_inference_warmup};
use std::collections::BTreeMap;

pub(super) type DailySignals = BTreeMap<TradeDate, Vec<(SecurityId, f64)>>;

fn wire_source_warmup_days_depth(
    source: &WireFactorSource,
    depth: usize,
) -> Result<usize, ProtoError> {
    if depth > MAX_COMBINE_DEPTH {
        return Err(ProtoError::Invalid(
            "meta-combine nesting depth exceeds MAX_COMBINE_DEPTH",
        ));
    }
    match source {
        WireFactorSource::Expr { expr_toml } => {
            let checked = check_factor(&FactorSpec::parse_toml(expr_toml)?)?;
            Ok(checked.warmup_days)
        }
        WireFactorSource::Gru {
            gru_config,
            extra_factors,
            ..
        } => {
            let extra_specs = extra_factors
                .iter()
                .map(|f| FactorSpec::parse_toml(&f.expr_toml))
                .collect::<Result<Vec<_>, _>>()?;
            let extras = qsuite_gru::check_gru_extras(&extra_specs)?;
            Ok(gru_inference_warmup(
                gru_config,
                extras.iter().map(|e| e.warmup_days),
            ))
        }
        WireFactorSource::Combine {
            post_neutralize,
            input_exprs,
            extra_exprs,
            ts_norm_window,
            ts_zscore_col_indices,
            leg_sources,
            ..
        } => {
            if !leg_sources.is_empty() {
                let mut leg_max = 0usize;
                for leg in leg_sources {
                    leg_max = leg_max.max(wire_source_warmup_days_depth(leg, depth + 1)?);
                }
                Ok(leg_max.max(post_neutralize.as_ref().map_or(0, |p| p.warmup_days())))
            } else {
                let checked = input_exprs
                    .iter()
                    .chain(extra_exprs.iter())
                    .map(|s| check_factor(&FactorSpec::parse_toml(s)?))
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(combine_inference_warmup_for_projection(
                    &checked,
                    ts_zscore_col_indices,
                    *ts_norm_window,
                    post_neutralize.as_ref(),
                ))
            }
        }
    }
}

pub(super) fn wire_legs_warmup_days(
    legs: &[WireFactorSource],
    post_neutralize: Option<&qsuite_factor_types::combine::PostNeutralizeConfig>,
) -> Result<usize, ProtoError> {
    let mut leg_max = 0usize;
    for leg in legs {
        leg_max = leg_max.max(wire_source_warmup_days_depth(leg, 1)?);
    }
    Ok(leg_max.max(post_neutralize.map_or(0, |p| p.warmup_days())))
}

#[expect(
    clippy::too_many_arguments,
    reason = "evaluates an arbitrary WireFactorSource (expr/combine/gru/nested meta-combine) on an eval window"
)]
pub(super) fn compute_wire_source_signals_on_eval(
    data: &mut DataEngine,
    eval: &EvalConfig,
    source: &WireFactorSource,
    blobs: &[u8],
    library: Option<&Path>,
    threads: usize,
    stop: &AtomicBool,
    depth: usize,
) -> Result<DailySignals, ProtoError> {
    if depth > MAX_COMBINE_DEPTH {
        return Err(ProtoError::Invalid(
            "meta-combine nesting depth exceeds MAX_COMBINE_DEPTH",
        ));
    }
    check_stop(stop)?;
    let resolved_end = eval.end.ok_or(ProtoError::Invalid(
        "resolved eval end date is required for leg evaluation",
    ))?;
    match source {
        WireFactorSource::Expr { expr_toml } => {
            let spec = FactorSpec::parse_toml(expr_toml)?;
            let mut child = data.fork_admitted_session();
            let rows = compute_factor_signals_cancellable(
                &mut child,
                eval.start,
                resolved_end,
                &eval.universe,
                eval.benchmark,
                eval.min_list_days,
                &spec,
                stop,
            )
            .map_err(ProtoError::from)?;
            Ok(rows)
        }
        WireFactorSource::Gru {
            train_universe,
            train_benchmark,
            train_min_list_days,
            gru_config,
            extra_factors,
            model_sha256,
            model_blob,
            ..
        } => {
            let model_bytes = model_blob.bytes(blobs)?;
            verify_blob_sha256(model_bytes, model_sha256)?;
            let models = qsuite_gru::decode_gru_models_blob(model_bytes).map_err(GruError::from)?;
            let extra_specs = extra_factors
                .iter()
                .map(|f| FactorSpec::parse_toml(&f.expr_toml))
                .collect::<Result<Vec<_>, _>>()?;
            let extras = qsuite_gru::check_gru_extras(&extra_specs)?;
            gru_config.validate(extras.len()).map_err(GruError::from)?;
            let warmup = gru_inference_warmup(gru_config, extras.iter().map(|e| e.warmup_days));
            let mut child = data.fork_admitted_session();
            let view = child.prepare(&DataRequest {
                eval_start: eval.start,
                eval_end: Some(resolved_end),
                universe: qsuite_factor_types::combine::projection_universe(
                    train_universe,
                    gru_config.scope_universe.as_deref(),
                ),
                benchmark: Some(*train_benchmark),
                min_list_days: *train_min_list_days,
                warmup_days: warmup,
                fields: qsuite_gru::feature_fields_for_config(gru_config, &extras),
                sim_context: None,
            })?;
            check_stop(stop)?;
            let rows = qsuite_gru::predict_gru_signals_on_view_for_backtest(
                view,
                &extras,
                gru_config,
                &models,
                Some(threads.max(1)),
                stop,
                None,
            )?;
            Ok(rows)
        }
        WireFactorSource::Combine {
            preprocess,
            sampling,
            signal_ema_halflife,
            post_neutralize,
            feature_neutralize,
            winsor_clip_sigma,
            train_universe,
            train_benchmark,
            train_min_list_days,
            input_exprs,
            extra_exprs,
            ts_norm_window,
            ts_zscore_col_indices,
            leg_sources,
            model_sha256,
            model_blob,
            ..
        } => {
            source.validate_combine_projection()?;
            let model_bytes = model_blob.bytes(blobs)?;
            verify_blob_sha256(model_bytes, model_sha256)?;
            let fold_models = qsuite_factor_types::combine::decode_fold_models_blob(model_bytes)
                .map_err(|e| ProtoError::Parse(e.to_string()))?;
            let earliest = fold_models
                .iter()
                .map(|m| m.pred_start)
                .min()
                .ok_or(ProtoError::Invalid("empty fold models"))?;
            let pred_start = if signal_ema_halflife.is_some() && earliest < eval.start {
                earliest
            } else {
                eval.start
            };
            let projection = qsuite_combine::Projection {
                preprocess: *preprocess,
                sampling: sampling.clone(),
                signal_ema_halflife: *signal_ema_halflife,
                post_neutralize: post_neutralize.clone(),
                feature_neutralize: feature_neutralize.clone(),
                winsor_clip_sigma: *winsor_clip_sigma,
                ts_norm_window: *ts_norm_window,
                ts_zscore_col_indices: ts_zscore_col_indices.clone(),
            };
            let mut rows = if leg_sources.is_empty() {
                let checked = input_exprs
                    .iter()
                    .chain(extra_exprs.iter())
                    .map(|s| check_factor(&FactorSpec::parse_toml(s)?))
                    .collect::<Result<Vec<_>, _>>()?;
                let warmup = combine_inference_warmup_for_projection(
                    &checked,
                    ts_zscore_col_indices,
                    *ts_norm_window,
                    post_neutralize.as_ref(),
                );
                let fields = combine_fields_for_projection(
                    &checked,
                    post_neutralize.as_ref(),
                    feature_neutralize.as_ref(),
                );
                let mut child = data.fork_admitted_session();
                let view = child.prepare(&DataRequest {
                    eval_start: pred_start,
                    eval_end: Some(resolved_end),
                    warmup_days: warmup,
                    universe: qsuite_factor_types::combine::projection_universe(
                        train_universe,
                        sampling.as_ref().and_then(|s| s.scope_universe.as_deref()),
                    ),
                    benchmark: Some(*train_benchmark),
                    min_list_days: *train_min_list_days,
                    fields,
                    sim_context: None,
                })?;
                predict_on_view_for_window(
                    view,
                    eval.start,
                    projection,
                    &checked,
                    &fold_models,
                    library,
                    Some(threads.max(1)),
                    || stop.load(Ordering::Acquire),
                    None,
                )?
            } else {
                if depth + 1 > MAX_COMBINE_DEPTH {
                    return Err(ProtoError::Invalid(
                        "meta-combine nesting depth exceeds MAX_COMBINE_DEPTH",
                    ));
                }
                let mut leg_eval = eval.clone();
                leg_eval.start = pred_start;
                leg_eval.end = Some(resolved_end);
                leg_eval.universe = train_universe.clone();
                leg_eval.benchmark = Some(*train_benchmark);
                leg_eval.min_list_days = *train_min_list_days;
                let mut leg_outputs = Vec::with_capacity(leg_sources.len());
                for leg in leg_sources {
                    leg_outputs.push(compute_wire_source_signals_on_eval(
                        data,
                        &leg_eval,
                        leg,
                        blobs,
                        library,
                        threads,
                        stop,
                        depth + 1,
                    )?);
                }
                let leg_refs: Vec<&DailySignals> = leg_outputs.iter().collect();
                let warmup = post_neutralize.as_ref().map_or(0, |p| p.warmup_days());
                let fields = combine_fields_for_projection(
                    &[],
                    post_neutralize.as_ref(),
                    feature_neutralize.as_ref(),
                );
                let mut child = data.fork_admitted_session();
                let view = child.prepare(&DataRequest {
                    eval_start: pred_start,
                    eval_end: Some(resolved_end),
                    warmup_days: warmup,
                    universe: train_universe.clone(),
                    benchmark: Some(*train_benchmark),
                    min_list_days: *train_min_list_days,
                    fields,
                    sim_context: None,
                })?;
                predict_precomputed_legs_on_view(view, projection, &leg_refs, &fold_models, || {
                    stop.load(Ordering::Acquire)
                })?
            };
            if pred_start < eval.start {
                rows.retain(|&date, _| date >= eval.start);
            }
            Ok(rows)
        }
    }
}

fn acquire_combine_features(
    broker: Option<&Arc<ExecutionBroker>>,
    pool: &ComputePool,
    features: usize,
    stop: &AtomicBool,
) -> Result<(Option<usize>, Option<ExternalThreadLease>), qsuite_combine::CombineError> {
    let lease = broker
        .map(|b| b.lease_combine_features(features, stop))
        .transpose()
        .map_err(|_| qsuite_combine::CombineError::Cancelled)?;
    let threads = lease
        .as_ref()
        .map_or_else(|| pool.effective_threads(), ExternalThreadLease::threads);
    Ok((Some(threads), lease))
}

fn parse_slices(items: Vec<WireFactorSetSlice>) -> Vec<CombineSlice> {
    items
        .into_iter()
        .map(|s| CombineSlice {
            slice_seq: s.slice_seq,
            effective_date: s.effective_date,
            factor_ids: s.factor_ids,
        })
        .collect()
}

fn unify_checked_inputs(
    inputs: &[WireCombineInputFactor],
    extra_inputs: &[WireCombineInputFactor],
) -> Result<Vec<CheckedFactor>, ProtoError> {
    let mut seen = std::collections::BTreeSet::new();
    let mut out = Vec::with_capacity(inputs.len() + extra_inputs.len());
    for item in inputs.iter().chain(extra_inputs.iter()) {
        if let Some(id) = item.id
            && !seen.insert(id)
        {
            continue;
        }
        out.push(check_factor(&FactorSpec::parse_toml(&item.expr_toml)?)?);
    }
    Ok(out)
}

fn parse_combine_inputs(
    items: Vec<WireCombineInputFactor>,
) -> Result<Vec<CombineInputFactor>, ProtoError> {
    items
        .into_iter()
        .map(|f| {
            Ok(CombineInputFactor {
                id: f.id,
                name: f.name,
                spec: FactorSpec::parse_toml(&f.expr_toml)?,
            })
        })
        .collect()
}

fn segment_config(
    data: &mut DataEngine,
    start: TradeDate,
    end: Option<TradeDate>,
    mut config: EvalConfig,
) -> Result<EvalConfig, ProtoError> {
    let dates = super::curation::calendar(data)?;
    let (start, end) = qsuite_combine::combine_segment_bounds(&dates, start, end)
        .ok_or_else(|| ProtoError::Parse("evaluation requires three trading days".into()))?;
    config.start = start;
    config.end = Some(end);
    Ok(config)
}

impl KernelSession<'_> {
    fn combine_runtime_options(&self) -> CombineRuntimeOptions {
        match self.combine_memory_limit_bytes {
            Some(limit) => CombineRuntimeOptions {
                max_in_memory_bytes: limit,
                train_memory_budget_bytes: limit,
            },
            None => CombineRuntimeOptions::default(),
        }
    }

    pub(super) fn prepare_combine(
        &mut self,
        req: PrepareCombineRequest,
        stop: &AtomicBool,
    ) -> Result<PrepareCombineOutput, ProtoError> {
        check_stop(stop)?;
        let eval = segment_config(
            self.data,
            req.segment_start,
            req.segment_end,
            req.eval_template,
        )?;
        let inputs = parse_combine_inputs(req.inputs)?;
        let extra_inputs = parse_combine_inputs(req.extra_inputs)?;
        let slices = parse_slices(req.factor_set_slices);
        let info = prepare_combine_schedule_with_extra(
            self.data,
            &inputs,
            &extra_inputs,
            &slices,
            &eval,
            &req.combine_config,
        )?;
        check_stop(stop)?;
        Ok(PrepareCombineOutput {
            panel_scope: info.panel_scope,
            resolved_start: info.resolved_start,
            resolved_end: info.resolved_end,
            obs_days: info.obs_days,
            total_folds: info.total_folds,
            securities_count: info.securities_count,
        })
    }

    pub(super) fn run_combine(
        &mut self,
        req: RunCombineRequest,
        stop: &AtomicBool,
        mut progress: Option<&mut dyn FnMut(KernelProgress)>,
    ) -> Result<RunCombineOutput, ProtoError> {
        let eval = segment_config(
            self.data,
            req.segment_start,
            req.segment_end,
            req.eval_template,
        )?;
        if !req.leg_sources.is_empty() {
            req.combine_config
                .validate_for_universe(&eval.universe)
                .map_err(qsuite_combine::CombineError::from)?;
            if !req.combine_config.is_fixed_weights() {
                return Err(ProtoError::Invalid(
                    "multi-leg leg_sources is only supported for linear.method=fixed_weights",
                ));
            }
            if req.leg_sources.len() < 2 {
                return Err(ProtoError::Invalid(
                    "fixed_weights requires at least 2 legs",
                ));
            }
            for leg in &req.leg_sources {
                if leg.source.max_combine_depth().saturating_add(1) > MAX_COMBINE_DEPTH {
                    return Err(ProtoError::Invalid(
                        "meta-combine nesting depth exceeds MAX_COMBINE_DEPTH",
                    ));
                }
                leg.source.validate_combine_projection()?;
            }
            let lease = self.lease_external(self.pool.num_threads(), stop)?;
            let threads = lease.as_ref().map_or_else(
                || self.pool.effective_threads(),
                ExternalThreadLease::threads,
            );
            let total_legs = req.leg_sources.len();
            let mut leg_warmups = Vec::with_capacity(total_legs);
            for leg in &req.leg_sources {
                leg_warmups
                    .push(wire_source_warmup_days_depth(&leg.source, 1)?.max(leg.warmup_days));
            }
            let warmup = leg_warmups.iter().copied().max().unwrap_or(0).max(
                req.combine_config
                    .post_neutralize
                    .as_ref()
                    .map_or(0, |p| p.warmup_days()),
            );
            let fields = combine_fields_for_projection(
                &[],
                req.combine_config.post_neutralize.as_ref(),
                req.combine_config.feature_neutralize.as_ref(),
            );
            let mut pred_engine = self.data.fork_admitted_session();
            let ctx = EvalContext::prepare(self.data, &eval, warmup, fields)?;
            let obs_start = ctx.obs_dates().first().copied().unwrap_or(eval.start);
            let obs_end = ctx
                .obs_dates()
                .last()
                .copied()
                .or(eval.end)
                .unwrap_or(eval.start);
            let mut leg_eval = eval.clone();
            leg_eval.start = obs_start;
            leg_eval.end = Some(obs_end);
            let mut leg_outputs = Vec::with_capacity(total_legs);
            let mut factors = Vec::with_capacity(total_legs);
            for (idx, leg) in req.leg_sources.iter().enumerate() {
                check_stop(stop)?;
                if let Some(callback) = &mut progress {
                    #[expect(clippy::float_arithmetic, reason = "progress fraction ratio")]
                    let fraction = Some((idx as f64 / total_legs as f64).clamp(0.0, 1.0));
                    callback(KernelProgress {
                        stage: None,
                        done: idx,
                        total: total_legs,
                        line: format!(
                            "正在计算多腿元合成子腿 {}/{total_legs}（#{} {}）...\n",
                            idx + 1,
                            leg.factor_id,
                            leg.name
                        ),
                        fraction,
                    });
                }
                let signals = compute_wire_source_signals_on_eval(
                    &mut pred_engine,
                    &leg_eval,
                    &leg.source,
                    &req.blobs,
                    self.lgbm_library_path,
                    threads,
                    stop,
                    1,
                )?;
                leg_outputs.push(signals);
                factors.push(CombineFactorMeta {
                    id: Some(leg.factor_id),
                    name: leg.name.clone(),
                    expr_hash: leg.expr_hash.clone(),
                    warmup_days: leg_warmups[idx],
                });
            }
            let leg_refs: Vec<&DailySignals> = leg_outputs.iter().collect();
            let (panel_scope, mut report, signals) = run_fixed_weights_with_signals(
                &ctx,
                &eval,
                &req.combine_config,
                factors,
                &leg_refs,
                req.fold_index_offset,
                || stop.load(Ordering::Acquire),
            )?;
            drop(lease);
            check_stop(stop)?;
            let fold_models = std::mem::take(&mut report.fold_models);
            let fold_summaries = fold_models
                .iter()
                .map(|m| qsuite_factor_types::combine::LgbmFoldMeta {
                    fold_index: m.fold_index,
                    pred_start: m.pred_start,
                    pred_end: m.pred_end,
                    best_iteration: m.best_iteration,
                })
                .collect();
            let mut blobs = qsuite_factor_types::combine::encode_fold_models_blob(&fold_models)
                .map_err(|e| ProtoError::Parse(e.to_string()))?;
            let model_sha256 = sha256_hex(&blobs);
            let model_blob = BlobRef {
                offset: 0,
                len: u32::try_from(blobs.len()).map_err(|_| ProtoError::TooLarge)?,
            };
            let (cne5, cne5_warning) = if req.fold_index_offset == 0 {
                super::cne5::attach_diagnostic(
                    self.data,
                    &eval,
                    req.segment_start,
                    req.combine_config.scope_universe.as_deref(),
                    &signals,
                    stop,
                    &mut blobs,
                )?
            } else {
                (None, None)
            };
            return Ok(RunCombineOutput {
                cne5,
                cne5_warning,
                panel_scope,
                report,
                fold_summaries,
                model_sha256,
                model_blob,
                blobs,
            });
        }
        let inputs = parse_combine_inputs(req.inputs)?;
        let extra_inputs = parse_combine_inputs(req.extra_inputs)?;
        let slices = parse_slices(req.factor_set_slices);
        let scratch_ref = self.scratch.as_deref();
        let options = self.combine_runtime_options();
        let (panel_scope, mut report, signals) = run_combine_with_signals(
            self.data,
            &inputs,
            &extra_inputs,
            &slices,
            req.fold_index_offset,
            &eval,
            &req.combine_config,
            self.lgbm_library_path,
            || {
                acquire_combine_features(
                    self.broker,
                    self.pool,
                    inputs.len() + extra_inputs.len(),
                    stop,
                )
            },
            || stop.load(Ordering::Acquire),
            Some(&mut |event| {
                if let Some(callback) = &mut progress {
                    #[allow(clippy::float_arithmetic, reason = "progress fraction ratio")]
                    let fraction = (event.total_folds > 0).then(|| {
                        (event.done_folds as f64 / event.total_folds as f64).clamp(0.0, 1.0)
                    });
                    callback(KernelProgress {
                        stage: None,
                        done: event.done_folds,
                        total: event.total_folds,
                        line: event.line,
                        fraction,
                    });
                }
            }),
            scratch_ref,
            options,
        )?;
        check_stop(stop)?;
        let fold_models = std::mem::take(&mut report.fold_models);
        let fold_summaries = fold_models
            .iter()
            .map(|m| qsuite_factor_types::combine::LgbmFoldMeta {
                fold_index: m.fold_index,
                pred_start: m.pred_start,
                pred_end: m.pred_end,
                best_iteration: m.best_iteration,
            })
            .collect();
        let mut blobs = qsuite_factor_types::combine::encode_fold_models_blob(&fold_models)
            .map_err(|e| ProtoError::Parse(e.to_string()))?;
        let model_sha256 = sha256_hex(&blobs);
        let model_blob = BlobRef {
            offset: 0,
            len: u32::try_from(blobs.len()).map_err(|_| ProtoError::TooLarge)?,
        };
        let (cne5, cne5_warning) = if req.fold_index_offset == 0 {
            super::cne5::attach_diagnostic(
                self.data,
                &eval,
                req.segment_start,
                req.combine_config.scope_universe.as_deref(),
                &signals,
                stop,
                &mut blobs,
            )?
        } else {
            (None, None)
        };
        Ok(RunCombineOutput {
            cne5,
            cne5_warning,
            panel_scope,
            report,
            fold_summaries,
            model_sha256,
            model_blob,
            blobs,
        })
    }

    pub(super) fn run_combine_shard(
        &mut self,
        req: RunCombineShardRequest,
        stop: &AtomicBool,
        mut progress: Option<&mut dyn FnMut(KernelProgress)>,
    ) -> Result<RunCombineShardOutput, ProtoError> {
        let eval = segment_config(
            self.data,
            req.segment_start,
            req.segment_end,
            req.eval_template,
        )?;
        let inputs = parse_combine_inputs(req.inputs)?;
        let extra_inputs = parse_combine_inputs(req.extra_inputs)?;
        let slices = parse_slices(req.factor_set_slices);
        let scratch_ref = self.scratch.as_deref();
        let options = self.combine_runtime_options();
        let shard = run_combine_shard_with_extra_options(
            self.data,
            &inputs,
            &extra_inputs,
            &slices,
            req.fold_index_offset,
            &eval,
            &req.combine_config,
            self.lgbm_library_path,
            req.fold_start..req.fold_end,
            || {
                acquire_combine_features(
                    self.broker,
                    self.pool,
                    inputs.len() + extra_inputs.len(),
                    stop,
                )
            },
            || stop.load(Ordering::Acquire),
            Some(&mut |event| {
                if let Some(callback) = &mut progress {
                    #[allow(clippy::float_arithmetic, reason = "progress fraction ratio")]
                    let fraction = (event.total_folds > 0).then(|| {
                        (event.done_folds as f64 / event.total_folds as f64).clamp(0.0, 1.0)
                    });
                    callback(KernelProgress {
                        stage: None,
                        done: event.done_folds,
                        total: event.total_folds,
                        line: event.line,
                        fraction,
                    });
                }
            }),
            scratch_ref,
            options,
        )?;
        check_stop(stop)?;
        let fold_summaries = shard
            .fold_models
            .iter()
            .map(|m| qsuite_factor_types::combine::LgbmFoldMeta {
                fold_index: m.fold_index,
                pred_start: m.pred_start,
                pred_end: m.pred_end,
                best_iteration: m.best_iteration,
            })
            .collect();
        let model_bytes = qsuite_factor_types::combine::encode_fold_models_blob(&shard.fold_models)
            .map_err(|e| ProtoError::Parse(e.to_string()))?;
        let signal_bytes = encode_signals_blob(&shard.oos_raw_signals)
            .map_err(|e| ProtoError::Parse(e.to_string()))?;
        let model_sha256 = sha256_hex(&model_bytes);
        let signal_sha256 = sha256_hex(&signal_bytes);
        let model_len = u32::try_from(model_bytes.len()).map_err(|_| ProtoError::TooLarge)?;
        let signal_offset = u32::try_from(model_bytes.len()).map_err(|_| ProtoError::TooLarge)?;
        let signal_len = u32::try_from(signal_bytes.len()).map_err(|_| ProtoError::TooLarge)?;
        let mut blobs = Vec::with_capacity(model_bytes.len().saturating_add(signal_bytes.len()));
        blobs.extend_from_slice(&model_bytes);
        blobs.extend_from_slice(&signal_bytes);
        Ok(RunCombineShardOutput {
            panel_scope: shard.panel_scope,
            fold_start: shard.fold_start,
            fold_end: shard.fold_end,
            oos_row_start: shard.oos_row_start,
            oos_row_end: shard.oos_row_end,
            securities_count: shard.securities_count,
            factors: shard.factors,
            extra_factors: shard.extra_factors,
            folds: shard.folds,
            fold_summaries,
            per_fold_gain: shard.per_fold_gain,
            per_fold_split: shard.per_fold_split,
            model_sha256,
            model_blob: BlobRef {
                offset: 0,
                len: model_len,
            },
            signal_sha256,
            signal_blob: BlobRef {
                offset: signal_offset,
                len: signal_len,
            },
            blobs,
        })
    }

    pub(super) fn finalize_combine(
        &mut self,
        req: FinalizeCombineRequest,
        stop: &AtomicBool,
    ) -> Result<RunCombineOutput, ProtoError> {
        check_stop(stop)?;
        let eval = segment_config(
            self.data,
            req.segment_start,
            req.segment_end,
            req.eval_template,
        )?;
        let inputs = parse_combine_inputs(req.inputs)?;
        let extra_inputs = parse_combine_inputs(req.extra_inputs)?;
        let slices = parse_slices(req.factor_set_slices);
        let mut decoded_shards = Vec::with_capacity(req.shards.len());
        for part in req.shards {
            check_stop(stop)?;
            let model_bytes = part.model_blob.bytes(&req.blobs)?;
            verify_blob_sha256(model_bytes, &part.model_sha256)?;
            let fold_models = qsuite_factor_types::combine::decode_fold_models_blob(model_bytes)
                .map_err(|e| ProtoError::Parse(e.to_string()))?;
            let signal_bytes = part.signal_blob.bytes(&req.blobs)?;
            verify_blob_sha256(signal_bytes, &part.signal_sha256)?;
            let expected_len = part
                .oos_row_end
                .checked_sub(part.oos_row_start)
                .and_then(|rows| rows.checked_mul(part.securities_count))
                .ok_or(ProtoError::Invalid("shard signal dimensions overflow"))?;
            let oos_raw_signals = decode_signals_blob(signal_bytes, expected_len)
                .map_err(|e| ProtoError::Parse(e.to_string()))?;
            decoded_shards.push(CombineShardFinalInput {
                fold_start: part.fold_start,
                fold_end: part.fold_end,
                oos_row_start: part.oos_row_start,
                oos_row_end: part.oos_row_end,
                securities_count: part.securities_count,
                folds: part.folds,
                fold_models,
                per_fold_gain: part.per_fold_gain,
                per_fold_split: part.per_fold_split,
                oos_raw_signals,
            });
        }
        let (panel_scope, mut report, signals) = finalize_combine_with_signals(
            self.data,
            &inputs,
            &extra_inputs,
            &slices,
            &eval,
            &req.combine_config,
            req.factors,
            req.extra_factors,
            decoded_shards,
            || stop.load(Ordering::Acquire),
        )?;
        check_stop(stop)?;
        let fold_models = std::mem::take(&mut report.fold_models);
        let fold_summaries = fold_models
            .iter()
            .map(|m| qsuite_factor_types::combine::LgbmFoldMeta {
                fold_index: m.fold_index,
                pred_start: m.pred_start,
                pred_end: m.pred_end,
                best_iteration: m.best_iteration,
            })
            .collect();
        let mut blobs = qsuite_factor_types::combine::encode_fold_models_blob(&fold_models)
            .map_err(|e| ProtoError::Parse(e.to_string()))?;
        let model_sha256 = sha256_hex(&blobs);
        let model_blob = BlobRef {
            offset: 0,
            len: u32::try_from(blobs.len()).map_err(|_| ProtoError::TooLarge)?,
        };
        let (cne5, cne5_warning) = super::cne5::attach_diagnostic(
            self.data,
            &eval,
            req.segment_start,
            req.combine_config.scope_universe.as_deref(),
            &signals,
            stop,
            &mut blobs,
        )?;
        Ok(RunCombineOutput {
            cne5,
            cne5_warning,
            panel_scope,
            report,
            fold_summaries,
            model_sha256,
            model_blob,
            blobs,
        })
    }
    pub(super) fn eval_combine(
        &mut self,
        req: EvalCombineRequest,
        stop: &AtomicBool,
    ) -> Result<EvalCombineOutput, ProtoError> {
        check_stop(stop)?;
        req.validate_projection()?;
        let scope = req.sampling.as_ref().and_then(|s| s.scope_universe.clone());
        let model_bytes = req.model_blob.bytes(&req.blobs)?;
        verify_blob_sha256(model_bytes, &req.model_sha256)?;
        let fold_models = qsuite_factor_types::combine::decode_fold_models_blob(model_bytes)
            .map_err(|e| {
                ProtoError::Invalid(if e.to_string().contains("empty") {
                    "empty fold models"
                } else {
                    "invalid fold models blob"
                })
            })?;
        if fold_models.is_empty()
            || req
                .fold_count
                .is_some_and(|expected| fold_models.len() != expected)
        {
            return Err(ProtoError::Invalid("fold model count mismatch"));
        }
        let eval = segment_config(
            self.data,
            req.segment_start,
            req.segment_end,
            req.eval_template,
        )?;
        if !req.leg_sources.is_empty() {
            let warmup = wire_legs_warmup_days(&req.leg_sources, req.post_neutralize.as_ref())?;
            let fields = combine_fields_for_projection(
                &[],
                req.post_neutralize.as_ref(),
                req.feature_neutralize.as_ref(),
            );
            check_stop(stop)?;
            let earliest = fold_models.iter().map(|m| m.pred_start).min().unwrap();
            let lease = self
                .broker
                .map(|broker| broker.lease_external(self.pool.num_threads(), stop))
                .transpose()?;
            let threads = lease.as_ref().map_or_else(
                || self.pool.effective_threads(),
                ExternalThreadLease::threads,
            );
            let mut pred_engine = self.data.fork_admitted_session();
            let ctx = EvalContext::prepare(self.data, &eval, warmup, fields.clone())?;
            let obs_start = ctx.obs_dates().first().copied().unwrap_or(eval.start);
            let obs_end = ctx
                .obs_dates()
                .last()
                .copied()
                .or(eval.end)
                .unwrap_or(eval.start);
            let extend_for_ema = req.signal_ema_halflife.is_some()
                && ctx.obs_dates().first().is_some_and(|&d| earliest < d);
            let mut leg_eval = eval.clone();
            leg_eval.start = if extend_for_ema { earliest } else { obs_start };
            leg_eval.end = Some(obs_end);
            let mut leg_outputs = Vec::with_capacity(req.leg_sources.len());
            for leg in &req.leg_sources {
                leg_outputs.push(compute_wire_source_signals_on_eval(
                    &mut pred_engine,
                    &leg_eval,
                    leg,
                    &req.blobs,
                    self.lgbm_library_path,
                    threads,
                    stop,
                    1,
                )?);
            }
            let leg_refs: Vec<&DailySignals> = leg_outputs.iter().collect();
            let projection = qsuite_combine::Projection {
                preprocess: req.preprocess,
                sampling: req.sampling,
                signal_ema_halflife: req.signal_ema_halflife,
                post_neutralize: req.post_neutralize,
                feature_neutralize: req.feature_neutralize,
                winsor_clip_sigma: req.winsor_clip_sigma,
                ts_norm_window: req.ts_norm_window,
                ts_zscore_col_indices: req.ts_zscore_col_indices,
            };
            let signals = if extend_for_ema {
                let pred_view = pred_engine.prepare(&DataRequest {
                    eval_start: earliest,
                    eval_end: Some(obs_end),
                    warmup_days: warmup,
                    universe: eval.universe.clone(),
                    benchmark: eval.benchmark,
                    min_list_days: eval.min_list_days,
                    fields,
                    sim_context: None,
                })?;
                predict_precomputed_legs_on_view(
                    pred_view,
                    projection,
                    &leg_refs,
                    &fold_models,
                    || stop.load(Ordering::Acquire),
                )?
            } else {
                predict_precomputed_legs_on_view(
                    ctx.0,
                    projection,
                    &leg_refs,
                    &fold_models,
                    || stop.load(Ordering::Acquire),
                )?
            };
            drop(lease);
            check_stop(stop)?;
            let values = signal_matrix(&ctx, signals);
            let report =
                ctx.evaluate_signal_matrix(&values, &req.factor_expr_hash, warmup, &eval)?;
            check_stop(stop)?;
            let panel_scope = ctx.panel_cache_scope(&eval);
            let mut blobs = Vec::new();
            let (cne5, cne5_warning) = if req.diagnose_cne5 {
                super::cne5::attach_diagnostic(
                    self.data,
                    &eval,
                    req.segment_start,
                    scope.as_deref(),
                    &values,
                    stop,
                    &mut blobs,
                )?
            } else {
                (None, None)
            };
            return Ok(EvalCombineOutput {
                cne5,
                cne5_warning,
                blobs,
                panel_scope,
                report,
            });
        }
        let checked = unify_checked_inputs(&req.inputs, &req.extra_inputs)?;
        let warmup = combine_inference_warmup_for_projection(
            &checked,
            &req.ts_zscore_col_indices,
            req.ts_norm_window,
            req.post_neutralize.as_ref(),
        );
        let fields = combine_fields_for_projection(
            &checked,
            req.post_neutralize.as_ref(),
            req.feature_neutralize.as_ref(),
        );
        check_stop(stop)?;
        let earliest = fold_models.iter().map(|m| m.pred_start).min().unwrap();
        let mut pred_engine = self.data.fork_admitted_session();
        let ctx = EvalContext::prepare(self.data, &eval, warmup, fields.clone())?;
        let lease = self
            .broker
            .map(|broker| broker.lease_external(self.pool.num_threads(), stop))
            .transpose()?;
        let threads = lease.as_ref().map_or_else(
            || self.pool.effective_threads(),
            ExternalThreadLease::threads,
        );
        let projection = qsuite_combine::Projection {
            preprocess: req.preprocess,
            sampling: req.sampling,
            signal_ema_halflife: req.signal_ema_halflife,
            post_neutralize: req.post_neutralize,
            feature_neutralize: req.feature_neutralize,
            winsor_clip_sigma: req.winsor_clip_sigma,
            ts_norm_window: req.ts_norm_window,
            ts_zscore_col_indices: req.ts_zscore_col_indices,
        };
        let mut pred_eval = eval.clone();
        let extend = req.signal_ema_halflife.is_some()
            && ctx.obs_dates().first().is_some_and(|&d| earliest < d);
        let sampling = projection.sampling.clone();
        let mut remap = false;
        if let Some((benchmark, min_list_days)) = req.scope_parent {
            remap = eval.universe != qsuite_eval::UniverseSpec::AllStock
                || eval.benchmark != Some(benchmark)
                || eval.min_list_days != min_list_days;
            pred_eval.universe = qsuite_eval::UniverseSpec::AllStock;
            pred_eval.benchmark = Some(benchmark);
            pred_eval.min_list_days = min_list_days;
        }
        let signals = if extend || remap {
            if extend {
                pred_eval.start = earliest;
            }
            let pred_ctx =
                EvalContext::prepare(&mut pred_engine, &pred_eval, warmup, fields.clone())?;
            predict_on_view_for_window(
                pred_ctx.0,
                eval.start,
                projection,
                &checked,
                &fold_models,
                self.lgbm_library_path,
                Some(threads),
                || stop.load(Ordering::Acquire),
                None,
            )?
        } else {
            predict_on_view_with_progress(
                ctx.0,
                projection,
                &checked,
                &fold_models,
                self.lgbm_library_path,
                Some(threads),
                || stop.load(Ordering::Acquire),
                None,
            )?
        };
        check_stop(stop)?;
        let parent = if remap {
            pred_eval.start = eval.start;
            Some(EvalContext::prepare(
                &mut pred_engine,
                &pred_eval,
                warmup,
                fields,
            )?)
        } else {
            None
        };
        let original = parent
            .as_ref()
            .map(|source| signal_matrix(source, &signals));
        let values = signal_matrix(&ctx, signals);
        let mut report =
            ctx.evaluate_signal_matrix(&values, &req.factor_expr_hash, warmup, &eval)?;
        parent.as_ref().unwrap_or(&ctx).record_scope_coverage(
            &mut report,
            original.as_deref().unwrap_or(&values),
            sampling,
        )?;
        check_stop(stop)?;
        let panel_scope = ctx.panel_cache_scope(&eval);
        let mut blobs = Vec::new();
        let (cne5, cne5_warning) = if req.diagnose_cne5 {
            super::cne5::attach_diagnostic(
                self.data,
                &eval,
                req.segment_start,
                scope.as_deref(),
                &values,
                stop,
                &mut blobs,
            )?
        } else {
            (None, None)
        };
        Ok(EvalCombineOutput {
            cne5,
            cne5_warning,
            blobs,
            panel_scope,
            report,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use qsuite_combine::{CombineError, MAX_FEATURE_THREADS};

    #[test]
    fn combine_feature_budget_caps_worker_lease_and_preserves_fixed_local_budget() {
        let pool = Arc::new(ComputePool::new(MAX_FEATURE_THREADS + 1));
        let broker = Arc::new(ExecutionBroker::new(pool.clone()));
        let stop = AtomicBool::new(false);
        let (threads, lease) = acquire_combine_features(Some(&broker), &pool, 100, &stop).unwrap();
        assert_eq!(threads, Some(MAX_FEATURE_THREADS));
        assert_eq!(pool.effective_threads(), 1);
        drop(lease);
        let (threads, fixed) = acquire_combine_features(None, &pool, 100, &stop).unwrap();
        assert_eq!(threads, Some(MAX_FEATURE_THREADS + 1));
        assert!(fixed.is_none());
        stop.store(true, Ordering::Release);
        assert!(matches!(
            acquire_combine_features(Some(&broker), &pool, 100, &stop),
            Err(CombineError::Cancelled)
        ));
        assert_eq!(pool.effective_threads(), MAX_FEATURE_THREADS + 1);
    }
}
