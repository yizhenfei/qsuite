use super::*;
use qsuite_combine::{
    CombineInputFactor, CombineRuntimeOptions, CombineShardFinalInput, combine_inference_warmup,
    decode_signals_blob, encode_signals_blob, finalize_combine_shards_with_context,
    predict_on_view_with_context_runtime, prepare_combine_schedule_with_context,
    run_combine_shard_with_context_options, run_combine_with_context_options, signal_matrix,
};
use qsuite_core::TradeDate;

fn combine_inference_fields(
    checked: &[CheckedFactor],
    context_checked: &[CheckedFactor],
) -> FieldSet {
    let mut fields = qsuite_combine::combine_fields(checked);
    for c in context_checked {
        for &f in FieldSet::from_checked(c).iter() {
            fields.insert(f);
        }
    }
    fields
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
    let mut calendar = EvalConfig::new(TradeDate::from_ymd(1990, 1, 1).expect("calendar start"));
    calendar.universe = qsuite_eval::UniverseSpec::AllStock;
    let mut req = calendar.data_request(0, FieldSet::new())?;
    req.sim_context = None;
    let dates = &data.prepare(&req)?.eval_dates;
    if dates.len() < 3 {
        return Err(ProtoError::Parse(
            "evaluation requires three trading days".into(),
        ));
    }
    let latest = *dates.last().unwrap();
    config.start = dates[1].max(start);
    config.end = Some(end.unwrap_or(latest).min(latest));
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
        let context_inputs = parse_combine_inputs(req.context_inputs)?;
        let info = prepare_combine_schedule_with_context(
            self.data,
            &inputs,
            &context_inputs,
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
        let inputs = parse_combine_inputs(req.inputs)?;
        let context_inputs = parse_combine_inputs(req.context_inputs)?;
        let scratch_ref = self.scratch.as_deref();
        let options = self.combine_runtime_options();
        let (panel_scope, mut report) = run_combine_with_context_options(
            self.data,
            &inputs,
            &context_inputs,
            &eval,
            &req.combine_config,
            self.lgbm_library_path,
            || {
                let lease = self
                    .broker
                    .map(|b| b.lease_external(self.pool.num_threads(), stop))
                    .transpose()
                    .map_err(|_| qsuite_combine::CombineError::Cancelled)?;
                let threads = lease.as_ref().map_or_else(
                    || self.pool.effective_threads(),
                    ExternalThreadLease::threads,
                );
                Ok((Some(threads), lease))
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
        let blobs = qsuite_factor_types::combine::encode_fold_models_blob(&fold_models)
            .map_err(|e| ProtoError::Parse(e.to_string()))?;
        let model_sha256 = sha256_hex(&blobs);
        let model_blob = BlobRef {
            offset: 0,
            len: u32::try_from(blobs.len()).map_err(|_| ProtoError::TooLarge)?,
        };
        Ok(RunCombineOutput {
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
        let context_inputs = parse_combine_inputs(req.context_inputs)?;
        let scratch_ref = self.scratch.as_deref();
        let options = self.combine_runtime_options();
        let shard = run_combine_shard_with_context_options(
            self.data,
            &inputs,
            &context_inputs,
            &eval,
            &req.combine_config,
            self.lgbm_library_path,
            req.fold_start..req.fold_end,
            || {
                let lease = self
                    .broker
                    .map(|b| b.lease_external(self.pool.num_threads(), stop))
                    .transpose()
                    .map_err(|_| qsuite_combine::CombineError::Cancelled)?;
                let threads = lease.as_ref().map_or_else(
                    || self.pool.effective_threads(),
                    ExternalThreadLease::threads,
                );
                Ok((Some(threads), lease))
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
            context_factors: shard.context_factors,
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
        let context_inputs = parse_combine_inputs(req.context_inputs)?;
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
        let (panel_scope, mut report) = finalize_combine_shards_with_context(
            self.data,
            &inputs,
            &context_inputs,
            &eval,
            &req.combine_config,
            req.factors,
            req.context_factors,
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
        let blobs = qsuite_factor_types::combine::encode_fold_models_blob(&fold_models)
            .map_err(|e| ProtoError::Parse(e.to_string()))?;
        let model_sha256 = sha256_hex(&blobs);
        let model_blob = BlobRef {
            offset: 0,
            len: u32::try_from(blobs.len()).map_err(|_| ProtoError::TooLarge)?,
        };
        Ok(RunCombineOutput {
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
        let checked = req
            .inputs
            .iter()
            .map(|f| check_factor(&FactorSpec::parse_toml(&f.expr_toml)?))
            .collect::<Result<Vec<_>, _>>()?;
        let context_checked = req
            .context_inputs
            .iter()
            .map(|f| check_factor(&FactorSpec::parse_toml(&f.expr_toml)?))
            .collect::<Result<Vec<_>, _>>()?;
        let warmup = combine_inference_warmup(&checked, &context_checked, req.ts_norm_window);
        let fields = combine_inference_fields(&checked, &context_checked);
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
            winsor_clip_sigma: req.winsor_clip_sigma,
            ts_norm_window: req.ts_norm_window,
        };
        let signals = if req.signal_ema_halflife.is_some()
            && ctx.obs_dates().first().is_some_and(|&d| earliest < d)
        {
            let mut pred_eval = eval.clone();
            pred_eval.start = earliest;
            let pred_ctx = EvalContext::prepare(&mut pred_engine, &pred_eval, warmup, fields)?;
            predict_on_view_with_context_runtime(
                pred_ctx.0,
                projection,
                &checked,
                &context_checked,
                &fold_models,
                self.lgbm_library_path,
                Some(threads),
                || stop.load(Ordering::Acquire),
            )?
        } else {
            predict_on_view_with_context_runtime(
                ctx.0,
                projection,
                &checked,
                &context_checked,
                &fold_models,
                self.lgbm_library_path,
                Some(threads),
                || stop.load(Ordering::Acquire),
            )?
        };
        check_stop(stop)?;
        let values = signal_matrix(&ctx, signals);
        let report = ctx.evaluate_signal_matrix(&values, &req.factor_expr_hash, warmup, &eval)?;
        check_stop(stop)?;
        Ok(EvalCombineOutput {
            panel_scope: ctx.panel_cache_scope(&eval),
            report,
        })
    }
}
