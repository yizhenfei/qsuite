use super::*;
use qsuite_combine::{
    CombineInputFactor, CombineRuntimeOptions, CombineShardFinalInput, CombineSlice,
    combine_fields_for_projection, combine_inference_warmup_for_projection, decode_signals_blob,
    encode_signals_blob, finalize_combine_shards_with_extra, predict_on_view_with_progress,
    prepare_combine_schedule_with_extra, run_combine_shard_with_extra_options,
    run_combine_with_extra_options, signal_matrix,
};
use qsuite_core::TradeDate;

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
        let inputs = parse_combine_inputs(req.inputs)?;
        let extra_inputs = parse_combine_inputs(req.extra_inputs)?;
        let slices = parse_slices(req.factor_set_slices);
        let scratch_ref = self.scratch.as_deref();
        let options = self.combine_runtime_options();
        let (panel_scope, mut report) = run_combine_with_extra_options(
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
        let (panel_scope, mut report) = finalize_combine_shards_with_extra(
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
        if req
            .post_neutralize
            .as_ref()
            .is_some_and(|p| p.validate().is_err())
        {
            return Err(ProtoError::Invalid("invalid combine post_neutralize"));
        }
        let checked = unify_checked_inputs(&req.inputs, &req.extra_inputs)?;
        let warmup = combine_inference_warmup_for_projection(
            &checked,
            &req.ts_zscore_col_indices,
            req.ts_norm_window,
            req.post_neutralize.as_ref(),
        );
        let fields = combine_fields_for_projection(&checked, req.post_neutralize.as_ref());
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
            winsor_clip_sigma: req.winsor_clip_sigma,
            ts_norm_window: req.ts_norm_window,
            ts_zscore_col_indices: req.ts_zscore_col_indices,
        };
        let signals = if req.signal_ema_halflife.is_some()
            && ctx.obs_dates().first().is_some_and(|&d| earliest < d)
        {
            let mut pred_eval = eval.clone();
            pred_eval.start = earliest;
            let pred_ctx = EvalContext::prepare(&mut pred_engine, &pred_eval, warmup, fields)?;
            predict_on_view_with_progress(
                pred_ctx.0,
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
        let values = signal_matrix(&ctx, signals);
        let report = ctx.evaluate_signal_matrix(&values, &req.factor_expr_hash, warmup, &eval)?;
        check_stop(stop)?;
        Ok(EvalCombineOutput {
            panel_scope: ctx.panel_cache_scope(&eval),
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
