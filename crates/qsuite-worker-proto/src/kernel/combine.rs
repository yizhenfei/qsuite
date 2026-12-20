use super::*;
use qsuite_combine::{
    CombineInputFactor, predict_on_view_with_runtime, run_combine_with_lease_and_scratch,
    signal_matrix,
};
use qsuite_core::TradeDate;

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
        let inputs = req
            .inputs
            .into_iter()
            .map(|f| {
                Ok(CombineInputFactor {
                    id: f.id,
                    name: f.name,
                    spec: FactorSpec::parse_toml(&f.expr_toml)?,
                })
            })
            .collect::<Result<Vec<_>, ProtoError>>()?;
        let scratch_ref = self.scratch.as_deref();
        let (panel_scope, mut report) = run_combine_with_lease_and_scratch(
            self.data,
            &inputs,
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
    pub(super) fn eval_lgbm(
        &mut self,
        req: EvalLgbmRequest,
        stop: &AtomicBool,
    ) -> Result<EvalLgbmOutput, ProtoError> {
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
        let warmup = checked.iter().map(|f| f.warmup_days).max().unwrap_or(0);
        check_stop(stop)?;
        let earliest = fold_models.iter().map(|m| m.pred_start).min().unwrap();
        let mut pred_engine = self.data.fork_admitted_session();
        let ctx = EvalContext::prepare(
            self.data,
            &eval,
            warmup,
            qsuite_combine::combine_fields(&checked),
        )?;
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
        };
        let signals = if req.signal_ema_halflife.is_some()
            && ctx.obs_dates().first().is_some_and(|&d| earliest < d)
        {
            let mut pred_eval = eval.clone();
            pred_eval.start = earliest;
            let pred_ctx = EvalContext::prepare(
                &mut pred_engine,
                &pred_eval,
                warmup,
                qsuite_combine::combine_fields(&checked),
            )?;
            predict_on_view_with_runtime(
                pred_ctx.0,
                projection,
                &checked,
                &fold_models,
                self.lgbm_library_path,
                Some(threads),
                || stop.load(Ordering::Acquire),
            )?
        } else {
            predict_on_view_with_runtime(
                ctx.0,
                projection,
                &checked,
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
        Ok(EvalLgbmOutput {
            panel_scope: ctx.panel_cache_scope(&eval),
            report,
        })
    }
}
