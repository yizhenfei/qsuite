use super::*;
use qsuite_combine::{predict_on_view_with_runtime, signal_matrix};
use qsuite_eval::{NeutralizedPanel, coarse_screen, exact_rank_corr};
use qsuite_gru::{
    DevicePreference, GruError, GruTrainPhase, decode_gru_models_blob, encode_gru_models_blob,
    gru_inference_warmup, predict_gru_signals_cancellable, run_gru_train_cancellable_with_progress,
};

fn emit_progress(
    on_progress: &mut Option<&mut dyn FnMut(KernelProgress)>,
    stage: &str,
    done: usize,
    total: usize,
    line: String,
    fraction: Option<f64>,
) {
    if let Some(cb) = on_progress.as_deref_mut() {
        cb(KernelProgress {
            stage: Some(stage.to_owned()),
            done,
            total,
            line,
            fraction,
        });
    }
}

impl From<GruError> for ProtoError {
    fn from(error: GruError) -> Self {
        match error {
            GruError::Cancelled => Self::Cancelled,
            GruError::DeviceUnavailable(..) => Self::CapabilityUnavailable(error.to_string()),
            GruError::Eval(e) => Self::Eval(e),
            GruError::Factor(e) => Self::Factor(e),
            GruError::Combine(e) => e.into(),
            _ => Self::Parse(error.to_string()),
        }
    }
}

fn parse_inputs(inputs: &[WireCombineInputFactor]) -> Result<Vec<FactorSpec>, ProtoError> {
    inputs
        .iter()
        .map(|f| Ok(FactorSpec::parse_toml(&f.expr_toml)?))
        .collect()
}

fn gru_signals<'a>(
    data: &'a mut DataEngine,
    eval: &EvalConfig,
    source: &WireBacktestFactorSource,
    blobs: &[u8],
    stop: &AtomicBool,
) -> Result<(EvalContext<'a>, Vec<f64>, usize), ProtoError> {
    let WireBacktestFactorSource::Gru {
        gru_config,
        extra_factors,
        model_blob,
        ..
    } = source
    else {
        return Err(ProtoError::Invalid("expected GRU source"));
    };
    check_stop(stop)?;
    let inputs = parse_inputs(extra_factors)?;
    let extras = inputs
        .iter()
        .map(check_factor)
        .collect::<Result<Vec<_>, _>>()?;
    let warmup = gru_inference_warmup(gru_config, extras.iter().map(|e| e.warmup_days));
    let mut config = gru_config.clone();
    config.gru.device = DevicePreference::Auto;
    let models = decode_gru_models_blob(model_blob.bytes(blobs)?).map_err(GruError::from)?;
    check_stop(stop)?;
    let signals = predict_gru_signals_cancellable(data, eval, &inputs, &config, &models, stop)?;
    check_stop(stop)?;
    let ctx = EvalContext(
        data.resident_view()
            .ok_or(ProtoError::Invalid("missing GRU inference view"))?,
    );
    Ok((ctx, signals, warmup))
}

fn panel(
    data: &mut DataEngine,
    base: &DataView,
    eval: &EvalConfig,
    source: &WireBacktestFactorSource,
    blobs: &[u8],
    library: Option<&Path>,
    stop: &AtomicBool,
) -> Result<NeutralizedPanel, ProtoError> {
    check_stop(stop)?;
    let (ctx, values) = match source {
        WireBacktestFactorSource::Expr { expr_toml } => {
            let checked = check_factor(&FactorSpec::parse_toml(expr_toml)?)?;
            let ctx = EvalContext::prepare(
                data,
                eval,
                checked.warmup_days,
                FieldSet::from_checked(&checked),
            )?;
            let mut values =
                qsuite_factor::evaluate_on_panel(&checked, ctx.panel(), ctx.mask())?.values;
            values.truncate(ctx.obs_dates().len() * ctx.0.securities().len());
            (ctx, values)
        }
        WireBacktestFactorSource::Lgbm {
            preprocess,
            sampling,
            input_exprs,
            fold_models,
            ..
        } => {
            let checked = input_exprs
                .iter()
                .map(|s| check_factor(&FactorSpec::parse_toml(s)?))
                .collect::<Result<Vec<_>, _>>()?;
            let warmup = checked.iter().map(|e| e.warmup_days).max().unwrap_or(0);
            let ctx = EvalContext::prepare(data, eval, warmup, FieldSet::from_batch(&checked))?;
            let signals = predict_on_view_with_runtime(
                ctx.0,
                qsuite_combine::Projection {
                    preprocess: *preprocess,
                    sampling: sampling.clone(),
                },
                &checked,
                fold_models,
                library,
                Some(1),
                || stop.load(Ordering::Acquire),
            )?;
            let values = signal_matrix(&ctx, signals);
            (ctx, values)
        }
        WireBacktestFactorSource::Gru { .. } => {
            let (ctx, values, _) = gru_signals(data, eval, source, blobs, stop)?;
            (ctx, values)
        }
    };
    check_stop(stop)?;
    let aligned = qsuite_eval::aligned_signals(ctx.0, base, &values)?;
    Ok(EvalContext(base).extract_neutralized_panel_from_signals(&aligned, eval)?)
}

impl KernelSession<'_> {
    pub(super) fn run_gru_train(
        &mut self,
        mut req: RunGruTrainRequest,
        stop: &AtomicBool,
        mut on_progress: Option<&mut dyn FnMut(KernelProgress)>,
    ) -> Result<RunGruTrainResponse, ProtoError> {
        req.gru_config.gru.device = req.device_preference;
        let _lease = self.lease_external(1, stop)?;
        let mut forward = |p: qsuite_gru::GruTrainProgress| match p.phase {
            GruTrainPhase::Preparing => {
                emit_progress(
                    &mut on_progress,
                    "gru_preparing",
                    p.completed_fold_seeds,
                    p.total_fold_seeds,
                    format!("准备特征 (种子数 {})", p.seeds_total),
                    Some(p.fraction),
                );
            }
            GruTrainPhase::Training => {
                emit_progress(
                    &mut on_progress,
                    "gru_training",
                    p.completed_fold_seeds,
                    p.total_fold_seeds,
                    format!(
                        "折 {}/{} · 种子 {}/{} ({}) · epoch {}/{}",
                        p.fold_index + 1,
                        p.folds_total.max(1),
                        (p.seed_index + 1).min(p.seeds_total.max(1)),
                        p.seeds_total.max(1),
                        p.seed,
                        p.epoch,
                        p.epochs_total
                    ),
                    Some(p.fraction),
                );
            }
            GruTrainPhase::Predicting => {
                emit_progress(
                    &mut on_progress,
                    "gru_predicting",
                    p.completed_fold_seeds,
                    p.total_fold_seeds,
                    format!(
                        "样本外推理 折 {}/{}",
                        p.fold_index + 1,
                        p.folds_total.max(1)
                    ),
                    Some(p.fraction),
                );
            }
            GruTrainPhase::Evaluating => {
                emit_progress(
                    &mut on_progress,
                    "gru_evaluating",
                    p.completed_fold_seeds,
                    p.total_fold_seeds,
                    "指标评估".into(),
                    Some(p.fraction),
                );
            }
        };
        let out = run_gru_train_cancellable_with_progress(
            self.data,
            &parse_inputs(&req.extra_factors)?,
            &req.eval,
            &req.gru_config,
            None,
            stop,
            Some(&mut forward),
        )?;
        check_stop(stop)?;
        let mut blobs = encode_gru_models_blob(&out.fold_models).map_err(GruError::from)?;
        let model_blob = BlobRef {
            offset: 0,
            len: blobs.len().try_into().map_err(|_| ProtoError::TooLarge)?,
        };
        let fingerprint = if let Some(fp) = req.fingerprint {
            let mut canonical = self.data.fork_admitted_session();
            let base = EvalContext::load(&mut canonical, &req.eval, 0)?;
            let view = self
                .data
                .resident_view()
                .ok_or(ProtoError::Invalid("missing GRU training view"))?;
            let values = qsuite_eval::aligned_signals(view, base.0, &out.oos_signals)?;
            let fingerprint = base.fingerprint_from_signal(&values, 0, &req.eval, &fp)?;
            Some(WireFingerprint::attach(fingerprint, &mut blobs)?)
        } else {
            None
        };
        check_stop(stop)?;
        Ok(RunGruTrainResponse {
            report: out.eval,
            folds: out.folds,
            oos_predicted_cells: out.oos_predicted_cells,
            model_blob,
            fingerprint,
            blobs,
        })
    }

    pub(super) fn eval_gru(
        &mut self,
        req: EvalGruRequest,
        stop: &AtomicBool,
    ) -> Result<EvalGruResponse, ProtoError> {
        let EvalGruRequest {
            eval,
            fp,
            task,
            blobs,
        } = req;
        let sessions = self.data.session_factory();
        let library = self.lgbm_library_path.map(Path::to_owned);
        let output = match task {
            GruEvalTask::Prepare => {
                let ctx = EvalContext::load(self.data, &eval, 0)?;
                EvalGruResponse::Prepared {
                    meta: meta(ctx.0, &eval, &fp),
                    universe_avg: ctx.avg_universe_size(),
                    resolved_end: *ctx
                        .eval_dates()
                        .last()
                        .ok_or(ProtoError::Invalid("missing evaluation dates"))?,
                    data_latest_date: ctx.panel().latest_trade_date,
                    manifest_id: ctx.0.manifest_id.as_str().to_owned(),
                }
            }
            GruEvalTask::Evaluate(source) => {
                let _lease = self.lease_external(1, stop)?;
                let WireBacktestFactorSource::Gru { spec_hash, .. } = source.as_ref() else {
                    return Err(ProtoError::Invalid("expected GRU source"));
                };
                let (ctx, values, warmup) = gru_signals(self.data, &eval, &source, &blobs, stop)?;
                EvalGruResponse::Evaluated(Box::new(
                    ctx.evaluate_signal_matrix(&values, spec_hash, warmup, &eval)?,
                ))
            }
            GruEvalTask::Screen {
                candidate,
                threshold,
                history,
            } => {
                let candidate = candidate.unpack(&blobs)?;
                let base = if history
                    .iter()
                    .any(|(_, r)| matches!(r, GruReference::Source(_)))
                {
                    Some(
                        sessions
                            .open()
                            .prepare_shared(&eval.data_request(0, FieldSet::new())?)?,
                    )
                } else {
                    None
                };
                let (rows, _) = self.pool.evaluate_cancellable(
                    history,
                    stop,
                    move |(id, item), stop| -> Result<_, ProtoError> {
                        check_stop(stop)?;
                        let other = match item {
                            GruReference::Cached(wire) => wire.unpack(&blobs)?,
                            GruReference::Source(source) => {
                                let mut data = sessions.open();
                                let base = base
                                    .as_deref()
                                    .ok_or(ProtoError::Invalid("missing GRU base view"))?;
                                let other = panel(
                                    &mut data,
                                    base,
                                    &eval,
                                    &source,
                                    &blobs,
                                    library.as_deref(),
                                    stop,
                                )?;
                                EvalContext(base).fingerprint_from_panel(&other, &eval, &fp)
                            }
                        };
                        if candidate.fp_config_hash != other.fp_config_hash {
                            return Err(ProtoError::Invalid("GRU fingerprint context mismatch"));
                        }
                        Ok(coarse_screen(&candidate, &[(id, &other)], threshold, &fp)?
                            .first()
                            .map(|hit| hit.id))
                    },
                );
                check_stop(stop)?;
                EvalGruResponse::Screened(
                    rows.into_iter()
                        .filter_map(Result::transpose)
                        .collect::<Result<_, _>>()?,
                )
            }
            GruEvalTask::Exact { candidate, history } => {
                let base = sessions
                    .open()
                    .prepare_shared(&eval.data_request(0, FieldSet::new())?)?;
                let candidate = panel(
                    self.data,
                    &base,
                    &eval,
                    &candidate,
                    &blobs,
                    library.as_deref(),
                    stop,
                )?;
                let (rows, _) = self.pool.evaluate_cancellable(
                    history,
                    stop,
                    move |(id, source), stop| -> Result<_, ProtoError> {
                        let mut data = sessions.open();
                        let other = panel(
                            &mut data,
                            &base,
                            &eval,
                            &source,
                            &blobs,
                            library.as_deref(),
                            stop,
                        )?;
                        check_stop(stop)?;
                        Ok((
                            id,
                            exact_rank_corr(id, &candidate, &other)?.abs_mean_rank_corr,
                        ))
                    },
                );
                check_stop(stop)?;
                EvalGruResponse::Exact(rows.into_iter().collect::<Result<_, _>>()?)
            }
        };
        check_stop(stop)?;
        Ok(output)
    }
}
