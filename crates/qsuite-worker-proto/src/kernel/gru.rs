use super::*;
use qsuite_combine::{decode_signals_blob, encode_signals_blob, signal_matrix};
use qsuite_eval::coarse_screen;
use qsuite_gru::{
    DevicePreference, GruError, GruRuntimeOptions, GruShardFinalInput, GruSlice, GruTrainConfig,
    GruTrainOutput, GruTrainPhase, decode_gru_models_blob, encode_gru_models_blob,
    finalize_gru_shards_with_slices, gru_inference_warmup, is_cpu_device,
    predict_gru_signals_cancellable, prepare_gru_schedule_with_slices, run_gru_shard_observed,
    run_gru_train_observed,
};
use std::{
    sync::{MutexGuard, OnceLock},
    thread::{self, ThreadId},
};

// A ComputePool job handles one pair. Keep the scratch with the executing
// thread across jobs, only for the lifetime of this request's batch closure.
// The pool's active limit may change, but its set of threads is fixed.
struct PairWorkers<F> {
    slots: Vec<OnceLock<(ThreadId, Mutex<F>)>>,
    init: fn() -> F,
}

impl<F> PairWorkers<F> {
    fn new(pool: &ComputePool, jobs: usize, init: fn() -> F) -> Self {
        Self {
            slots: (0..pool.num_threads().min(jobs))
                .map(|_| OnceLock::new())
                .collect(),
            init,
        }
    }

    fn current(&self) -> MutexGuard<'_, F> {
        let id = thread::current().id();
        for slot in &self.slots {
            let (owner, evaluator) = slot.get_or_init(|| (id, Mutex::new((self.init)())));
            if *owner == id {
                // Only the owner accesses its evaluator. The mutex provides
                // safe interior mutability without waiting on another pair.
                return evaluator.try_lock().expect("exclusive pool worker");
            }
        }
        unreachable!("at most one worker per pool thread and per job")
    }
}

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

pub(crate) fn resolve_gru_slices(
    extra_factors: &[WireCombineInputFactor],
    wire_slices: &[WireFactorSetSlice],
) -> Result<Vec<GruSlice>, ProtoError> {
    if wire_slices.is_empty() {
        return Ok(Vec::new());
    }
    let mut id_to_pos = std::collections::HashMap::with_capacity(extra_factors.len());
    for (idx, f) in extra_factors.iter().enumerate() {
        if let Some(id) = f.id {
            id_to_pos.entry(id).or_insert(idx);
        }
    }
    let mut out = Vec::with_capacity(wire_slices.len());
    for slice in wire_slices {
        let mut indices = Vec::with_capacity(slice.factor_ids.len());
        let mut seen = std::collections::BTreeSet::new();
        for &fid in &slice.factor_ids {
            let &pos = id_to_pos.get(&fid).ok_or(ProtoError::Invalid(
                "GRU factor_set_slice references unknown factor",
            ))?;
            let idx = u16::try_from(pos)
                .map_err(|_| ProtoError::Invalid("GRU extra factor index exceeds u16"))?;
            if seen.insert(idx) {
                indices.push(idx);
            }
        }
        out.push(GruSlice {
            slice_seq: slice.slice_seq,
            effective_date: slice.effective_date,
            extra_indices: indices,
        });
    }
    Ok(out)
}

fn gru_signals<'a>(
    data: &'a mut DataEngine,
    eval: &EvalConfig,
    source: &WireFactorSource,
    blobs: &[u8],
    stop: &AtomicBool,
) -> Result<(EvalContext<'a>, Vec<f64>, usize), ProtoError> {
    let WireFactorSource::Gru {
        gru_config,
        extra_factors,
        model_sha256,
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
    let raw_model = model_blob.bytes(blobs)?;
    verify_blob_sha256(raw_model, model_sha256)?;
    let models = decode_gru_models_blob(raw_model).map_err(GruError::from)?;
    check_stop(stop)?;
    let signals = predict_gru_signals_cancellable(data, eval, &inputs, &config, &models, stop)?;
    check_stop(stop)?;
    let ctx = EvalContext(
        data.resident_view()
            .ok_or(ProtoError::Invalid("missing GRU inference view"))?,
    );
    Ok((ctx, signals, warmup))
}

pub(super) fn corr_panel_cache_key(
    source: &WireFactorSource,
    blobs: &[u8],
) -> Result<String, ProtoError> {
    match source {
        WireFactorSource::Expr { expr_toml } => Ok(expr_toml.clone()),
        WireFactorSource::Combine {
            model_kind,
            preprocess,
            sampling,
            signal_ema_halflife,
            post_neutralize,
            winsor_clip_sigma,
            train_universe,
            train_benchmark,
            train_min_list_days,
            input_exprs,
            extra_exprs,
            ts_norm_window,
            ts_zscore_col_indices,
            model_sha256,
            model_blob,
        } => {
            let model_bytes = model_blob.bytes(blobs)?;
            verify_blob_sha256(model_bytes, model_sha256)?;
            let raw = serde_json::to_vec(&(
                model_kind,
                preprocess,
                sampling,
                signal_ema_halflife,
                post_neutralize,
                winsor_clip_sigma,
                train_universe,
                train_benchmark,
                train_min_list_days,
                input_exprs,
                extra_exprs,
                ts_norm_window,
                ts_zscore_col_indices,
                model_sha256,
            ))?;
            Ok(format!("combine_v1:{}", sha256_hex(&raw)))
        }
        WireFactorSource::Gru {
            spec_hash,
            train_universe,
            train_benchmark,
            train_min_list_days,
            gru_config,
            extra_factors,
            model_sha256,
            model_blob,
        } => {
            let model_bytes = model_blob.bytes(blobs)?;
            verify_blob_sha256(model_bytes, model_sha256)?;
            let raw = serde_json::to_vec(&(
                spec_hash,
                train_universe,
                train_benchmark,
                train_min_list_days,
                gru_config,
                extra_factors,
                model_sha256,
            ))?;
            Ok(format!("gru_v1:{}", sha256_hex(&raw)))
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "the signal source, model data, observation grid, and projection share a single worker lifetime"
)]
fn project_source<T>(
    data: &mut DataEngine,
    base: &DataView,
    eval: &EvalConfig,
    source: &WireFactorSource,
    blobs: &[u8],
    library: Option<&Path>,
    clip_pre_fold: bool,
    stop: &AtomicBool,
    project: impl FnOnce(&[f64]) -> Result<T, qsuite_eval::EvalError>,
) -> Result<T, ProtoError> {
    check_stop(stop)?;
    let view;
    let (ctx, values) = match source {
        WireFactorSource::Expr { expr_toml } => {
            let checked = check_factor(&FactorSpec::parse_toml(expr_toml)?)?;
            view = data.prepare_projection_shared(
                &eval.signal_data_request(checked.warmup_days, FieldSet::from_checked(&checked))?,
            )?;
            let ctx = EvalContext(&view);
            let mut values =
                qsuite_factor::evaluate_on_panel(&checked, ctx.panel(), ctx.mask())?.values;
            values.truncate(ctx.obs_dates().len() * ctx.0.securities().len());
            (ctx, values)
        }
        WireFactorSource::Combine {
            preprocess,
            sampling,
            signal_ema_halflife,
            post_neutralize,
            winsor_clip_sigma,
            input_exprs,
            extra_exprs,
            ts_norm_window,
            ts_zscore_col_indices,
            model_sha256,
            model_blob,
            ..
        } => {
            source.validate_combine_projection()?;
            let model_bytes = model_blob.bytes(blobs)?;
            verify_blob_sha256(model_bytes, model_sha256)?;
            let fold_models = qsuite_combine::decode_fold_models_blob(model_bytes)
                .map_err(|e| ProtoError::Parse(e.to_string()))?;
            let mut unified_checked = input_exprs
                .iter()
                .chain(extra_exprs.iter())
                .map(|s| check_factor(&FactorSpec::parse_toml(s)?))
                .collect::<Result<Vec<_>, _>>()?;
            let warmup = qsuite_combine::combine_inference_warmup_for_projection(
                &unified_checked,
                ts_zscore_col_indices,
                *ts_norm_window,
                post_neutralize.as_ref(),
            );
            let fields = qsuite_combine::combine_fields_for_projection(
                &unified_checked,
                post_neutralize.as_ref(),
            );
            let mut pred_engine = data.fork_admitted_session();
            let ctx = EvalContext::prepare(data, eval, warmup, fields.clone())?;
            let earliest = fold_models
                .iter()
                .map(|m| m.pred_start)
                .min()
                .ok_or(ProtoError::Invalid("empty LGBM fold models"))?;
            let projection = qsuite_combine::Projection {
                preprocess: *preprocess,
                sampling: sampling.clone(),
                signal_ema_halflife: *signal_ema_halflife,
                post_neutralize: post_neutralize.clone(),
                winsor_clip_sigma: *winsor_clip_sigma,
                ts_norm_window: *ts_norm_window,
                ts_zscore_col_indices: ts_zscore_col_indices.clone(),
            };
            let mut signals = if signal_ema_halflife.is_some()
                && ctx.obs_dates().first().is_some_and(|&d| earliest < d)
            {
                let mut pred_eval = eval.clone();
                pred_eval.start = earliest;
                let pred_ctx = EvalContext::prepare(&mut pred_engine, &pred_eval, warmup, fields)?;
                qsuite_combine::predict_on_view_with_progress(
                    pred_ctx.0,
                    projection,
                    &unified_checked,
                    &fold_models,
                    library,
                    Some(1),
                    || stop.load(Ordering::Acquire),
                    None,
                )?
            } else {
                qsuite_combine::predict_on_view_with_progress(
                    ctx.0,
                    projection,
                    &unified_checked,
                    &fold_models,
                    library,
                    Some(1),
                    || stop.load(Ordering::Acquire),
                    None,
                )?
            };
            let _ = &mut unified_checked;
            if clip_pre_fold {
                signals.retain(|&date, _| date >= earliest);
            }
            let values = signal_matrix(&ctx, signals);
            (ctx, values)
        }
        WireFactorSource::Gru { .. } => {
            let (ctx, values, _) = gru_signals(data, eval, source, blobs, stop)?;
            (ctx, values)
        }
    };
    check_stop(stop)?;
    let aligned = qsuite_eval::aligned_signals(ctx.0, base, &values)?;
    Ok(project(&aligned)?)
}

impl KernelSession<'_> {
    pub(super) fn gru_runtime_options(&self, threads: usize) -> GruRuntimeOptions {
        match self.gru_memory_limit_bytes {
            Some(limit) => GruRuntimeOptions {
                compute_threads: Some(threads.max(1)),
                train_memory_budget_bytes: limit,
            },
            None => GruRuntimeOptions {
                compute_threads: Some(threads.max(1)),
                ..GruRuntimeOptions::default()
            },
        }
    }

    fn validate_gru_models_blob(
        gru_config: &GruTrainConfig,
        extra_factors: &[WireCombineInputFactor],
        fold_models: &[qsuite_gru::GruModelEntry],
    ) -> Result<Vec<u8>, ProtoError> {
        let extra_checked = parse_inputs(extra_factors)?
            .iter()
            .map(check_factor)
            .collect::<Result<Vec<_>, _>>()?;
        let builtin_count = match gru_config.feature_set {
            qsuite_gru::BuiltinFeatureSet::None => 0,
            qsuite_gru::BuiltinFeatureSet::OhlcvBasic => {
                qsuite_gru::features::OHLCV_BASIC_FEATURES.len()
            }
            qsuite_gru::BuiltinFeatureSet::PriceVolumeStd => {
                qsuite_gru::features::OHLCV_BASIC_FEATURES.len()
                    + qsuite_gru::features::PRICE_VOLUME_EXTRA_FEATURES.len()
            }
        };
        let cpu_dev = qsuite_gru::resolve_device(DevicePreference::Cpu)?;
        for model in fold_models {
            if model.safetensors_bytes.is_empty() {
                return Err(ProtoError::Invalid("empty trained GRU weights"));
            }
            let extra_len = match &model.active_extra_indices {
                Some(indices) => {
                    if indices
                        .iter()
                        .any(|&idx| usize::from(idx) >= extra_checked.len())
                    {
                        return Err(ProtoError::Invalid(
                            "GRU model active_extra_indices out of bounds",
                        ));
                    }
                    indices.len()
                }
                None => extra_checked.len(),
            };
            let feature_count = builtin_count + extra_len;
            if feature_count == 0 {
                return Err(ProtoError::Invalid("GRU model has zero features"));
            }
            qsuite_gru::GruModel::from_bytes(
                feature_count,
                &gru_config.gru,
                &model.safetensors_bytes,
                &cpu_dev,
            )?;
        }
        let blobs = encode_gru_models_blob(fold_models).map_err(GruError::from)?;
        let decoded_check = decode_gru_models_blob(&blobs).map_err(GruError::from)?;
        if decoded_check.len() != fold_models.len() {
            return Err(ProtoError::Invalid("GRU model round-trip count mismatch"));
        }
        Ok(blobs)
    }

    fn package_gru_train_response(
        &mut self,
        eval: &EvalConfig,
        gru_config: &GruTrainConfig,
        extra_factors: &[WireCombineInputFactor],
        fingerprint: Option<FingerprintConfig>,
        out: GruTrainOutput,
        stop: &AtomicBool,
    ) -> Result<RunGruTrainResponse, ProtoError> {
        let mut blobs =
            Self::validate_gru_models_blob(gru_config, extra_factors, &out.fold_models)?;
        let model_sha256 = sha256_hex(&blobs);
        let model_blob = BlobRef {
            offset: 0,
            len: blobs.len().try_into().map_err(|_| ProtoError::TooLarge)?,
        };
        let fingerprint = if let Some(fp) = fingerprint {
            let mut canonical = self.data.fork_admitted_session();
            let base = EvalContext::load(&mut canonical, eval, 0)?;
            let view = self
                .data
                .resident_view()
                .ok_or(ProtoError::Invalid("missing GRU training view"))?;
            let values = qsuite_eval::aligned_signals(view, base.0, &out.oos_signals)?;
            let fingerprint = base.fingerprint_from_signal(&values, 0, eval, &fp)?;
            Some(WireFingerprint::attach(fingerprint, &mut blobs)?)
        } else {
            None
        };
        check_stop(stop)?;
        Ok(RunGruTrainResponse {
            report: out.eval,
            folds: out.folds,
            oos_predicted_cells: out.oos_predicted_cells,
            model_sha256,
            model_blob,
            fingerprint,
            blobs,
        })
    }

    fn forward_gru_progress<'a>(
        on_progress: &'a mut Option<&mut dyn FnMut(KernelProgress)>,
        global_folds_total: Option<usize>,
    ) -> impl FnMut(qsuite_gru::GruTrainProgress) + 'a {
        move |p: qsuite_gru::GruTrainProgress| {
            let display_folds_total = global_folds_total
                .unwrap_or(p.folds_total)
                .max(p.folds_total)
                .max(p.fold_index.saturating_add(1))
                .max(1);
            match p.phase {
                GruTrainPhase::Preparing => {
                    emit_progress(
                        on_progress,
                        "gru_preparing",
                        p.completed_fold_seeds,
                        p.total_fold_seeds,
                        format!("准备特征 (种子数 {})", p.seeds_total),
                        Some(p.fraction),
                    );
                }
                GruTrainPhase::Training => {
                    emit_progress(
                        on_progress,
                        "gru_training",
                        p.completed_fold_seeds,
                        p.total_fold_seeds,
                        format!(
                            "折 {}/{} · 种子 {}/{} ({}) · epoch {}/{}",
                            p.fold_index + 1,
                            display_folds_total,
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
                        on_progress,
                        "gru_predicting",
                        p.completed_fold_seeds,
                        p.total_fold_seeds,
                        format!("样本外推理 折 {}/{}", p.fold_index + 1, display_folds_total),
                        Some(p.fraction),
                    );
                }
                GruTrainPhase::Evaluating => {
                    emit_progress(
                        on_progress,
                        "gru_evaluating",
                        p.completed_fold_seeds,
                        p.total_fold_seeds,
                        "指标评估".into(),
                        Some(p.fraction),
                    );
                }
            }
        }
    }

    pub(super) fn prepare_gru(
        &mut self,
        mut req: PrepareGruRequest,
        stop: &AtomicBool,
    ) -> Result<PrepareGruOutput, ProtoError> {
        check_stop(stop)?;
        req.gru_config.gru.device = req.device_preference;
        let slices = resolve_gru_slices(&req.extra_factors, &req.factor_set_slices)?;
        let info = prepare_gru_schedule_with_slices(
            self.data,
            &parse_inputs(&req.extra_factors)?,
            &slices,
            &req.eval,
            &req.gru_config,
            stop,
        )?;
        check_stop(stop)?;
        Ok(PrepareGruOutput {
            total_folds: info.total_folds,
            obs_days: info.obs_days,
            securities_count: info.securities_count,
            feature_count: info.feature_count,
            spec_hash: info.spec_hash,
        })
    }

    fn gru_lease(
        &self,
        desired: usize,
        stop: &AtomicBool,
        probe: Option<&mut crate::observe::Probe>,
    ) -> Result<Option<ExternalThreadLease>, ProtoError> {
        let mut probe = probe.filter(|p| p.gru.is_some());
        if let Some(p) = probe.as_deref_mut() {
            p.lease = Some(
                serde_json::json!({"desired":desired,"status":if self.broker.is_some(){"not_granted"}else{"no_broker"}}),
            );
        }
        self.broker
            .map(|broker| broker.lease_observed(desired, stop, probe))
            .transpose()
    }

    pub(super) fn run_gru_train(
        &mut self,
        mut req: RunGruTrainRequest,
        stop: &AtomicBool,
        mut on_progress: Option<&mut dyn FnMut(KernelProgress)>,
        probe: Option<&mut crate::observe::Probe>,
    ) -> Result<RunGruTrainResponse, ProtoError> {
        req.gru_config.gru.device = req.device_preference;
        let is_cpu = is_cpu_device(req.device_preference)?;
        let desired = if is_cpu {
            gru_train_cpu_threads(&req.eval, &req.gru_config, self.pool.num_threads())
        } else {
            1
        };
        let mut probe = probe;
        let lease = self.gru_lease(desired, stop, probe.as_deref_mut())?;
        let leased_threads = lease.as_ref().map_or(desired, ExternalThreadLease::threads);
        let options = self.gru_runtime_options(leased_threads);
        let slices = resolve_gru_slices(&req.extra_factors, &req.factor_set_slices)?;
        let out = {
            let mut forward = Self::forward_gru_progress(&mut on_progress, None);
            run_gru_train_observed(
                self.data,
                &parse_inputs(&req.extra_factors)?,
                &slices,
                req.fold_index_offset,
                &req.eval,
                &req.gru_config,
                None,
                options,
                stop,
                Some(&mut forward),
                probe.and_then(|p| p.gru.as_ref()),
            )?
        };
        check_stop(stop)?;
        self.package_gru_train_response(
            &req.eval,
            &req.gru_config,
            &req.extra_factors,
            req.fingerprint,
            out,
            stop,
        )
    }

    pub(super) fn run_gru_shard(
        &mut self,
        mut req: RunGruShardRequest,
        stop: &AtomicBool,
        mut on_progress: Option<&mut dyn FnMut(KernelProgress)>,
        probe: Option<&mut crate::observe::Probe>,
    ) -> Result<RunGruShardOutput, ProtoError> {
        req.gru_config.gru.device = req.device_preference;
        let is_cpu = is_cpu_device(req.device_preference)?;
        let desired = if is_cpu {
            gru_shard_cpu_threads(
                req.fold_start,
                req.fold_end,
                &req.gru_config,
                self.pool.num_threads(),
            )
        } else {
            1
        };
        let mut probe = probe;
        let lease = self.gru_lease(desired, stop, probe.as_deref_mut())?;
        let leased_threads = lease.as_ref().map_or(desired, ExternalThreadLease::threads);
        let options = self.gru_runtime_options(leased_threads);
        let slices = resolve_gru_slices(&req.extra_factors, &req.factor_set_slices)?;
        let shard = {
            let mut forward = Self::forward_gru_progress(&mut on_progress, Some(req.total_folds));
            run_gru_shard_observed(
                self.data,
                &parse_inputs(&req.extra_factors)?,
                &slices,
                req.fold_index_offset,
                &req.eval,
                &req.gru_config,
                req.fold_start..req.fold_end,
                req.total_folds,
                options,
                stop,
                Some(&mut forward),
                probe.and_then(|p| p.gru.as_ref()),
            )?
        };
        check_stop(stop)?;
        let model_bytes = Self::validate_gru_models_blob(
            &req.gru_config,
            &req.extra_factors,
            &shard.fold_models,
        )?;
        let signal_bytes = encode_signals_blob(&shard.oos_signals_slice)
            .map_err(|e| ProtoError::Parse(e.to_string()))?;
        let model_sha256 = sha256_hex(&model_bytes);
        let signal_sha256 = sha256_hex(&signal_bytes);
        let model_len = u32::try_from(model_bytes.len()).map_err(|_| ProtoError::TooLarge)?;
        let signal_offset = u32::try_from(model_bytes.len()).map_err(|_| ProtoError::TooLarge)?;
        let signal_len = u32::try_from(signal_bytes.len()).map_err(|_| ProtoError::TooLarge)?;
        let mut blobs = Vec::with_capacity(model_bytes.len().saturating_add(signal_bytes.len()));
        blobs.extend_from_slice(&model_bytes);
        blobs.extend_from_slice(&signal_bytes);
        Ok(RunGruShardOutput {
            fold_start: shard.fold_start,
            fold_end: shard.fold_end,
            oos_row_start: shard.oos_row_start,
            oos_row_end: shard.oos_row_end,
            securities_count: shard.securities_count,
            oos_predicted_cells: shard.oos_predicted_cells,
            spec_hash: shard.spec_hash,
            folds: shard.folds,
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

    pub(super) fn finalize_gru(
        &mut self,
        mut req: FinalizeGruRequest,
        stop: &AtomicBool,
    ) -> Result<RunGruTrainResponse, ProtoError> {
        check_stop(stop)?;
        req.gru_config.gru.device = req.device_preference;
        let mut decoded = Vec::with_capacity(req.shards.len());
        for part in req.shards {
            check_stop(stop)?;
            let model_bytes = part.model_blob.bytes(&req.blobs)?;
            verify_blob_sha256(model_bytes, &part.model_sha256)?;
            let fold_models = decode_gru_models_blob(model_bytes).map_err(GruError::from)?;
            let signal_bytes = part.signal_blob.bytes(&req.blobs)?;
            verify_blob_sha256(signal_bytes, &part.signal_sha256)?;
            let expected_len = part
                .oos_row_end
                .checked_sub(part.oos_row_start)
                .and_then(|rows| rows.checked_mul(part.securities_count))
                .ok_or(ProtoError::Invalid("GRU shard signal dimensions overflow"))?;
            let oos_signals_slice = decode_signals_blob(signal_bytes, expected_len)
                .map_err(|e| ProtoError::Parse(e.to_string()))?;
            decoded.push(GruShardFinalInput {
                fold_start: part.fold_start,
                fold_end: part.fold_end,
                oos_row_start: part.oos_row_start,
                oos_row_end: part.oos_row_end,
                securities_count: part.securities_count,
                oos_predicted_cells: part.oos_predicted_cells,
                folds: part.folds,
                fold_models,
                oos_signals_slice,
            });
        }
        let slices = resolve_gru_slices(&req.extra_factors, &req.factor_set_slices)?;
        let out = finalize_gru_shards_with_slices(
            self.data,
            &parse_inputs(&req.extra_factors)?,
            &slices,
            req.fold_index_offset,
            &req.eval,
            &req.gru_config,
            None,
            decoded,
            stop,
        )?;
        check_stop(stop)?;
        self.package_gru_train_response(
            &req.eval,
            &req.gru_config,
            &req.extra_factors,
            req.fingerprint,
            out,
            stop,
        )
    }

    #[cfg(test)]
    pub(super) fn eval_gru(
        &mut self,
        req: EvalGruRequest,
        stop: &AtomicBool,
    ) -> Result<EvalGruResponse, ProtoError> {
        self.eval_gru_observed(req, stop, None, None)
    }

    pub(super) fn eval_gru_observed(
        &mut self,
        req: EvalGruRequest,
        stop: &AtomicBool,
        probe: Option<&mut crate::observe::Probe>,
        admission: Option<&ChunkAdmission>,
    ) -> Result<EvalGruResponse, ProtoError> {
        let mut rc = probe.and_then(|p| p.rank_corr.as_mut());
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
                    data_latest_date: ctx.panel().latest_trade_date(),
                    manifest_id: ctx.0.manifest_id.as_str().to_owned(),
                }
            }
            GruEvalTask::Evaluate(source) => {
                let _lease = self.lease_external(1, stop)?;
                let WireFactorSource::Gru { spec_hash, .. } = source.as_ref() else {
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
                for (_, item) in &history {
                    if let GruReference::Source(source) = item {
                        source.validate_combine_projection()?;
                    }
                }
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
                let mut gru_history = Vec::new();
                let mut pool_history = Vec::new();
                for (pos, (id, item)) in history.into_iter().enumerate() {
                    if matches!(
                        &item,
                        GruReference::Source(s) if matches!(s.as_ref(), WireFactorSource::Gru { .. })
                    ) {
                        gru_history.push((pos, id, item));
                    } else {
                        pool_history.push((pos, id, item));
                    }
                }
                let mut ordered: Vec<Option<Option<i64>>> =
                    vec![None; gru_history.len() + pool_history.len()];
                if !gru_history.is_empty() {
                    let lease = self.lease_external(1, stop)?;
                    for (pos, id, item) in gru_history {
                        check_stop(stop)?;
                        let GruReference::Source(source) = item else {
                            unreachable!("gru_history contains only Gru sources");
                        };
                        let mut data = sessions.open();
                        let base_view = base
                            .as_deref()
                            .ok_or(ProtoError::Invalid("missing GRU base view"))?;
                        let other = project_source(
                            &mut data,
                            base_view,
                            &eval,
                            &source,
                            &blobs,
                            library.as_deref(),
                            false,
                            stop,
                            |signals| {
                                EvalContext(base_view)
                                    .dedup_panel_and_fingerprint(signals, 0, &eval, &fp)
                            },
                        )?
                        .1;
                        if candidate.fp_config_hash != other.fp_config_hash {
                            return Err(ProtoError::Invalid("GRU fingerprint context mismatch"));
                        }
                        let hit = coarse_screen(&candidate, &[(id, &other)], threshold, &fp)?
                            .first()
                            .map(|hit| hit.id);
                        ordered[pos] = Some(hit);
                    }
                    drop(lease);
                }
                if !pool_history.is_empty() {
                    let (rows, _) = self.pool.evaluate_cancellable(
                        pool_history,
                        stop,
                        move |(pos, id, item), stop| -> Result<_, ProtoError> {
                            check_stop(stop)?;
                            let other = match item {
                                GruReference::Cached(wire) => wire.unpack(&blobs)?,
                                GruReference::Source(source) => {
                                    let mut data = sessions.open();
                                    let base = base
                                        .as_deref()
                                        .ok_or(ProtoError::Invalid("missing GRU base view"))?;
                                    project_source(
                                        &mut data,
                                        base,
                                        &eval,
                                        &source,
                                        &blobs,
                                        library.as_deref(),
                                        false,
                                        stop,
                                        |signals| {
                                            EvalContext(base)
                                                .dedup_panel_and_fingerprint(signals, 0, &eval, &fp)
                                        },
                                    )?
                                    .1
                                }
                            };
                            if candidate.fp_config_hash != other.fp_config_hash {
                                return Err(ProtoError::Invalid(
                                    "GRU fingerprint context mismatch",
                                ));
                            }
                            Ok((
                                pos,
                                coarse_screen(&candidate, &[(id, &other)], threshold, &fp)?
                                    .first()
                                    .map(|hit| hit.id),
                            ))
                        },
                    );
                    check_stop(stop)?;
                    for row in rows {
                        let (pos, hit) = row?;
                        ordered[pos] = Some(hit);
                    }
                }
                check_stop(stop)?;
                EvalGruResponse::Screened(ordered.into_iter().flatten().flatten().collect())
            }
            GruEvalTask::Exact { candidate, history } => {
                candidate.validate_combine_projection()?;
                for (_, source) in &history {
                    source.validate_combine_projection()?;
                }
                let base = sessions
                    .open()
                    .prepare_projection_shared(&eval.signal_data_request(0, FieldSet::new())?)?;
                let candidate = {
                    let _cand_lease = if matches!(candidate.as_ref(), WireFactorSource::Gru { .. })
                    {
                        Some(self.lease_external(1, stop)?)
                    } else {
                        None
                    };
                    project_source(
                        self.data,
                        &base,
                        &eval,
                        &candidate,
                        &blobs,
                        library.as_deref(),
                        false,
                        stop,
                        |signals| {
                            EvalContext(&base).extract_dedup_panel_from_signals(signals, &eval)
                        },
                    )?
                };
                let mut gru_history = Vec::new();
                let mut pool_history = Vec::new();
                for (pos, (id, source)) in history.into_iter().enumerate() {
                    if matches!(source, WireFactorSource::Gru { .. }) {
                        gru_history.push((pos, id, source));
                    } else {
                        pool_history.push((pos, id, source));
                    }
                }
                let mut ordered: Vec<Option<(i64, f64)>> =
                    vec![None; gru_history.len() + pool_history.len()];
                if !gru_history.is_empty() {
                    let lease = self.lease_external(1, stop)?;
                    let mut corr = DedupRankPanel::correlator();
                    for (pos, id, source) in gru_history {
                        let mut data = sessions.open();
                        let other = project_source(
                            &mut data,
                            &base,
                            &eval,
                            &source,
                            &blobs,
                            library.as_deref(),
                            false,
                            stop,
                            |signals| {
                                EvalContext(&base).extract_dedup_panel_from_signals(signals, &eval)
                            },
                        )?;
                        check_stop(stop)?;
                        ordered[pos] = Some((id, corr(&candidate, id, &other)?.abs_mean_rank_corr));
                    }
                    drop(lease);
                }
                if !pool_history.is_empty() {
                    let workers =
                        PairWorkers::new(self.pool, pool_history.len(), DedupRankPanel::correlator);
                    let (rows, _) = self.pool.evaluate_cancellable(
                        pool_history,
                        stop,
                        move |(pos, id, source), stop| -> Result<_, ProtoError> {
                            let mut data = sessions.open();
                            let other = project_source(
                                &mut data,
                                &base,
                                &eval,
                                &source,
                                &blobs,
                                library.as_deref(),
                                false,
                                stop,
                                |signals| {
                                    EvalContext(&base)
                                        .extract_dedup_panel_from_signals(signals, &eval)
                                },
                            )?;
                            check_stop(stop)?;
                            Ok((
                                pos,
                                id,
                                workers.current()(&candidate, id, &other)?.abs_mean_rank_corr,
                            ))
                        },
                    );
                    check_stop(stop)?;
                    for row in rows {
                        let (pos, id, val) = row?;
                        ordered[pos] = Some((id, val));
                    }
                }
                check_stop(stop)?;
                EvalGruResponse::Exact(ordered.into_iter().flatten().collect())
            }
            GruEvalTask::CorrPairSpill { left, right } => {
                if !blobs.is_empty() {
                    let err = ProtoError::Invalid("unexpected correlation attachments");
                    if let Some(rc) = rc.as_deref_mut() {
                        rc.failed_phase = Some("prepare");
                        rc.error_kind = Some(err.error_kind());
                    }
                    return Err(err);
                }
                if let Err(err) = check_stop(stop) {
                    if let Some(rc) = rc.as_deref_mut() {
                        rc.failed_phase = Some("prepare");
                        rc.error_kind = Some(err.error_kind());
                    }
                    return Err(err);
                }
                let scratch = self.scratch.clone();
                if let Some(rc) = rc.as_deref_mut() {
                    let same_factor = left.0 == right.0;
                    rc.pool_threads = Some(self.pool.num_threads());
                    rc.effective_pool_threads = Some(self.pool.effective_threads());
                    let fc_before = admission.map_or((0, 0), ChunkAdmission::field_cache_counts);
                    let meter_before = ComputePool::peek_batch_meter();
                    let wall_start = Instant::now();
                    let spill_probe = Arc::new(crate::observe::RankCorrSpillProbe::new());
                    let spill_probe_worker = Arc::clone(&spill_probe);
                    let (rows, pool_stats) = self.pool.evaluate_cancellable(
                        vec![(left, right)],
                        stop,
                        move |(left, right), stop| {
                            corr_pair::spill_observed(
                                &sessions,
                                &eval,
                                &left,
                                &right,
                                scratch.as_deref(),
                                stop,
                                Some(&spill_probe_worker),
                            )
                        },
                    );
                    let wall_us = crate::observe::us(wall_start.elapsed());
                    let meter_after = ComputePool::peek_batch_meter();
                    let fc_after = admission.map_or((0, 0), ChunkAdmission::field_cache_counts);
                    let mut stats = crate::observe::RankCorrSpillStats {
                        same_factor,
                        base_prepare_wall_us: crate::observe::RankCorrSpillProbe::load_opt(
                            &spill_probe.base_prepare_wall_us,
                        ),
                        left_visit_wall_us: crate::observe::RankCorrSpillProbe::load_opt(
                            &spill_probe.left_visit_wall_us,
                        ),
                        sync_wall_us: crate::observe::RankCorrSpillProbe::load_opt(
                            &spill_probe.sync_wall_us,
                        ),
                        right_visit_wall_us: crate::observe::RankCorrSpillProbe::load_opt(
                            &spill_probe.right_visit_wall_us,
                        ),
                        scratch_bytes_written: crate::observe::RankCorrSpillProbe::load_opt(
                            &spill_probe.scratch_bytes_written,
                        ),
                        pairs_planned: 1,
                        pairs_completed: 0,
                        pool: crate::observe::RankCorrPoolPhase {
                            executed: true,
                            wall_us: Some(wall_us),
                            pool_wall_us: Some(crate::observe::us(
                                meter_after.wall.saturating_sub(meter_before.wall),
                            )),
                            pool_busy_us: Some(crate::observe::us(
                                meter_after.busy.saturating_sub(meter_before.busy),
                            )),
                            pool_queue_us: Some(crate::observe::us(
                                meter_after.queue.saturating_sub(meter_before.queue),
                            )),
                            pool_queue_max_ms: Some(pool_stats.queue_wait_max_ms),
                            pool_tail_idle_ms: Some(pool_stats.tail_idle_ms),
                            pool_active_workers_max: Some(pool_stats.active_workers),
                        },
                        field_cache_hits: fc_after.0.saturating_sub(fc_before.0),
                        field_cache_requests: fc_after.1.saturating_sub(fc_before.1),
                    };
                    let res = (|| -> Result<Vec<_>, ProtoError> {
                        check_stop(stop)?;
                        rows.into_iter().collect::<Result<Vec<_>, _>>()
                    })();
                    match res {
                        Ok(pairs) => {
                            stats.pairs_completed = pairs.len();
                            rc.spill = Some(stats);
                            EvalGruResponse::CorrPairs(pairs)
                        }
                        Err(err) => {
                            rc.failed_phase = Some("spill");
                            rc.error_kind = Some(err.error_kind());
                            rc.spill = Some(stats);
                            return Err(err);
                        }
                    }
                } else {
                    let (rows, _) = self.pool.evaluate_cancellable(
                        vec![(left, right)],
                        stop,
                        move |(left, right), stop| {
                            corr_pair::spill(
                                &sessions,
                                &eval,
                                &left,
                                &right,
                                scratch.as_deref(),
                                stop,
                            )
                        },
                    );
                    check_stop(stop)?;
                    EvalGruResponse::CorrPairs(rows.into_iter().collect::<Result<_, _>>()?)
                }
            }
            GruEvalTask::CorrMatrix { queries, targets } => {
                let fc_counts = |admission: Option<&ChunkAdmission>| {
                    admission.map_or((0, 0), ChunkAdmission::field_cache_counts)
                };
                if let Some(rc) = rc.as_deref_mut() {
                    rc.pool_threads = Some(self.pool.num_threads());
                    rc.effective_pool_threads = Some(self.pool.effective_threads());
                }
                let observe_rc = rc.is_some();
                let mut prepare_stats =
                    observe_rc.then(crate::observe::RankCorrPrepareStats::default);
                let fc_prepare_before = if observe_rc {
                    fc_counts(admission)
                } else {
                    (0, 0)
                };
                let prep_res = (|| -> Result<_, ProtoError> {
                    for (_, source) in queries.iter().chain(targets.iter()) {
                        source.validate_combine_projection()?;
                    }
                    let base_start = observe_rc.then(Instant::now);
                    let base_res = eval
                        .signal_data_request(0, FieldSet::new())
                        .map_err(ProtoError::from)
                        .and_then(|req| {
                            sessions
                                .open()
                                .prepare_projection_shared(&req)
                                .map_err(ProtoError::from)
                        });
                    if let (Some(ps), Some(s)) = (prepare_stats.as_mut(), base_start) {
                        ps.base_prepare_wall_us = Some(crate::observe::us(s.elapsed()));
                    }
                    let base = base_res?;
                    // A matrix uses signals aligned to the base grid. Keep these
                    // separate from the mining panels built on the source grid.
                    let scope = format!("corr_v1:{}", EvalContext(&base).panel_cache_scope(&eval));
                    let mut seen = HashSet::new();
                    let mut panels = HashMap::new();
                    let mut unique_sources = Vec::new();
                    let lookup_start = observe_rc.then(Instant::now);
                    let lookup_res = (|| -> Result<(), ProtoError> {
                        for (id, source) in queries.iter().chain(targets.iter()) {
                            check_stop(stop)?;
                            let cache_key = corr_panel_cache_key(source, &blobs)?;
                            if !seen.insert(*id) {
                                continue;
                            }
                            let origin =
                                RecomputedPanelSource::new(&base.manifest_id, &base, &cache_key);
                            if let Some(panel) = self.panel_cache.reusable(&scope, *id, &origin) {
                                if let Some(ps) = prepare_stats.as_mut() {
                                    ps.unique_sources = ps.unique_sources.saturating_add(1);
                                    ps.panel_cache_hits = ps.panel_cache_hits.saturating_add(1);
                                }
                                panels.insert(*id, panel);
                                continue;
                            }
                            if let Some(ps) = prepare_stats.as_mut() {
                                ps.unique_sources = ps.unique_sources.saturating_add(1);
                                ps.panel_cache_misses = ps.panel_cache_misses.saturating_add(1);
                            }
                            unique_sources.push((*id, source.clone(), origin));
                        }
                        Ok(())
                    })();
                    if let (Some(ps), Some(s)) = (prepare_stats.as_mut(), lookup_start) {
                        ps.cache_lookup_wall_us = Some(crate::observe::us(s.elapsed()));
                    }
                    lookup_res?;
                    // Run GRU projections directly on the leased core and release the
                    // external lease BEFORE submitting non-GRU waves or pairwise work
                    // to ComputePool, preventing self-deadlock when external_leased
                    // fills effective_threads (worker_limit == 0).
                    let mut gru_sources = Vec::new();
                    let mut pool_sources = Vec::new();
                    for item in unique_sources {
                        if matches!(item.1, WireFactorSource::Gru { .. }) {
                            gru_sources.push(item);
                        } else {
                            pool_sources.push(item);
                        }
                    }
                    if let Some(ps) = prepare_stats.as_mut() {
                        ps.gru_miss_sources = gru_sources.len();
                        ps.pool_miss_sources = pool_sources.len();
                        ps.skipped_projection = Some(ps.panel_cache_misses == 0);
                    }
                    Ok((base, scope, panels, gru_sources, pool_sources))
                })();
                if let Some(mut ps) = prepare_stats {
                    let fc_after = fc_counts(admission);
                    ps.field_cache_hits = fc_after.0.saturating_sub(fc_prepare_before.0);
                    ps.field_cache_requests = fc_after.1.saturating_sub(fc_prepare_before.1);
                    if let Some(rc) = rc.as_deref_mut() {
                        rc.prepare = Some(ps);
                    }
                }
                let (base, scope, mut panels, gru_sources, pool_sources) = match prep_res {
                    Ok(ok) => ok,
                    Err(err) => {
                        if let Some(rc) = rc.as_deref_mut() {
                            rc.failed_phase = Some("prepare");
                            rc.error_kind = Some(err.error_kind());
                        }
                        return Err(err);
                    }
                };
                let blobs = Arc::new(blobs);
                if !gru_sources.is_empty() {
                    let gru_wall = observe_rc.then(Instant::now);
                    let ext_before = observe_rc.then(super::peek_external_meter);
                    let fc_before = if observe_rc {
                        fc_counts(admission)
                    } else {
                        (0, 0)
                    };
                    let mut gru_stats =
                        observe_rc.then(|| crate::observe::RankCorrGruProjectStats {
                            executed: true,
                            ..Default::default()
                        });
                    let gru_res = (|| -> Result<(), ProtoError> {
                        let lease_start = observe_rc.then(Instant::now);
                        let lease = self.lease_external(1, stop);
                        if let (Some(gs), Some(s)) = (gru_stats.as_mut(), lease_start) {
                            gs.lease_wait_us = Some(crate::observe::us(s.elapsed()));
                        }
                        let lease = lease?;
                        for (id, source, origin) in gru_sources {
                            check_stop(stop)?;
                            let mut data = sessions.open();
                            let panel = project_source(
                                &mut data,
                                &base,
                                &eval,
                                &source,
                                &blobs,
                                library.as_deref(),
                                true,
                                stop,
                                |signals| {
                                    EvalContext(&base)
                                        .extract_dedup_panel_from_signals(signals, &eval)
                                },
                            )?;
                            self.panel_cache
                                .insert_reusable(&scope, id, panel.clone(), origin);
                            panels.insert(id, panel);
                            if let Some(gs) = gru_stats.as_mut() {
                                gs.completed_sources = gs.completed_sources.saturating_add(1);
                            }
                        }
                        drop(lease);
                        Ok(())
                    })();
                    if let (Some(mut gs), Some(ws)) = (gru_stats, gru_wall) {
                        gs.wall_us = Some(crate::observe::us(ws.elapsed()));
                        if let Some(eb) = ext_before {
                            let ea = super::peek_external_meter();
                            gs.ext_wall_us =
                                Some(crate::observe::us(ea.wall.saturating_sub(eb.wall)));
                            gs.ext_busy_us =
                                Some(crate::observe::us(ea.busy.saturating_sub(eb.busy)));
                            gs.ext_queue_us =
                                Some(crate::observe::us(ea.queue.saturating_sub(eb.queue)));
                        }
                        let fc_after = fc_counts(admission);
                        gs.field_cache_hits = fc_after.0.saturating_sub(fc_before.0);
                        gs.field_cache_requests = fc_after.1.saturating_sub(fc_before.1);
                        if let Some(rc) = rc.as_deref_mut() {
                            rc.gru_project = Some(gs);
                        }
                    }
                    if let Err(err) = gru_res {
                        if let Some(rc) = rc.as_deref_mut() {
                            rc.failed_phase = Some("gru_project");
                            rc.error_kind = Some(err.error_kind());
                        }
                        return Err(err);
                    }
                }
                let wave_size = self
                    .pool
                    .num_threads()
                    .clamp(1, MAX_CORR_PROJECTION_CONCURRENCY);
                let mut pool_stats_obs =
                    observe_rc.then(|| crate::observe::RankCorrPoolProjectStats {
                        wave_size,
                        ..Default::default()
                    });
                let pool_wall = (observe_rc && !pool_sources.is_empty()).then(Instant::now);
                let pool_meter_before =
                    (observe_rc && !pool_sources.is_empty()).then(ComputePool::peek_batch_meter);
                let pool_fc_before = if observe_rc {
                    fc_counts(admission)
                } else {
                    (0, 0)
                };
                if !pool_sources.is_empty()
                    && let Some(ps) = pool_stats_obs.as_mut()
                {
                    ps.pool.executed = true;
                }
                let pool_res = (|| -> Result<(), ProtoError> {
                    let mut remaining = pool_sources.into_iter();
                    loop {
                        let wave: Vec<_> = remaining.by_ref().take(wave_size).collect();
                        if wave.is_empty() {
                            break;
                        }
                        check_stop(stop)?;
                        if let Some(ps) = pool_stats_obs.as_mut() {
                            ps.waves = ps.waves.saturating_add(1);
                        }
                        let sessions = sessions.clone();
                        let base = base.clone();
                        let eval = eval.clone();
                        let blobs = blobs.clone();
                        let library = library.clone();
                        let (panel_rows, batch_stats) = self.pool.evaluate_cancellable(
                            wave,
                            stop,
                            move |(id, source, origin), stop| -> Result<_, ProtoError> {
                                let mut data = sessions.open();
                                let panel = project_source(
                                    &mut data,
                                    &base,
                                    &eval,
                                    &source,
                                    &blobs,
                                    library.as_deref(),
                                    true,
                                    stop,
                                    |signals| {
                                        EvalContext(&base)
                                            .extract_dedup_panel_from_signals(signals, &eval)
                                    },
                                )?;
                                Ok((id, panel, origin))
                            },
                        );
                        if let Some(ps) = pool_stats_obs.as_mut() {
                            ps.pool.pool_queue_max_ms = Some(
                                ps.pool
                                    .pool_queue_max_ms
                                    .unwrap_or(0)
                                    .max(batch_stats.queue_wait_max_ms),
                            );
                            ps.pool.pool_tail_idle_ms = Some(
                                ps.pool
                                    .pool_tail_idle_ms
                                    .unwrap_or(0)
                                    .saturating_add(batch_stats.tail_idle_ms),
                            );
                            ps.pool.pool_active_workers_max = Some(
                                ps.pool
                                    .pool_active_workers_max
                                    .unwrap_or(0)
                                    .max(batch_stats.active_workers),
                            );
                        }
                        check_stop(stop)?;
                        for row in panel_rows {
                            let (id, panel, origin) = row?;
                            self.panel_cache
                                .insert_reusable(&scope, id, panel.clone(), origin);
                            panels.insert(id, panel);
                            if let Some(ps) = pool_stats_obs.as_mut() {
                                ps.completed_sources = ps.completed_sources.saturating_add(1);
                            }
                        }
                    }
                    Ok(())
                })();
                if let Some(mut ps) = pool_stats_obs {
                    if let Some(ws) = pool_wall {
                        ps.pool.wall_us = Some(crate::observe::us(ws.elapsed()));
                    }
                    if let Some(mb) = pool_meter_before {
                        let ma = ComputePool::peek_batch_meter();
                        ps.pool.pool_wall_us =
                            Some(crate::observe::us(ma.wall.saturating_sub(mb.wall)));
                        ps.pool.pool_busy_us =
                            Some(crate::observe::us(ma.busy.saturating_sub(mb.busy)));
                        ps.pool.pool_queue_us =
                            Some(crate::observe::us(ma.queue.saturating_sub(mb.queue)));
                    }
                    let fc_after = fc_counts(admission);
                    ps.field_cache_hits = fc_after.0.saturating_sub(pool_fc_before.0);
                    ps.field_cache_requests = fc_after.1.saturating_sub(pool_fc_before.1);
                    if let Some(rc) = rc.as_deref_mut() {
                        rc.pool_project = Some(ps);
                    }
                }
                if let Err(err) = pool_res {
                    if let Some(rc) = rc.as_deref_mut() {
                        rc.failed_phase = Some("pool_project");
                        rc.error_kind = Some(err.error_kind());
                    }
                    return Err(err);
                }
                let pairs: Vec<(i64, i64)> = if targets.is_empty() {
                    let mut out = Vec::new();
                    for (i, (left_id, _)) in queries.iter().enumerate() {
                        for (right_id, _) in &queries[i..] {
                            out.push((*left_id, *right_id));
                        }
                    }
                    out
                } else {
                    let mut out = Vec::new();
                    for (q_id, _) in &queries {
                        for (t_id, _) in &targets {
                            if q_id != t_id {
                                out.push((*q_id, *t_id));
                            }
                        }
                    }
                    out
                };
                let mut pair_stats_obs =
                    observe_rc.then(|| crate::observe::RankCorrPairwiseStats {
                        pairs_planned: pairs.len(),
                        ..Default::default()
                    });
                let pair_wall = (observe_rc && !pairs.is_empty()).then(Instant::now);
                let pair_meter_before =
                    (observe_rc && !pairs.is_empty()).then(ComputePool::peek_batch_meter);
                if !pairs.is_empty()
                    && let Some(ps) = pair_stats_obs.as_mut()
                {
                    ps.pool.executed = true;
                }
                let panels = Arc::new(panels);
                let workers = PairWorkers::new(
                    self.pool,
                    pairs.len(),
                    DedupRankPanel::signed_strict_correlator,
                );
                let (corr_rows, batch_stats) = self.pool.evaluate_cancellable(
                    pairs,
                    stop,
                    move |(left_id, right_id), stop| -> Result<_, ProtoError> {
                        check_stop(stop)?;
                        let left = panels
                            .get(&left_id)
                            .ok_or(ProtoError::Invalid("missing left correlation panel"))?;
                        let right = panels
                            .get(&right_id)
                            .ok_or(ProtoError::Invalid("missing right correlation panel"))?;
                        let res = workers.current()(left, right_id, right)?;
                        Ok(corr_pair::signed_pair(left_id, right_id, res))
                    },
                );
                if let Some(ps) = pair_stats_obs.as_mut() {
                    if let Some(ws) = pair_wall {
                        ps.pool.wall_us = Some(crate::observe::us(ws.elapsed()));
                    }
                    if let Some(mb) = pair_meter_before {
                        let ma = ComputePool::peek_batch_meter();
                        ps.pool.pool_wall_us =
                            Some(crate::observe::us(ma.wall.saturating_sub(mb.wall)));
                        ps.pool.pool_busy_us =
                            Some(crate::observe::us(ma.busy.saturating_sub(mb.busy)));
                        ps.pool.pool_queue_us =
                            Some(crate::observe::us(ma.queue.saturating_sub(mb.queue)));
                    }
                    ps.pool.pool_queue_max_ms = Some(batch_stats.queue_wait_max_ms);
                    ps.pool.pool_tail_idle_ms = Some(batch_stats.tail_idle_ms);
                    ps.pool.pool_active_workers_max = Some(batch_stats.active_workers);
                }
                let pair_res = (|| -> Result<Vec<_>, ProtoError> {
                    check_stop(stop)?;
                    corr_rows.into_iter().collect::<Result<Vec<_>, _>>()
                })();
                match pair_res {
                    Ok(out) => {
                        if let Some(mut ps) = pair_stats_obs {
                            ps.pairs_completed = out.len();
                            if let Some(rc) = rc.as_deref_mut() {
                                rc.pairwise = Some(ps);
                            }
                        }
                        EvalGruResponse::CorrPairs(out)
                    }
                    Err(err) => {
                        if let Some(rc) = rc {
                            rc.pairwise = pair_stats_obs;
                            rc.failed_phase = Some("pairwise");
                            rc.error_kind = Some(err.error_kind());
                        }
                        return Err(err);
                    }
                }
            }
        };
        check_stop(stop)?;
        Ok(output)
    }
}

#[test]
fn pair_workers_are_thread_local_and_isolated_between_requests() {
    let pool = ComputePool::new(2);
    let run = |tag: i32| {
        let workers = PairWorkers::new(&pool, 64, Vec::new);
        let both = std::sync::Barrier::new(2);
        let (rows, _) = pool.evaluate((0..64).collect(), move |i| {
            let mut local = workers.current();
            if tag == 0 && i < 2 {
                both.wait();
            }
            local.push((thread::current().id(), tag, i));
            local.clone()
        });
        let mut seen = std::collections::HashMap::new();
        for (i, history) in rows.into_iter().enumerate() {
            let id = history.last().unwrap().0;
            let expected = seen.entry(id).or_insert_with(Vec::new);
            expected.push((id, tag, i));
            assert_eq!(&history, expected);
        }
        seen.len()
    };
    assert_eq!(run(0), 2);
    thread::scope(|scope| {
        let other = scope.spawn(|| run(1));
        assert!(run(2) > 0);
        assert!(other.join().unwrap() > 0);
    });
    pool.set_worker_limit(1);
    let workers = PairWorkers::new(&pool, 3, Vec::new);
    let marker = Arc::new(());
    let retained = Arc::downgrade(&marker);
    let (rows, _) =
        pool.evaluate_cancellable(vec![0, 1, 2], &AtomicBool::new(false), move |i, stop| {
            check_stop(stop)?;
            let mut local = workers.current();
            local.push(marker.clone());
            if i == 1 {
                stop.store(true, std::sync::atomic::Ordering::Release);
            }
            Ok(local.len())
        });
    assert!(matches!(
        rows.as_slice(),
        [Ok(1), Ok(2), Err(ProtoError::Cancelled)]
    ));
    assert!(retained.upgrade().is_none());
    assert_eq!(run(3), 1);
}

#[test]
fn cancelled_pair_batches_can_be_retried_without_changing_order_or_sign() {
    let (_dir, mut data) = super::curation::seed_market();
    let mut eval = EvalConfig::new("2024-01-03".parse().unwrap());
    eval.universe = qsuite_eval::UniverseSpec::AllStock;
    eval.neutralize = Some(qsuite_eval::NeutralizeMode::None);
    eval.min_list_days = 0;
    let source = |expr| WireFactorSource::Expr {
        expr_toml: format!("[steps]\noutput='{expr}'"),
    };
    let history = vec![
        (9, source("-close")),
        (2, source("open")),
        (7, source("close")),
    ];
    KernelSession::with_local_cache(&mut data, &ComputePool::new(2), |session| {
        let mut run = |task| {
            let req = EvalGruRequest {
                eval: eval.clone(),
                fp: Default::default(),
                task,
                blobs: vec![],
            };
            assert!(matches!(
                session.eval_gru(req.clone(), &AtomicBool::new(true)),
                Err(ProtoError::Cancelled)
            ));
            session.eval_gru(req, &AtomicBool::new(false)).unwrap()
        };
        let EvalGruResponse::CorrPairs(pairs) = run(GruEvalTask::CorrMatrix {
            queries: vec![(1, source("close"))],
            targets: history.clone(),
        }) else {
            panic!()
        };
        let EvalGruResponse::Exact(rows) = run(GruEvalTask::Exact {
            candidate: Box::new(source("close")),
            history,
        }) else {
            panic!()
        };
        assert_eq!(pairs.len(), 3);
        assert_eq!(rows.iter().map(|r| r.0).collect::<Vec<_>>(), [9, 2, 7]);
        assert!(pairs[0].mean_rank_corr.unwrap() < -0.99);
        for ((id, abs), pair) in rows.into_iter().zip(pairs) {
            assert_eq!((pair.left_id, pair.right_id), (1, id));
            assert!(pair.overlap_days > 0);
            assert_eq!(abs.to_bits(), pair.mean_rank_corr.unwrap().abs().to_bits());
        }
    });
}

#[test]
fn correlation_panels_reuse_only_matching_expressions_and_windows() {
    let (_dir, mut data) = super::curation::seed_market();
    let mut eval = EvalConfig::new("2024-01-03".parse().unwrap());
    eval.universe = qsuite_eval::UniverseSpec::AllStock;
    eval.neutralize = Some(qsuite_eval::NeutralizeMode::None);
    eval.min_list_days = 0;
    KernelSession::with_local_cache(&mut data, &ComputePool::new(2), |session| {
        let source = |id, expr| {
            (
                id,
                WireFactorSource::Expr {
                    expr_toml: format!("[steps]\noutput='{expr}'"),
                },
            )
        };
        let cache = session.panel_cache;
        let mut run = |cfg: &EvalConfig, expr| {
            let out = session
                .eval_gru(
                    EvalGruRequest {
                        eval: cfg.clone(),
                        fp: FingerprintConfig::default(),
                        task: GruEvalTask::CorrMatrix {
                            queries: vec![source(1, "close")],
                            targets: vec![source(2, expr)],
                        },
                        blobs: vec![],
                    },
                    &AtomicBool::new(false),
                )
                .unwrap();
            let EvalGruResponse::CorrPairs(pairs) = out else {
                panic!()
            };
            assert_eq!(pairs.len(), 1);
            pairs[0].clone()
        };
        let cold = run(&eval, "open");
        assert_eq!(cache.len(), 2);
        assert!(cold.mean_rank_corr.is_some_and(|r| r > 0.99));
        assert_eq!(run(&eval, "open"), cold);
        assert_eq!(cache.len(), 2);
        let changed = run(&eval, "-open");
        assert!(changed.mean_rank_corr.is_some_and(|r| r < -0.99));
        assert_eq!(cache.len(), 2);
        eval.start = "2024-01-07".parse().unwrap();
        let later = run(&eval, "-open");
        assert!(later.overlap_days < changed.overlap_days);
        assert_eq!(cache.len(), 4);
        cache.set_resident_target(0);
        assert!(cache.is_empty());
        assert_eq!(run(&eval, "-open"), later);
        assert!(cache.is_empty());
    });
}

#[test]
fn forward_gru_progress_uses_global_folds_total_in_sharded_mode() {
    let mut lines = Vec::new();
    let mut sink = |p: KernelProgress| lines.push(p.line);
    let mut opt: Option<&mut dyn FnMut(KernelProgress)> = Some(&mut sink);
    {
        let mut forward = KernelSession::forward_gru_progress(&mut opt, Some(15));
        forward(qsuite_gru::GruTrainProgress {
            phase: GruTrainPhase::Training,
            fold_index: 8,
            folds_total: 5,
            seed_index: 0,
            seeds_total: 2,
            seed: 42,
            epoch: 3,
            epochs_total: 10,
            completed_fold_seeds: 2,
            total_fold_seeds: 10,
            fraction: 0.2,
        });
        forward(qsuite_gru::GruTrainProgress {
            phase: GruTrainPhase::Predicting,
            fold_index: 8,
            folds_total: 5,
            seed_index: 0,
            seeds_total: 2,
            seed: 42,
            epoch: 10,
            epochs_total: 10,
            completed_fold_seeds: 3,
            total_fold_seeds: 10,
            fraction: 0.3,
        });
    }
    assert_eq!(lines[0], "折 9/15 · 种子 1/2 (42) · epoch 3/10");
    assert_eq!(lines[1], "样本外推理 折 9/15");
}

#[test]
fn corr_matrix_exact_and_screen_reject_invalid_combine_post_neutralize() {
    use qsuite_factor_types::combine::{
        CombineModelKind, FeaturePreprocess, FoldModelSnapshot, LinearFoldModel,
        PostNeutralizeConfig, PostNeutralizeControls, PostNeutralizeStyle, encode_fold_models_blob,
    };

    let (_dir, mut data) = super::curation::seed_market();
    let mut eval = EvalConfig::new("2024-01-03".parse().unwrap());
    eval.universe = qsuite_eval::UniverseSpec::AllStock;
    eval.neutralize = Some(qsuite_eval::NeutralizeMode::None);
    eval.min_list_days = 0;

    let folds = vec![FoldModelSnapshot {
        fold_index: 0,
        pred_start: "2024-01-03".parse().unwrap(),
        pred_end: "2024-02-01".parse().unwrap(),
        best_iteration: 1,
        model_str: String::new(),
        members: vec![],
        linear: Some(LinearFoldModel {
            intercept: 0.0,
            weights: vec![0.5, 0.5],
            feature_means: vec![0.0, 0.0],
            feature_scales: vec![1.0, 1.0],
            selected_alpha: 0.0,
            min_valid_feature_ratio: 0.5,
        }),
        active_input_indices: None,
    }];
    let model_bytes = encode_fold_models_blob(&folds).unwrap();
    let model_sha = sha256_hex(&model_bytes);
    let model_blob = BlobRef {
        offset: 0,
        len: model_bytes.len() as u32,
    };
    let expr_src = WireFactorSource::Expr {
        expr_toml: "[steps]\noutput='close'".into(),
    };
    let base_pn = PostNeutralizeConfig {
        style: PostNeutralizeStyle::Vol,
        lookback_days: 20,
        strength: 0.5,
        controls: PostNeutralizeControls::SectorSize,
    };
    let bad_pns = [
        PostNeutralizeConfig {
            strength: 0.0,
            ..base_pn.clone()
        },
        PostNeutralizeConfig {
            strength: -0.1,
            ..base_pn.clone()
        },
        PostNeutralizeConfig {
            strength: 1.1,
            ..base_pn.clone()
        },
        PostNeutralizeConfig {
            strength: f64::NAN,
            ..base_pn.clone()
        },
        PostNeutralizeConfig {
            strength: f64::INFINITY,
            ..base_pn.clone()
        },
        PostNeutralizeConfig {
            lookback_days: 4,
            ..base_pn.clone()
        },
        PostNeutralizeConfig {
            lookback_days: 251,
            ..base_pn
        },
    ];
    let make_combine = |pn: PostNeutralizeConfig| WireFactorSource::Combine {
        model_kind: CombineModelKind::Linear,
        preprocess: FeaturePreprocess::CsRank,
        sampling: None,
        signal_ema_halflife: None,
        post_neutralize: Some(pn),
        winsor_clip_sigma: None,
        train_universe: eval.universe.clone(),
        train_benchmark: eval.resolved_benchmark(),
        train_min_list_days: 0,
        input_exprs: vec![
            "[steps]\noutput='open'".into(),
            "[steps]\noutput='close'".into(),
        ],
        extra_exprs: vec![],
        ts_norm_window: None,
        ts_zscore_col_indices: vec![],
        model_sha256: model_sha.clone(),
        model_blob,
    };
    let dummy_fp = WireFingerprint {
        fp_config_hash: "fp".into(),
        data_latest_date: "2024-01-10".into(),
        start_date: "2024-01-03".into(),
        end_date: "2024-01-10".into(),
        universe: "all-stock".into(),
        neutralize: qsuite_factor_types::eval::NeutralizeMode::None,
        sample_days: 1,
        security_count: 1,
        coverage_ratio: 1.0,
        encoding: FingerprintEncoding::Zlib,
        expanded_len: 1,
        blob_sha256: model_sha.clone(),
        data: model_blob,
    };

    KernelSession::with_local_cache(&mut data, &ComputePool::new(2), |session| {
        let stop = AtomicBool::new(false);
        for bad in &bad_pns {
            let bad_src = make_combine(bad.clone());
            // CorrMatrix: invalid source in queries or targets must be rejected upfront.
            let cm_q = session.eval_gru(
                EvalGruRequest {
                    eval: eval.clone(),
                    fp: FingerprintConfig::default(),
                    task: GruEvalTask::CorrMatrix {
                        queries: vec![(1, bad_src.clone())],
                        targets: vec![(2, expr_src.clone())],
                    },
                    blobs: model_bytes.clone(),
                },
                &stop,
            );
            assert!(
                matches!(cm_q, Err(ProtoError::Invalid("invalid combine projection"))),
                "CorrMatrix query must reject {bad:?}, got {cm_q:?}"
            );
            let cm_t = session.eval_gru(
                EvalGruRequest {
                    eval: eval.clone(),
                    fp: FingerprintConfig::default(),
                    task: GruEvalTask::CorrMatrix {
                        queries: vec![(1, expr_src.clone())],
                        targets: vec![(2, bad_src.clone())],
                    },
                    blobs: model_bytes.clone(),
                },
                &stop,
            );
            assert!(
                matches!(cm_t, Err(ProtoError::Invalid("invalid combine projection"))),
                "CorrMatrix target must reject {bad:?}, got {cm_t:?}"
            );

            // Exact: invalid source in candidate or history must be rejected upfront.
            let ex_c = session.eval_gru(
                EvalGruRequest {
                    eval: eval.clone(),
                    fp: FingerprintConfig::default(),
                    task: GruEvalTask::Exact {
                        candidate: Box::new(bad_src.clone()),
                        history: vec![(2, expr_src.clone())],
                    },
                    blobs: model_bytes.clone(),
                },
                &stop,
            );
            assert!(
                matches!(ex_c, Err(ProtoError::Invalid("invalid combine projection"))),
                "Exact candidate must reject {bad:?}, got {ex_c:?}"
            );
            let ex_h = session.eval_gru(
                EvalGruRequest {
                    eval: eval.clone(),
                    fp: FingerprintConfig::default(),
                    task: GruEvalTask::Exact {
                        candidate: Box::new(expr_src.clone()),
                        history: vec![(2, bad_src.clone())],
                    },
                    blobs: model_bytes.clone(),
                },
                &stop,
            );
            assert!(
                matches!(ex_h, Err(ProtoError::Invalid("invalid combine projection"))),
                "Exact history must reject {bad:?}, got {ex_h:?}"
            );

            // Screen: invalid GruReference::Source must be rejected upfront.
            let sc = session.eval_gru(
                EvalGruRequest {
                    eval: eval.clone(),
                    fp: FingerprintConfig::default(),
                    task: GruEvalTask::Screen {
                        candidate: dummy_fp.clone(),
                        threshold: 0.7,
                        history: vec![(2, GruReference::Source(Box::new(bad_src)))],
                    },
                    blobs: model_bytes.clone(),
                },
                &stop,
            );
            assert!(
                matches!(sc, Err(ProtoError::Invalid("invalid combine projection"))),
                "Screen source must reject {bad:?}, got {sc:?}"
            );
        }
    });
}
