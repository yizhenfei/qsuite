use super::super::backtest_cache::CombineSource;
use super::*;
use qsuite_eval::UniverseSpec;
use qsuite_factor_types::combine::{CombineModelKind, decode_fold_models_blob};

pub(super) struct ModelContext<'a> {
    pub cache: &'a Arc<BacktestSignalCache>,
    pub manifest_id: &'a str,
    pub calendar: &'a [TradeDate],
    pub exact: (TradeDate, TradeDate),
    pub aligned: (TradeDate, TradeDate),
    pub attachments: &'a [u8],
    pub admission: Option<&'a ChunkAdmission>,
    pub sec_hint: u64,
    pub library: Option<&'a Path>,
    pub stop: &'a AtomicBool,
}

impl ModelContext<'_> {
    fn lookup(
        &self,
        digest: [u8; 32],
    ) -> Result<Option<(Arc<DailyFactorTable>, CacheOrigin)>, ProtoError> {
        self.cache.lookup_model(
            self.manifest_id,
            digest,
            self.exact,
            self.aligned,
            self.admission,
            self.stop,
        )
    }

    fn verify_view(&self, view: &DataView) -> Result<(), ProtoError> {
        if view.manifest_id().as_str() != self.manifest_id {
            return Err(ProtoError::Invalid("backtest market snapshot changed"));
        }
        check_stop(self.stop)
    }

    fn estimate(&self, source: &WireFactorSource, start: TradeDate, end: TradeDate) -> u64 {
        let days = calendar_days_in(self.calendar, start, end).saturating_add(1) as u64;
        estimate_factor_signal_bytes(source, days, self.sec_hint)
    }

    fn reserve(
        &self,
        source: &WireFactorSource,
        start: TradeDate,
        end: TradeDate,
    ) -> Result<Option<Box<dyn Send>>, ProtoError> {
        let bytes = self.estimate(source, start, end);
        self.admission
            .filter(|_| bytes > 0)
            .map(|a| a.reserve_private(bytes))
            .transpose()
    }

    pub(super) fn resolve(
        &self,
        session: &KernelSession<'_>,
        source: &WireFactorSource,
        fold_cb: &mut dyn FnMut(usize, usize),
    ) -> Result<(&'static str, Arc<DailyFactorTable>, CacheOrigin), ProtoError> {
        let stop = self.stop;
        check_stop(stop)?;
        match source {
            WireFactorSource::Combine {
                model_kind,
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
            } => {
                source.validate_combine_projection()?;
                source.verify_attachments(self.attachments)?;
                let model_bytes = model_blob.bytes(self.attachments)?;
                let identity = CombineSource {
                    model_kind: *model_kind,
                    preprocess: *preprocess,
                    sampling: sampling.as_ref(),
                    signal_ema_halflife: *signal_ema_halflife,
                    post_neutralize: post_neutralize.as_ref(),
                    feature_neutralize: feature_neutralize.as_ref(),
                    winsor_clip_sigma: *winsor_clip_sigma,
                    train_universe,
                    train_benchmark: *train_benchmark,
                    train_min_list_days: *train_min_list_days,
                    input_exprs,
                    extra_exprs,
                    ts_norm_window: *ts_norm_window,
                    ts_zscore_col_indices,
                    leg_sources,
                    model_sha256,
                };
                let digest = identity.digest();
                if let Some((table, origin)) = self.lookup(digest)? {
                    return Ok(("lgbm", table, origin));
                }
                if !leg_sources.is_empty() {
                    let key = BacktestSignalKey::for_combine_with_legs(
                        self.manifest_id.to_owned(),
                        self.exact.0,
                        self.exact.1,
                        *model_kind,
                        *preprocess,
                        sampling.as_ref(),
                        *signal_ema_halflife,
                        post_neutralize.as_ref(),
                        feature_neutralize.as_ref(),
                        *winsor_clip_sigma,
                        train_universe,
                        *train_benchmark,
                        *train_min_list_days,
                        leg_sources,
                        model_sha256,
                    )
                    .with_model_hint(digest, false);
                    let sig_end = key.end_date;
                    let (table, origin) = self.cache.get_or_load_prepared(
                        key,
                        self.admission,
                        stop,
                        |key| {
                            let start = key.start_date;
                            let held = self.reserve(source, start, sig_end)?;
                            let folds = decode_fold_models_blob(model_bytes)
                                .map_err(|e| ProtoError::Parse(e.to_string()))?;
                            if signal_ema_halflife.is_some() {
                                let earliest = folds
                                    .iter()
                                    .map(|m| m.pred_start)
                                    .min()
                                    .expect("validated folds");
                                key.anchor_ema(
                                    earliest,
                                    !matches!(train_universe, UniverseSpec::Index(_)),
                                );
                            }
                            Ok((folds, held, start, key.start_date))
                        },
                        |(folds, _held, start, eval_start)| {
                            let _history = if eval_start < start {
                                let full = self.estimate(source, eval_start, sig_end);
                                let extra =
                                    full.saturating_sub(self.estimate(source, start, sig_end));
                                self.admission
                                    .filter(|_| extra > 0)
                                    .map(|a| a.reserve_private(extra))
                                    .transpose()?
                            } else {
                                None
                            };
                            if folds.iter().any(|fold| {
                                fold.linear.is_none()
                                    || fold
                                        .linear
                                        .as_ref()
                                        .is_some_and(|l| l.weights.len() != leg_sources.len())
                            }) {
                                return Err(ProtoError::Invalid(
                                    "multi-leg combine model kind or leg dimension mismatch",
                                ));
                            }
                            let lease = session.lease_external(session.pool.num_threads(), stop)?;
                            let threads = lease.as_ref().map_or_else(
                                || session.pool.num_threads(),
                                ExternalThreadLease::threads,
                            );
                            let mut leg_eval = EvalConfig::new(eval_start);
                            leg_eval.end = Some(sig_end);
                            leg_eval.universe = train_universe.clone();
                            leg_eval.benchmark = Some(*train_benchmark);
                            leg_eval.min_list_days = *train_min_list_days;
                            let mut data = session.data.fork_admitted_session();
                            let mut leg_outputs = Vec::with_capacity(leg_sources.len());
                            for (i, leg) in leg_sources.iter().enumerate() {
                                leg_outputs.push(
                                    super::super::combine::compute_wire_source_signals_on_eval(
                                        &mut data,
                                        &leg_eval,
                                        leg,
                                        self.attachments,
                                        self.library,
                                        threads,
                                        stop,
                                        1,
                                    )?,
                                );
                                fold_cb(i + 1, leg_sources.len());
                            }
                            let leg_refs: Vec<&_> = leg_outputs.iter().collect();
                            let warmup = post_neutralize.as_ref().map_or(0, |p| p.warmup_days());
                            let view = data.prepare(&DataRequest {
                                eval_start,
                                eval_end: Some(sig_end),
                                warmup_days: warmup,
                                universe: train_universe.clone(),
                                benchmark: Some(*train_benchmark),
                                min_list_days: *train_min_list_days,
                                fields: qsuite_combine::combine_fields_for_projection(
                                    &[],
                                    post_neutralize.as_ref(),
                                    feature_neutralize.as_ref(),
                                ),
                                sim_context: None,
                            })?;
                            self.verify_view(view)?;
                            let rows = qsuite_combine::predict_precomputed_legs_on_view(
                                view,
                                qsuite_combine::Projection {
                                    preprocess: *preprocess,
                                    sampling: sampling.clone(),
                                    signal_ema_halflife: *signal_ema_halflife,
                                    post_neutralize: post_neutralize.clone(),
                                    feature_neutralize: feature_neutralize.clone(),
                                    winsor_clip_sigma: *winsor_clip_sigma,
                                    ts_norm_window: *ts_norm_window,
                                    ts_zscore_col_indices: ts_zscore_col_indices.clone(),
                                },
                                &leg_refs,
                                &folds,
                                || stop.load(Ordering::Acquire),
                            )
                            .map_err(map_combine_error)?;
                            drop(lease);
                            Ok(Arc::new(DailyFactorTable::from_daily_rows(rows)))
                        },
                    )?;
                    return Ok(("lgbm", table, origin));
                }
                let checked = input_exprs
                    .iter()
                    .chain(extra_exprs)
                    .map(|expr| check_factor(&FactorSpec::parse_toml(expr)?))
                    .collect::<Result<Vec<_>, _>>()?;
                // Expanding either edge can move the EMA origin or make the
                // window reach the first prediction fold. Only the decoded
                // model can establish a safe history anchor below.
                let align = sampling.as_ref().is_none_or(|s| s.scope_universe.is_none())
                    && !feature_neutralize.as_ref().is_some_and(|f| f.is_cne5())
                    && signal_ema_halflife.is_none()
                    && checked.iter().all(CheckedFactor::is_start_date_invariant);
                let window = if align { self.aligned } else { self.exact };
                let (inputs, extras) = checked.split_at(input_exprs.len());
                let key = identity
                    .key(self.manifest_id.to_owned(), window, digest, inputs, extras)
                    .with_model_hint(digest, align);
                let sig_end = key.end_date;
                let (table, origin) = self.cache.get_or_load_prepared(
                    key,
                    self.admission,
                    stop,
                    |key| {
                        let start = key.start_date;
                        let held = self.reserve(source, start, sig_end)?;
                        let folds = decode_fold_models_blob(model_bytes)
                            .map_err(|e| ProtoError::Parse(e.to_string()))?;
                        if signal_ema_halflife.is_some() {
                            // Retain the computed history including T-1. Only the
                            // per-strategy view is clipped to the requested window.
                            let earliest = folds
                                .iter()
                                .map(|m| m.pred_start)
                                .min()
                                .expect("validated folds");
                            key.anchor_ema(
                                earliest,
                                !matches!(train_universe, UniverseSpec::Index(_)),
                            );
                        }
                        let eval_start = key.start_date;
                        if sampling
                            .as_ref()
                            .is_some_and(|s| s.scope_universe.is_some())
                        {
                            // The EMA seed window does not validate the preceding
                            // observation. Only cache the requested coverage.
                            key.start_date = start;
                        }
                        Ok((folds, held, start, eval_start))
                    },
                    |(folds, _held, start, eval_start)| {
                        let _history = if eval_start < start {
                            let full = self.estimate(source, eval_start, sig_end);
                            let extra = full.saturating_sub(self.estimate(source, start, sig_end));
                            self.admission
                                .filter(|_| extra > 0)
                                .map(|a| a.reserve_private(extra))
                                .transpose()?
                        } else {
                            None
                        };
                        if folds.iter().any(|fold| {
                            fold.linear.is_some() != (*model_kind == CombineModelKind::Linear)
                                || fold.linear.as_ref().is_some_and(|linear| {
                                    fold.active_input_indices.is_none()
                                        && linear.weights.len() != checked.len()
                                })
                        }) {
                            return Err(ProtoError::Invalid(
                                "combine model kind or input dimension mismatch",
                            ));
                        }
                        let warmup = qsuite_combine::combine_inference_warmup_for_projection(
                            &checked,
                            ts_zscore_col_indices,
                            *ts_norm_window,
                            post_neutralize.as_ref(),
                        );
                        let mut data = session.data.fork_admitted_session();
                        let view = data.prepare(&DataRequest {
                            eval_start,
                            eval_end: Some(sig_end),
                            warmup_days: warmup,
                            universe: qsuite_factor_types::combine::projection_universe(
                                train_universe,
                                sampling.as_ref().and_then(|s| s.scope_universe.as_deref()),
                            ),
                            benchmark: Some(*train_benchmark),
                            min_list_days: *train_min_list_days,
                            fields: qsuite_combine::combine_fields_for_projection(
                                &checked,
                                post_neutralize.as_ref(),
                                feature_neutralize.as_ref(),
                            ),
                            sim_context: None,
                        })?;
                        self.verify_view(view)?;
                        let lease = session.lease_external(session.pool.num_threads(), stop)?;
                        let threads = lease.as_ref().map_or_else(
                            || session.pool.num_threads(),
                            ExternalThreadLease::threads,
                        );
                        let rows = qsuite_combine::predict_on_view_for_window(
                            view,
                            start,
                            qsuite_combine::Projection {
                                preprocess: *preprocess,
                                sampling: sampling.clone(),
                                signal_ema_halflife: *signal_ema_halflife,
                                post_neutralize: post_neutralize.clone(),
                                feature_neutralize: feature_neutralize.clone(),
                                winsor_clip_sigma: *winsor_clip_sigma,
                                ts_norm_window: *ts_norm_window,
                                ts_zscore_col_indices: ts_zscore_col_indices.clone(),
                            },
                            &checked,
                            &folds,
                            self.library,
                            Some(threads),
                            || stop.load(Ordering::Acquire),
                            Some(fold_cb),
                        )
                        .map_err(map_combine_error)?;
                        drop(lease);
                        Ok(Arc::new(DailyFactorTable::from_daily_rows(rows)))
                    },
                )?;
                Ok(("lgbm", table, origin))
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
                source.validate_combine_projection()?;
                let model_bytes = model_blob.bytes(self.attachments)?;
                verify_blob_sha256(model_bytes, model_sha256)?;
                let gru_backend = qsuite_gru::probe_gru_backend();
                let mut key = BacktestSignalKey::for_gru(
                    self.manifest_id.to_owned(),
                    self.exact.0,
                    self.exact.1,
                    spec_hash,
                    train_universe,
                    *train_benchmark,
                    *train_min_list_days,
                    gru_backend,
                    gru_config,
                    extra_factors,
                    model_sha256,
                );
                let digest = key.source_digest;
                if let Some((table, origin)) = self.lookup(digest)? {
                    return Ok(("gru", table, origin));
                }
                let extra_specs = extra_factors
                    .iter()
                    .map(|f| FactorSpec::parse_toml(&f.expr_toml))
                    .collect::<Result<Vec<_>, _>>()?;
                let extras = qsuite_gru::check_gru_extras(&extra_specs)?;
                let align = gru_config.scope_universe.is_none()
                    && !gru_config
                        .feature_neutralize
                        .as_ref()
                        .is_some_and(|f| f.is_cne5())
                    && extras.iter().all(CheckedFactor::is_start_date_invariant);
                let (sig_start, sig_end) = if align { self.aligned } else { self.exact };
                key.start_date = sig_start;
                key.end_date = sig_end;
                let key = key.with_model_hint(digest, align);
                let (table, origin) = self.cache.get_or_load(key, self.admission, stop, || {
                    let _held = self.reserve(source, sig_start, sig_end)?;
                    let models =
                        qsuite_gru::decode_gru_models_blob(model_bytes).map_err(GruError::from)?;
                    gru_config.validate(extras.len()).map_err(GruError::from)?;
                    let warmup =
                        gru_inference_warmup(gru_config, extras.iter().map(|e| e.warmup_days));
                    let mut data = session.data.fork_admitted_session();
                    let view = data.prepare(&DataRequest {
                        eval_start: sig_start,
                        eval_end: Some(sig_end),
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
                    self.verify_view(view)?;
                    let desired = if gru_backend == GruBackendCapability::Cpu {
                        let folds = models
                            .iter()
                            .map(|m| m.fold_index)
                            .collect::<BTreeSet<_>>()
                            .len()
                            .max(1);
                        folds.min(session.pool.num_threads()).max(1)
                    } else {
                        1
                    };
                    let lease = session.lease_external(desired, stop)?;
                    let threads = lease.as_ref().map_or(desired, ExternalThreadLease::threads);
                    let rows = qsuite_gru::predict_gru_signals_on_view_for_backtest(
                        view,
                        &extras,
                        gru_config,
                        &models,
                        Some(threads),
                        stop,
                        Some(fold_cb),
                    )?;
                    drop(lease);
                    Ok(Arc::new(DailyFactorTable::from_daily_rows(rows)))
                })?;
                Ok(("gru", table, origin))
            }
            WireFactorSource::Expr { .. } => unreachable!("expr handled in phase 1a"),
        }
    }
}
