pub(super) mod archive;
use super::backtest_cache::{
    BacktestSignalCache, BacktestSignalKey, CacheOrigin, MarketSnapshotCache, MarketSnapshotKey,
    SignalClaim, SignalLeaderGuard, align_calendar_month_window,
};
use super::*;
use qsuite_backtest::{
    BacktestConfig, BacktestEngine, BacktestError, DailyFactorTable, DividendTaxMode,
    MarketSnapshotBase, MarketView, StampDutyMode,
};
use qsuite_combine::{CombineError, compute_factor_signals_cancellable};
use qsuite_core::TradeDate;
use qsuite_data_engine::DataRequest;
use qsuite_factor_types::backtest::{
    BacktestRunInput, BacktestTiming, CacheLookupStatus, FactorSignalTiming,
};
use qsuite_gru::{GruError, gru_inference_warmup};
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, io::Write, path::Path};

fn config_error(error: impl std::fmt::Display) -> ProtoError {
    ProtoError::Config(error.to_string())
}

fn map_combine_error(error: CombineError) -> ProtoError {
    match error {
        CombineError::Cancelled => ProtoError::Cancelled,
        other => config_error(other),
    }
}

fn cache_status(origin: CacheOrigin) -> CacheLookupStatus {
    match origin {
        CacheOrigin::Hit => CacheLookupStatus::Hit,
        CacheOrigin::SingleFlightShared => CacheLookupStatus::SingleFlightShared,
        CacheOrigin::Miss => CacheLookupStatus::Miss,
    }
}

fn emit_progress(
    on_progress: &mut Option<&mut dyn FnMut(KernelProgress)>,
    stage: &str,
    done: usize,
    total: usize,
    line: String,
) {
    if let Some(cb) = on_progress.as_deref_mut() {
        #[allow(clippy::float_arithmetic, reason = "progress fraction ratio")]
        let fraction = (total > 0).then(|| (done as f64 / total as f64).clamp(0.0, 1.0));
        cb(KernelProgress {
            stage: Some(stage.to_owned()),
            done,
            total,
            line,
            fraction,
        });
    }
}

fn calendar_days_in(calendar: &[TradeDate], first: TradeDate, last: TradeDate) -> usize {
    if first > last {
        return 0;
    }
    let start = calendar.partition_point(|&d| d < first);
    let end = calendar.partition_point(|&d| d <= last);
    end.saturating_sub(start)
}

fn previous_calendar_date(calendar: &[TradeDate], date: TradeDate) -> Option<TradeDate> {
    let idx = calendar.partition_point(|&d| d < date);
    idx.checked_sub(1).and_then(|i| calendar.get(i).copied())
}

struct PreparedExprItem {
    slots: Vec<String>,
    key: BacktestSignalKey,
    sig_start: TradeDate,
    sig_end: TradeDate,
    expr_toml: String,
    reserve_bytes: u64,
}

fn bind_slots(
    factors: &mut BTreeMap<String, Arc<DailyFactorTable>>,
    slots: Vec<String>,
    table: Arc<DailyFactorTable>,
) -> Result<(), ProtoError> {
    if slots.is_empty() {
        return Err(ProtoError::Invalid("missing factor slot"));
    }
    let mut iter = slots.into_iter();
    let first = iter.next().expect("checked non-empty");
    for slot in iter {
        factors.insert(slot, Arc::clone(&table));
    }
    factors.insert(first, table);
    Ok(())
}

impl KernelSession<'_> {
    #[expect(clippy::too_many_arguments)]
    pub(super) fn run_backtest(
        &mut self,
        req: RunBacktestRequest,
        stop: &AtomicBool,
        library: Option<&Path>,
        market_cache: &MarketSnapshotCache,
        signal_cache: &Arc<BacktestSignalCache>,
        plugin_cache: &Arc<plugin_cache::StrategyPluginCache>,
        admission: Option<Arc<ChunkAdmission>>,
        security_count_hint: usize,
        mut on_progress: Option<&mut dyn FnMut(KernelProgress)>,
        enforce_budget: impl Fn(),
    ) -> Result<ComputeResponse, ProtoError> {
        check_stop(stop)?;
        let worker_started = Instant::now();
        let current_abi = WorkerTargetAbi::current();
        if req.plugin_target_abi != current_abi {
            return Err(ProtoError::AbiMismatch(format!(
                "strategy plugin targets {} but worker runs {}",
                req.plugin_target_abi, current_abi
            )));
        }
        let manifest_id_pinned = self
            .data
            .verify_pinned_manifest()
            .map_err(ProtoError::Eval)?;
        let panel_scope = req.affinity_scope();
        let blobs = Arc::new(req.blobs);
        let plugin_bytes = match req.plugin_blob {
            Some(blob_ref) => Some(blob_ref.bytes(&blobs)?),
            None => None,
        };
        let attachments = blobs.clone();
        if let Some(bytes) = plugin_bytes
            && format!("{:x}", Sha256::digest(bytes)) != req.plugin_sha256.to_ascii_lowercase()
        {
            return Err(ProtoError::Invalid("plugin SHA-256 mismatch"));
        }
        let pinned_store = self
            .data
            .open_pinned_store(manifest_id_pinned.as_str())
            .map_err(ProtoError::Eval)?;
        let store = &pinned_store;
        let latest_trade_date: TradeDate = store
            .read_manifest()
            .map_err(config_error)?
            .latest_trade_date
            .parse()
            .map_err(config_error)?;
        let calendar = store.read_trading_calendar().map_err(config_error)?;
        let cal_dates = calendar.dates();
        let start = req.start_date;
        let end = req.end_date.unwrap_or(latest_trade_date);
        let mut config = BacktestConfig {
            benchmark: req.benchmark,
            lookback_days: req.lookback_days,
            initial_cash: req.initial_cash,
            subportfolios: req.subportfolios.clone(),
            future_margin_rate: req.future_margin_rate,
            future_maintenance_margin_rate: req.future_maintenance_margin_rate,
            future_open_commission_rate: req.future_open_commission_rate,
            future_close_yesterday_commission_rate: req.future_close_yesterday_commission_rate,
            future_close_today_commission_rate: req.future_close_today_commission_rate,
            future_slippage_ticks: req.future_slippage_ticks,
            commission_rate: req.commission_rate,
            min_commission: req.min_commission,
            etf_min_commission: req.etf_min_commission,
            transfer_fee_rate: req.transfer_fee_rate,
            slippage_bps: req.slippage_bps,
            slippage_ticks: req.slippage_ticks,
            risk_free_rate: req.risk_free_rate,
            holdings_attribution: req.holdings_attribution,
            max_volume_ratio: req.max_volume_ratio,
            stamp_duty: match req.stamp_duty.as_str() {
                "historical" => StampDutyMode::Historical,
                s => StampDutyMode::Fixed(s.parse().map_err(config_error)?),
            },
            dividend_tax: match req.dividend_tax.as_str() {
                "statutory" => DividendTaxMode::Statutory,
                "none" => DividendTaxMode::None,
                _ => return Err(ProtoError::Invalid("dividend_tax")),
            },
            ..BacktestConfig::new(start, end)
        };
        config.validate().map_err(config_error)?;
        let window = MarketSnapshotBase::resolve_window(store, start, end, config.lookback_days)
            .map_err(config_error)?;
        let manifest_id = window.manifest_id;
        if req
            .market_manifest
            .as_ref()
            .is_some_and(|expected| expected != &manifest_id)
        {
            return Err(ProtoError::Invalid("backtest market snapshot changed"));
        }
        let total_days = window.eval_trading_days;
        let eval_first = cal_dates[cal_dates.partition_point(|&d| d < start)];
        let eval_last = cal_dates[cal_dates.partition_point(|&d| d <= end) - 1];
        // `DataEngine::prepare` with `sim_context: None` sets `lookback() = 1`, so signal
        // tables always include the prior trading session (`T-1`) for Day-0 `BeforeTrading` /
        // `OnBarOpen` lookups. Keep that session when slicing aligned cache entries.
        let prev_before_start = previous_calendar_date(cal_dates, eval_first).unwrap_or(eval_first);
        let sec_hint = security_count_hint as u64;
        let gru_backend = qsuite_gru::probe_gru_backend();
        let sessions = self.data.session_factory();
        let library = library.map(Path::to_owned);

        let mounted_factor_count = req.mounted_factors.len();
        let mut factor_cache_hits = 0usize;
        let mut factor_single_flight_waits = 0usize;
        let mut factor_details = Vec::with_capacity(mounted_factor_count);
        let factor_signal_ms = if mounted_factor_count > 0 {
            emit_progress(
                &mut on_progress,
                "因子信号生成",
                0,
                total_days,
                String::new(),
            );
            let factor_started = Instant::now();

            let mut pending_exprs = Vec::new();
            let mut model_items = Vec::new();
            for item in req.mounted_factors {
                match item.source {
                    WireFactorSource::Expr { expr_toml } => {
                        let spec = FactorSpec::parse_toml(&expr_toml)?;
                        let checked = check_factor(&spec)?;
                        let (sig_start, sig_end) = if checked.is_start_date_invariant() {
                            align_calendar_month_window(
                                cal_dates,
                                eval_first,
                                eval_last,
                                latest_trade_date,
                            )
                        } else {
                            (start, end)
                        };
                        let aligned_days =
                            calendar_days_in(cal_dates, sig_start, sig_end).max(1) as u64;
                        let reserve_bytes = estimate_factor_signal_bytes(
                            &WireFactorSource::Expr {
                                expr_toml: String::new(),
                            },
                            aligned_days,
                            sec_hint,
                        );
                        let key = BacktestSignalKey::for_expr(
                            manifest_id.clone(),
                            sig_start,
                            sig_end,
                            &checked,
                            &expr_toml,
                            &req.study_universe,
                            req.study_benchmark,
                            req.study_min_list_days,
                        );
                        pending_exprs.push(PreparedExprItem {
                            slots: item.slots,
                            key,
                            sig_start,
                            sig_end,
                            expr_toml,
                            reserve_bytes,
                        });
                    }
                    other => model_items.push((item.slots, other)),
                }
            }

            // Phase 1a: Resolve Expr mounted factors via deadlock-free claim_or_probe.
            // Only claimed Single-Flight Leaders enter ComputePool; Followers wait outside the pool.
            while !pending_exprs.is_empty() {
                check_stop(stop)?;
                let mut leaders: Vec<(PreparedExprItem, SignalLeaderGuard)> = Vec::new();
                let mut waiting = Vec::new();
                for item in std::mem::take(&mut pending_exprs) {
                    let probe_started = Instant::now();
                    match signal_cache.claim_or_probe(item.key.clone()) {
                        SignalClaim::Hit(table) => {
                            let slots = item.slots.clone();
                            bind_slots(
                                &mut config.factors,
                                item.slots,
                                Arc::new(table.windowed(prev_before_start, eval_last)),
                            )?;
                            factor_cache_hits += 1;
                            factor_details.push(FactorSignalTiming {
                                slots,
                                kind: "expr".into(),
                                duration_ms: probe_started.elapsed().as_millis() as u64,
                                cache_status: CacheLookupStatus::Hit,
                            });
                        }
                        SignalClaim::Follower(flight) => {
                            waiting.push((item, flight, probe_started));
                        }
                        SignalClaim::Leader(guard) => {
                            leaders.push((item, guard));
                        }
                    }
                }
                if !leaders.is_empty() {
                    let study_universe = req.study_universe.clone();
                    let study_benchmark = req.study_benchmark;
                    let study_min_list_days = req.study_min_list_days;
                    let pool_sessions = sessions.clone();
                    let pool_admission = admission.clone();
                    let (outputs, _) = self.pool.evaluate_cancellable(
                        leaders,
                        stop,
                        move |(item, guard), stop| -> Result<_, ProtoError> {
                            let item_started = Instant::now();
                            check_stop(stop)?;
                            let _held = pool_admission
                                .as_deref()
                                .filter(|_| item.reserve_bytes > 0)
                                .map(|a| a.reserve_private(item.reserve_bytes))
                                .transpose()?;
                            let mut data = pool_sessions.open();
                            let spec = FactorSpec::parse_toml(&item.expr_toml)?;
                            let rows = match compute_factor_signals_cancellable(
                                &mut data,
                                item.sig_start,
                                item.sig_end,
                                &study_universe,
                                study_benchmark,
                                study_min_list_days,
                                &spec,
                                stop,
                            )
                            .map_err(map_combine_error)
                            {
                                Ok(rows) => rows,
                                Err(ProtoError::Cancelled) => {
                                    drop(guard);
                                    return Err(ProtoError::Cancelled);
                                }
                                Err(err) => {
                                    guard.fail(&err);
                                    return Err(err);
                                }
                            };
                            let table = Arc::new(DailyFactorTable::from_daily_rows(rows));
                            drop(_held);
                            guard.publish(Arc::clone(&table));
                            let duration_ms = item_started.elapsed().as_millis() as u64;
                            Ok((item.slots, table, duration_ms))
                        },
                    );
                    let mut produced = false;
                    for output in outputs {
                        let (slots, table, duration_ms) = output?;
                        let detail_slots = slots.clone();
                        bind_slots(
                            &mut config.factors,
                            slots,
                            Arc::new(table.windowed(prev_before_start, eval_last)),
                        )?;
                        factor_details.push(FactorSignalTiming {
                            slots: detail_slots,
                            kind: "expr".into(),
                            duration_ms,
                            cache_status: CacheLookupStatus::Miss,
                        });
                        produced = true;
                    }
                    if produced {
                        enforce_budget();
                    }
                }
                for (item, flight, wait_started) in waiting {
                    if let Some(table) = flight.wait(stop, admission.as_deref())? {
                        let slots = item.slots.clone();
                        bind_slots(
                            &mut config.factors,
                            item.slots,
                            Arc::new(table.windowed(prev_before_start, eval_last)),
                        )?;
                        factor_single_flight_waits += 1;
                        factor_details.push(FactorSignalTiming {
                            slots,
                            kind: "expr".into(),
                            duration_ms: wait_started.elapsed().as_millis() as u64,
                            cache_status: CacheLookupStatus::SingleFlightShared,
                        });
                    } else {
                        pending_exprs.push(item);
                    }
                }
            }

            // Phase 1b: Resolve LGBM / GRU factors outside ComputePool with dynamic multi-core
            // burst leasing (0 leased threads during DataEngine::prepare; lease dropped before
            // strategy loop).
            for (slots, source) in model_items {
                check_stop(stop)?;
                let item_started = Instant::now();
                let slots_copy = slots.clone();
                let (kind, table, origin) = match source {
                    WireFactorSource::Combine {
                        model_kind,
                        preprocess,
                        sampling,
                        signal_ema_halflife,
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
                        let model_bytes = model_blob.bytes(&attachments)?;
                        verify_blob_sha256(model_bytes, &model_sha256)?;
                        let specs = input_exprs
                            .iter()
                            .map(|s| FactorSpec::parse_toml(s))
                            .collect::<Result<Vec<_>, _>>()?;
                        let checked = specs
                            .iter()
                            .map(check_factor)
                            .collect::<Result<Vec<_>, _>>()?;
                        let extra_specs = extra_exprs
                            .iter()
                            .map(|s| FactorSpec::parse_toml(s))
                            .collect::<Result<Vec<_>, _>>()?;
                        let extra_checked = extra_specs.iter().map(check_factor).collect::<Result<
                            Vec<_>,
                            _,
                        >>(
                        )?;
                        let mut unified_checked =
                            Vec::with_capacity(checked.len() + extra_checked.len());
                        unified_checked.extend(checked.iter().cloned());
                        unified_checked.extend(extra_checked.iter().cloned());
                        let (sig_start, sig_end) = if unified_checked
                            .iter()
                            .all(CheckedFactor::is_start_date_invariant)
                        {
                            align_calendar_month_window(
                                cal_dates,
                                eval_first,
                                eval_last,
                                latest_trade_date,
                            )
                        } else {
                            (start, end)
                        };
                        let aligned_days =
                            calendar_days_in(cal_dates, sig_start, sig_end).max(1) as u64;
                        let reserve_bytes = estimate_factor_signal_bytes(
                            &WireFactorSource::Combine {
                                model_kind,
                                preprocess,
                                sampling: sampling.clone(),
                                signal_ema_halflife,
                                winsor_clip_sigma,
                                train_universe: train_universe.clone(),
                                train_benchmark,
                                train_min_list_days,
                                input_exprs: Vec::new(),
                                extra_exprs: extra_exprs.clone(),
                                ts_norm_window,
                                ts_zscore_col_indices: ts_zscore_col_indices.clone(),
                                model_sha256: String::new(),
                                model_blob,
                            },
                            aligned_days,
                            sec_hint,
                        );
                        let key = BacktestSignalKey::for_combine(
                            manifest_id.clone(),
                            sig_start,
                            sig_end,
                            model_kind,
                            preprocess,
                            sampling.as_ref(),
                            signal_ema_halflife,
                            winsor_clip_sigma,
                            &train_universe,
                            train_benchmark,
                            train_min_list_days,
                            &checked,
                            &input_exprs,
                            &extra_checked,
                            &extra_exprs,
                            ts_norm_window,
                            &ts_zscore_col_indices,
                            &model_sha256,
                        );
                        let mut last_hb: Option<Instant> = None;
                        let mut fold_cb = |k: usize, n: usize| {
                            if last_hb.is_none_or(|t| t.elapsed() >= Duration::from_secs(2)) {
                                emit_progress(
                                    &mut on_progress,
                                    "因子信号生成",
                                    0,
                                    total_days,
                                    format!("因子信号生成（{k}/{n} 折）"),
                                );
                                last_hb = Some(Instant::now());
                            }
                        };
                        let (table, origin) =
                            signal_cache.get_or_load(key, admission.as_deref(), stop, || {
                                let _held = admission
                                    .as_deref()
                                    .filter(|_| reserve_bytes > 0)
                                    .map(|a| a.reserve_private(reserve_bytes))
                                    .transpose()?;
                                let fold_models =
                                    qsuite_factor_types::combine::decode_fold_models_blob(
                                        model_bytes,
                                    )
                                    .map_err(|e| ProtoError::Parse(e.to_string()))?;
                                let warmup = qsuite_combine::combine_inference_warmup(
                                    &unified_checked,
                                    &ts_zscore_col_indices,
                                    ts_norm_window,
                                );
                                let fields = qsuite_combine::combine_fields(&unified_checked);
                                let earliest =
                                    fold_models.iter().map(|m| m.pred_start).min().unwrap();
                                let extend_for_ema =
                                    signal_ema_halflife.is_some() && earliest < sig_start;
                                let mut data = sessions.open();
                                let view = data.prepare(&DataRequest {
                                    eval_start: if extend_for_ema { earliest } else { sig_start },
                                    eval_end: Some(sig_end),
                                    warmup_days: warmup,
                                    universe: train_universe,
                                    benchmark: Some(train_benchmark),
                                    min_list_days: train_min_list_days,
                                    fields,
                                    sim_context: None,
                                })?;
                                let target_first = if extend_for_ema {
                                    let dates = view.panel_view().cn_a_dates();
                                    let idx = dates.partition_point(|&d| d < sig_start);
                                    dates.get(idx.saturating_sub(1)).copied()
                                } else {
                                    None
                                };
                                check_stop(stop)?;
                                let lease = self.lease_external(self.pool.num_threads(), stop)?;
                                let threads = lease.as_ref().map_or_else(
                                    || self.pool.num_threads(),
                                    ExternalThreadLease::threads,
                                );
                                let mut rows = qsuite_combine::predict_on_view_with_progress(
                                    view,
                                    qsuite_combine::Projection {
                                        preprocess,
                                        sampling,
                                        signal_ema_halflife,
                                        winsor_clip_sigma,
                                        ts_norm_window,
                                        ts_zscore_col_indices,
                                    },
                                    &unified_checked,
                                    &fold_models,
                                    library.as_deref(),
                                    Some(threads),
                                    || stop.load(Ordering::Acquire),
                                    Some(&mut fold_cb),
                                )
                                .map_err(map_combine_error)?;
                                if let Some(first_date) = target_first {
                                    rows.retain(|&date, _| date >= first_date);
                                }
                                drop(lease);
                                Ok(Arc::new(DailyFactorTable::from_daily_rows(rows)))
                            })?;
                        ("lgbm", table, origin)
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
                        let model_bytes = model_blob.bytes(&attachments)?;
                        verify_blob_sha256(model_bytes, &model_sha256)?;
                        let extra_specs = extra_factors
                            .iter()
                            .map(|f| FactorSpec::parse_toml(&f.expr_toml))
                            .collect::<Result<Vec<_>, _>>()?;
                        let extras = qsuite_gru::check_gru_extras(&extra_specs)?;
                        let (sig_start, sig_end) =
                            if extras.iter().all(CheckedFactor::is_start_date_invariant) {
                                align_calendar_month_window(
                                    cal_dates,
                                    eval_first,
                                    eval_last,
                                    latest_trade_date,
                                )
                            } else {
                                (start, end)
                            };
                        let aligned_days =
                            calendar_days_in(cal_dates, sig_start, sig_end).max(1) as u64;
                        let reserve_bytes = estimate_factor_signal_bytes(
                            &WireFactorSource::Gru {
                                spec_hash: String::new(),
                                train_universe: train_universe.clone(),
                                train_benchmark,
                                train_min_list_days,
                                gru_config: gru_config.clone(),
                                extra_factors: Vec::new(),
                                model_sha256: String::new(),
                                model_blob,
                            },
                            aligned_days,
                            sec_hint,
                        );
                        let key = BacktestSignalKey::for_gru(
                            manifest_id.clone(),
                            sig_start,
                            sig_end,
                            &spec_hash,
                            &train_universe,
                            train_benchmark,
                            train_min_list_days,
                            gru_backend,
                            &gru_config,
                            &extra_factors,
                            &model_sha256,
                        );
                        let mut last_hb: Option<Instant> = None;
                        let mut fold_cb = |k: usize, n: usize| {
                            if last_hb.is_none_or(|t| t.elapsed() >= Duration::from_secs(2)) {
                                emit_progress(
                                    &mut on_progress,
                                    "因子信号生成",
                                    0,
                                    total_days,
                                    format!("因子信号生成（{k}/{n} 折）"),
                                );
                                last_hb = Some(Instant::now());
                            }
                        };
                        let (table, origin) =
                            signal_cache.get_or_load(key, admission.as_deref(), stop, || {
                                let _held = admission
                                    .as_deref()
                                    .filter(|_| reserve_bytes > 0)
                                    .map(|a| a.reserve_private(reserve_bytes))
                                    .transpose()?;
                                let models = qsuite_gru::decode_gru_models_blob(model_bytes)
                                    .map_err(GruError::from)?;
                                gru_config.validate(extras.len()).map_err(GruError::from)?;
                                let warmup = gru_inference_warmup(
                                    &gru_config,
                                    extras.iter().map(|e| e.warmup_days),
                                );
                                let mut data = sessions.open();
                                let view = data.prepare(&DataRequest {
                                    eval_start: sig_start,
                                    eval_end: Some(sig_end),
                                    universe: train_universe,
                                    benchmark: Some(train_benchmark),
                                    min_list_days: train_min_list_days,
                                    warmup_days: warmup,
                                    fields: qsuite_gru::feature_fields(
                                        gru_config.feature_set,
                                        &extras,
                                    ),
                                    sim_context: None,
                                })?;
                                check_stop(stop)?;
                                let desired = if gru_backend == GruBackendCapability::Cpu {
                                    let folds = models
                                        .iter()
                                        .map(|m| m.fold_index)
                                        .collect::<BTreeSet<_>>()
                                        .len()
                                        .max(1);
                                    folds.min(self.pool.num_threads()).max(1)
                                } else {
                                    1
                                };
                                let lease = self.lease_external(desired, stop)?;
                                let threads =
                                    lease.as_ref().map_or(desired, ExternalThreadLease::threads);
                                let rows = qsuite_gru::predict_gru_signals_on_view_for_backtest(
                                    view,
                                    &extras,
                                    &gru_config,
                                    &models,
                                    Some(threads),
                                    stop,
                                    Some(&mut fold_cb),
                                )?;
                                drop(lease);
                                Ok(Arc::new(DailyFactorTable::from_daily_rows(rows)))
                            })?;
                        ("gru", table, origin)
                    }
                    WireFactorSource::Expr { .. } => {
                        unreachable!("expr handled in phase 1a")
                    }
                };
                match origin {
                    CacheOrigin::Hit => factor_cache_hits += 1,
                    CacheOrigin::SingleFlightShared => factor_single_flight_waits += 1,
                    CacheOrigin::Miss => enforce_budget(),
                }
                bind_slots(
                    &mut config.factors,
                    slots,
                    Arc::new(table.windowed(prev_before_start, eval_last)),
                )?;
                factor_details.push(FactorSignalTiming {
                    slots: slots_copy,
                    kind: kind.into(),
                    duration_ms: item_started.elapsed().as_millis() as u64,
                    cache_status: cache_status(origin),
                });
            }
            factor_started.elapsed().as_millis() as u64
        } else {
            0
        };

        emit_progress(
            &mut on_progress,
            "行情数据装载",
            0,
            total_days,
            String::new(),
        );
        let market_started = Instant::now();
        let (mkt_first, mkt_last) = align_calendar_month_window(
            cal_dates,
            window.first_date,
            window.last_date,
            latest_trade_date,
        );
        let mkt_loaded_days = calendar_days_in(cal_dates, mkt_first, mkt_last).max(1);
        let market_key = MarketSnapshotKey {
            manifest_id,
            first_date: mkt_first,
            last_date: mkt_last,
        };
        let (base, market_origin) =
            market_cache.get_or_load(market_key, admission.as_deref(), stop, || {
                // ABI v3 compact SoA base uses ~166 B/cell (self-describing Price/Money/Qty + time_ms);
                // reserve 192 B/cell for transient load buffers using the aligned trading-day count.
                let reserve = (mkt_loaded_days as u64)
                    .saturating_mul(sec_hint)
                    .saturating_mul(192);
                let _held = admission
                    .as_deref()
                    .filter(|_| reserve > 0)
                    .map(|a| a.reserve_private(reserve))
                    .transpose()?;
                MarketSnapshotBase::load_range(store, mkt_first, mkt_last).map_err(config_error)
            })?;
        if market_origin == CacheOrigin::Miss {
            enforce_budget();
        }
        let market = MarketView::from_base(
            base,
            store,
            start,
            end,
            config.lookback_days,
            config.benchmark,
        )
        .map_err(config_error)?;
        let market_load_ms = market_started.elapsed().as_millis() as u64;
        let market_cache_status = cache_status(market_origin);
        check_stop(stop)?;

        check_stop(stop)?;
        // Acquire bounded plugin handle & fresh strategy instance BEFORE leasing compute threads
        // so all-busy waits never hold thread permits or oversubscribe resources.
        let mut strategy = plugin_cache.acquire_strategy(
            &req.plugin_target_abi,
            &req.plugin_sha256,
            plugin_bytes,
            stop,
        )?;
        let _lease = self.lease_external(1, stop)?;
        emit_progress(
            &mut on_progress,
            "策略回测循环",
            0,
            total_days,
            String::new(),
        );
        let engine_started = Instant::now();
        let mut logs = Vec::new();
        let mut archive = archive::Archive::default();
        let mut last_sent_done = 0usize;
        let mut last_sent_at = Instant::now();
        let mut day_cb = |done: usize, total: usize| {
            let should_send = done == 1
                || done == total
                || (done.saturating_sub(last_sent_done) >= 50
                    && last_sent_at.elapsed() >= Duration::from_millis(500))
                || last_sent_at.elapsed() >= Duration::from_secs(2);
            if should_send {
                emit_progress(&mut on_progress, "策略回测循环", done, total, String::new());
                last_sent_done = done;
                last_sent_at = Instant::now();
            }
        };
        let result = BacktestEngine::run_with_outputs(
            market,
            config,
            &mut *strategy,
            &req.params,
            (Some(&mut logs), Some(&mut archive)),
            Some(stop),
            Some(&mut day_cb),
        )
        .map_err(|e| match e {
            BacktestError::Cancelled => ProtoError::Cancelled,
            e => config_error(e),
        })?;
        let position_chunks = archive.finish_file()?;
        archive.write_all(&logs)?;
        let log_chunks = archive.finish_file()?;
        let engine_exec_ms = engine_started.elapsed().as_millis() as u64;
        let sum_ms = factor_signal_ms
            .saturating_add(market_load_ms)
            .saturating_add(engine_exec_ms);
        let worker_total_ms = (worker_started.elapsed().as_millis() as u64).max(sum_ms);
        let mut run: BacktestRunInput = (&result).into();
        run.timing = Some(BacktestTiming {
            worker_total_ms,
            factor_signal_ms,
            market_load_ms,
            engine_exec_ms,
            mounted_factor_count,
            factor_cache_hits,
            factor_single_flight_waits,
            market_cache_status,
            factor_details,
        });
        Ok(ComputeResponse::BacktestCompleted(Box::new(
            RunBacktestOutput {
                panel_scope,
                run,
                position_chunks,
                log_chunks,
                archive: archive.bytes,
            },
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_backtest_verifies_offset_mounted_model_blobs_after_plugin_blob() {
        use qsuite_core::{
            Board, DailyBar, RiskStatus, SecurityId, SecurityInfo, TradeStatus, TradingCalendar,
        };
        use qsuite_eval::UniverseSpec;
        use qsuite_factor_types::combine::{CombineModelKind, FeaturePreprocess};
        use qsuite_factor_types::gru::GruTrainConfig;

        let dir = tempfile::tempdir().unwrap();
        let store = qsuite_store::DataStore::new(dir.path());
        let day: TradeDate = "2024-01-02".parse().unwrap();
        let listed: TradeDate = "2018-01-01".parse().unwrap();
        let sec: SecurityId = "000001.SZ".parse().unwrap();
        store
            .publish_trading_calendar(
                &TradingCalendar::new(vec!["1990-12-19".parse().unwrap(), day]).unwrap(),
            )
            .unwrap();
        store
            .publish_security_info(&[
                SecurityInfo::stock(sec, Board::Main, "PingAn", listed, None).unwrap(),
            ])
            .unwrap();
        store
            .publish_market_tables(
                &[],
                &[(
                    2024,
                    vec![DailyBar {
                        security_id: sec,
                        trade_date: day,
                        open: 10.into(),
                        high: 10.into(),
                        low: 10.into(),
                        close: 10.into(),
                        pre_close: 10.into(),
                        volume: 1000,
                        amount: 10_000.into(),
                        has_price_limit: false,
                        limit_up: Default::default(),
                        limit_down: Default::default(),
                        trade_status: TradeStatus::Trading,
                        risk_status: RiskStatus::Normal,
                    }],
                )]
                .into(),
                true,
            )
            .unwrap();

        let kernel = ComputeKernel::new(
            Arc::new(SharedDataEngine::new(store)),
            Arc::new(ComputePool::new(1)),
            Arc::new(DedupPanelCache::new(0)),
        );

        let plugin_bytes = b"\x7fELF-fake-plugin-payload";
        let plugin_sha256 = sha256_hex(plugin_bytes);
        let combine_bytes = b"not-valid-fold-model-payload";
        let combine_sha256 = sha256_hex(combine_bytes);
        let gru_bytes = b"not-valid-gru-model-payload";
        let gru_sha256 = sha256_hex(gru_bytes);

        let roundtrip = |req: RunBacktestRequest| -> RunBacktestRequest {
            let frame = MasterToWorker::Request {
                req_id: 1,
                manifest_id: None,
                estimated_core_secs: None,
                payload: ComputeRequest::RunBacktest(Box::new(req)),
            }
            .encode()
            .unwrap();
            let MasterToWorker::Request {
                payload: ComputeRequest::RunBacktest(decoded),
                ..
            } = MasterToWorker::decode(&frame).unwrap()
            else {
                panic!("expected RunBacktest");
            };
            *decoded
        };

        let make_req =
            |plugin_blob: BlobRef, blobs: Vec<u8>, source: WireFactorSource| RunBacktestRequest {
                plugin_sha256: plugin_sha256.clone(),
                plugin_target_abi: WorkerTargetAbi::current(),
                plugin_blob: Some(plugin_blob),
                blobs,
                start_date: day,
                end_date: Some(day),
                lookback_days: 0,
                study_universe: UniverseSpec::AllStock,
                study_benchmark: None,
                study_min_list_days: 0,
                benchmark: None,
                stamp_duty: "historical".into(),
                dividend_tax: "statutory".into(),
                initial_cash: rust_decimal::Decimal::from(1_000_000),
                subportfolios: Vec::new(),
                future_margin_rate: rust_decimal::Decimal::new(12, 2),
                future_maintenance_margin_rate: rust_decimal::Decimal::new(8, 2),
                future_open_commission_rate: rust_decimal::Decimal::new(23, 6),
                future_close_yesterday_commission_rate: rust_decimal::Decimal::new(23, 6),
                future_close_today_commission_rate: rust_decimal::Decimal::new(23, 5),
                future_slippage_ticks: 1,
                commission_rate: rust_decimal::Decimal::ZERO,
                min_commission: rust_decimal::Decimal::ZERO,
                etf_min_commission: rust_decimal::Decimal::ZERO,
                transfer_fee_rate: rust_decimal::Decimal::ZERO,
                slippage_bps: rust_decimal::Decimal::ZERO,
                slippage_ticks: 0,
                risk_free_rate: rust_decimal::Decimal::ZERO,
                holdings_attribution: false,
                market_manifest: None,
                max_volume_ratio: rust_decimal::Decimal::ONE,
                mounted_factors: vec![WireBacktestFactor {
                    slots: vec!["alpha".into()],
                    source,
                }],
                params: BTreeMap::new(),
            };

        let mut combine_builder = BlobAttachmentBuilder::new();
        let plugin_blob = combine_builder
            .attach_bytes(&plugin_sha256, plugin_bytes)
            .unwrap();
        let combine_blob = combine_builder
            .attach_bytes(&combine_sha256, combine_bytes)
            .unwrap();
        assert_eq!(plugin_blob.offset, 0);
        assert_eq!(combine_blob.offset as usize, plugin_bytes.len());
        let combine_req = roundtrip(make_req(
            plugin_blob,
            combine_builder.into_bytes(),
            WireFactorSource::Combine {
                model_kind: CombineModelKind::Linear,
                preprocess: FeaturePreprocess::None,
                sampling: None,
                signal_ema_halflife: None,
                winsor_clip_sigma: None,
                train_universe: UniverseSpec::AllStock,
                train_benchmark: sec,
                train_min_list_days: 0,
                input_exprs: Vec::new(),
                extra_exprs: Vec::new(),
                ts_norm_window: None,
                ts_zscore_col_indices: Vec::new(),
                model_sha256: combine_sha256.clone(),
                model_blob: combine_blob,
            },
        ));
        let stop = AtomicBool::new(false);
        let res = kernel.execute(
            ComputeRequest::RunBacktest(Box::new(combine_req.clone())),
            &stop,
        );
        assert!(
            matches!(res, Err(ProtoError::Parse(_))),
            "expected Combine blob SHA check to pass and fail in decode_fold_models_blob, got {res:?}"
        );

        let mut gru_builder = BlobAttachmentBuilder::new();
        let gru_plugin_blob = gru_builder
            .attach_bytes(&plugin_sha256, plugin_bytes)
            .unwrap();
        let gru_blob = gru_builder.attach_bytes(&gru_sha256, gru_bytes).unwrap();
        assert_eq!(gru_plugin_blob.offset, 0);
        assert_eq!(gru_blob.offset as usize, plugin_bytes.len());
        let gru_req = roundtrip(make_req(
            gru_plugin_blob,
            gru_builder.into_bytes(),
            WireFactorSource::Gru {
                spec_hash: "spec".into(),
                train_universe: UniverseSpec::AllStock,
                train_benchmark: sec,
                train_min_list_days: 0,
                gru_config: GruTrainConfig::default(),
                extra_factors: Vec::new(),
                model_sha256: gru_sha256,
                model_blob: gru_blob,
            },
        ));
        let res = kernel.execute(ComputeRequest::RunBacktest(Box::new(gru_req)), &stop);
        assert!(
            matches!(res, Err(ProtoError::Parse(_))),
            "expected GRU blob SHA check to pass and fail in decode_gru_models_blob, got {res:?}"
        );

        // Reproducing the pre-fix bug (offset = 0) fails with blob sha256 mismatch.
        let mut buggy_req = combine_req;
        if let WireFactorSource::Combine { model_blob, .. } =
            &mut buggy_req.mounted_factors[0].source
        {
            model_blob.offset = 0;
        }
        let res = kernel.execute(ComputeRequest::RunBacktest(Box::new(buggy_req)), &stop);
        assert!(
            matches!(res, Err(ProtoError::Invalid("blob sha256 mismatch"))),
            "expected blob sha256 mismatch for unshifted offset=0, got {res:?}"
        );
    }
}
