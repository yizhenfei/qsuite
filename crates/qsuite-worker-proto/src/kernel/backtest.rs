use super::backtest_cache::{MarketLoadOrigin, MarketSnapshotCache, MarketSnapshotKey};
use super::*;
use qsuite_backtest::{
    BacktestConfig, BacktestEngine, BacktestError, DividendTaxMode, MarketSnapshotBase, MarketView,
    StampDutyMode,
};
use qsuite_combine::{
    CombineError, compute_factor_signals_cancellable, predict_combo_signals_with_threads,
};
use qsuite_strategy_sdk::FactorView;
use sha2::{Digest, Sha256};
use std::{io::Write, path::Path};

fn config_error(error: impl std::fmt::Display) -> ProtoError {
    ProtoError::Config(error.to_string())
}
impl KernelSession<'_> {
    #[expect(clippy::too_many_arguments)]
    pub(super) fn run_backtest(
        &mut self,
        req: RunBacktestRequest,
        stop: &AtomicBool,
        library: Option<&Path>,
        market_cache: &MarketSnapshotCache,
        admission: Option<&ChunkAdmission>,
        security_count_hint: usize,
        enforce_budget: impl FnOnce(),
    ) -> Result<ComputeResponse, ProtoError> {
        check_stop(stop)?;
        let current_abi = WorkerTargetAbi::current();
        if req.plugin_target_abi != current_abi {
            return Err(ProtoError::AbiMismatch(format!(
                "strategy plugin targets {} but worker runs {}",
                req.plugin_target_abi, current_abi
            )));
        }
        self.data
            .verify_pinned_manifest()
            .map_err(ProtoError::Eval)?;
        let blobs = Arc::new(req.blobs);
        let bytes = req.plugin_blob.bytes(&blobs)?;
        let attachments = blobs.clone();
        if format!("{:x}", Sha256::digest(bytes)) != req.plugin_sha256 {
            return Err(ProtoError::Invalid("plugin SHA-256 mismatch"));
        }
        let store = self.data.store();
        let start = req.start_date;
        let end = match req.end_date {
            Some(d) => d,
            None => store
                .read_manifest()
                .map_err(config_error)?
                .latest_trade_date
                .parse()
                .map_err(config_error)?,
        };
        let mut config = BacktestConfig {
            benchmark: req.benchmark,
            lookback_days: req.lookback_days,
            initial_cash: req.initial_cash,
            commission_rate: req.commission_rate,
            min_commission: req.min_commission,
            etf_min_commission: req.etf_min_commission,
            transfer_fee_rate: req.transfer_fee_rate,
            slippage_bps: req.slippage_bps,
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
        let sessions = self.data.session_factory();
        let library = library.map(Path::to_owned);
        let panel_scope = format!(
            "backtest:{}:{}:{}:{:?}:{}",
            start, end, req.study_universe, req.study_benchmark, req.study_min_list_days
        );
        let (outputs, _) =
            self.pool
                .evaluate_cancellable(req.mounted_factors, stop, move |item, stop| {
                    check_stop(stop)?;
                    let mut data = sessions.open();
                    let rows = match item.source {
                        WireBacktestFactorSource::Expr { expr_toml } => {
                            compute_factor_signals_cancellable(
                                &mut data,
                                start,
                                end,
                                &req.study_universe,
                                req.study_benchmark,
                                req.study_min_list_days,
                                &FactorSpec::parse_toml(&expr_toml)?,
                                stop,
                            )
                        }
                        source @ WireBacktestFactorSource::Gru { .. } => {
                            Ok(super::gru::backtest_signals(
                                &mut data,
                                start,
                                end,
                                &source,
                                &attachments,
                                stop,
                            )?)
                        }
                        WireBacktestFactorSource::Lgbm {
                            preprocess,
                            train_universe,
                            train_benchmark,
                            train_min_list_days,
                            input_exprs,
                            fold_models,
                        } => {
                            let specs = input_exprs
                                .iter()
                                .map(|s| FactorSpec::parse_toml(s))
                                .collect::<Result<Vec<_>, _>>()?;
                            predict_combo_signals_with_threads(
                                &mut data,
                                start,
                                end,
                                &train_universe,
                                Some(train_benchmark),
                                train_min_list_days,
                                preprocess,
                                &specs,
                                &fold_models,
                                library.as_deref(),
                                Some(1),
                                stop,
                            )
                        }
                    }
                    .map_err(|e| match e {
                        CombineError::Cancelled => ProtoError::Cancelled,
                        e => config_error(e),
                    })?;
                    let mut daily = BTreeMap::new();
                    for (date, rows) in rows {
                        check_stop(stop)?;
                        let mut values = rows
                            .into_iter()
                            .map(|(id, value)| {
                                Ok(FactorView {
                                    symbol: id.to_string().parse().map_err(config_error)?,
                                    value,
                                })
                            })
                            .collect::<Result<Vec<_>, ProtoError>>()?;
                        values.sort_by_key(|v| v.symbol);
                        daily.insert(date, values);
                    }
                    Ok::<_, ProtoError>((item.slots, daily))
                });
        check_stop(stop)?;
        for output in outputs {
            let (mut slots, daily) = output?;
            let last = slots
                .pop()
                .ok_or(ProtoError::Invalid("missing factor slot"))?;
            for slot in slots {
                config.factors.insert(slot, daily.clone());
            }
            config.factors.insert(last, daily);
        }
        let dir = tempfile::tempdir()?;
        let path = dir.path().join(format!(
            "{}.{}",
            req.plugin_sha256,
            std::env::consts::DLL_EXTENSION
        ));
        let mut file = tempfile::NamedTempFile::new_in(dir.path())?;
        file.write_all(bytes)?;
        drop(file.persist(&path).map_err(|e| e.error)?);
        check_stop(stop)?;
        let (manifest_id, first_date, last_date) =
            MarketSnapshotBase::resolve_window(store, start, end, config.lookback_days)
                .map_err(config_error)?;
        let market_key = MarketSnapshotKey {
            manifest_id,
            first_date,
            last_date,
        };
        let (base, origin) = market_cache.get_or_load(market_key, admission, stop, || {
            let days = (last_date.days_since_epoch() - first_date.days_since_epoch()).max(1) as u64;
            let trading_days = days.saturating_mul(5) / 7;
            // Compact SoA base uses 97 B/cell; reserve 112 B/cell for transient load buffers.
            let reserve = trading_days
                .max(1)
                .saturating_mul(security_count_hint as u64)
                .saturating_mul(112);
            let _held = admission
                .filter(|_| reserve > 0)
                .map(|a| a.reserve_private(reserve))
                .transpose()?;
            MarketSnapshotBase::load_range(store, first_date, last_date).map_err(config_error)
        })?;
        if origin == MarketLoadOrigin::Miss {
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
        check_stop(stop)?;
        let _lease = self.lease_external(1, stop)?;
        let mut strategy = qsuite_plugin_loader::DynamicStrategy::load(&path).map_err(|err| {
            use qsuite_plugin_loader::PluginLoadError::*;
            match err {
                AbiMismatch { .. } | LayoutMismatch { .. } | LibraryLoad(_) => {
                    ProtoError::AbiMismatch(err.to_string())
                }
                other => config_error(other),
            }
        })?;
        let mut logs = Vec::new();
        let result = BacktestEngine::run_with_market_view(
            market,
            config,
            &mut strategy,
            &req.params,
            Some(&mut logs),
            Some(stop),
        )
        .map_err(|e| match e {
            BacktestError::Cancelled => ProtoError::Cancelled,
            e => config_error(e),
        })?;
        Ok(ComputeResponse::BacktestCompleted(Box::new(
            RunBacktestOutput {
                panel_scope,
                run: (&result).into(),
                logs: String::from_utf8_lossy(&logs).into_owned(),
            },
        )))
    }
}
