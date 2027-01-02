use super::*;
use qsuite_combine::CombineInputFactor;
use qsuite_core::{CryptoInstrumentId, MarketDomain};
use qsuite_data_engine::{CryptoDataRequest, load_crypto_view};
use qsuite_factor::{BuiltinField, FieldSet, check_factor_for_market};
use qsuite_factor_types::eval::TimeSeriesEvalReport;
use qsuite_store::CryptoDataStore;

fn parse_instruments(raw: &[String]) -> Result<Vec<CryptoInstrumentId>, ProtoError> {
    raw.iter()
        .map(|s| {
            s.trim()
                .parse::<CryptoInstrumentId>()
                .map_err(|e| ProtoError::Config(format!("invalid crypto instrument {s:?}: {e}")))
        })
        .collect()
}

impl KernelSession<'_> {
    pub(super) fn crypto_store(&self) -> Result<CryptoDataStore, ProtoError> {
        let base = self
            .crypto_store
            .cloned()
            .unwrap_or_else(|| CryptoDataStore::new(self.data.store().root().join("crypto")));
        base.open_snapshot(self.crypto_manifest)
            .map(|(_, store)| store)
            .map_err(|e| ProtoError::Storage(e.to_string()))
    }

    pub(super) fn eval_crypto_factor(
        &mut self,
        req: EvalCryptoFactorRequest,
        stop: &AtomicBool,
    ) -> Result<TimeSeriesEvalReport, ProtoError> {
        check_stop(stop)?;
        let spec = FactorSpec::parse_toml(&req.spec_toml)?;
        let ids = parse_instruments(&req.instruments)?;
        let mut config = req.eval_config;
        config.param_overrides = req.params.into_iter().collect();
        let store = self.crypto_store()?;
        let mut report = qsuite_eval::evaluate_time_series_factor(&store, &spec, &ids, &config)?;
        check_stop(stop)?;
        if !req.include_series {
            report.daily_curve.clear();
        }
        Ok(report)
    }

    pub(super) fn run_crypto_combine(
        &mut self,
        req: RunCryptoCombineRequest,
        stop: &AtomicBool,
    ) -> Result<qsuite_factor_types::combine::TsCombineReport, ProtoError> {
        check_stop(stop)?;
        if req.combine_config.feature_neutralize.is_some() {
            return Err(ProtoError::Invalid(
                "feature_neutralize is not supported on market crypto",
            ));
        }
        let ids = parse_instruments(&req.instruments)?;
        let mut inputs = Vec::with_capacity(req.inputs.len());
        let mut fields = FieldSet::new();
        fields.insert(BuiltinField::AdjClose);
        let mut max_warmup = 0_usize;
        for f in req.inputs {
            let spec = FactorSpec::parse_toml(&f.expr_toml)?;
            let checked = check_factor_for_market(&spec, MarketDomain::Crypto)?;
            max_warmup = max_warmup.max(checked.warmup_days);
            fields = fields.union(&FieldSet::from_checked(&checked));
            inputs.push(CombineInputFactor {
                id: f.id,
                name: f.name,
                spec,
            });
        }
        let store = self.crypto_store()?;
        let view = load_crypto_view(
            &store,
            &CryptoDataRequest {
                interval: req.eval_config.interval,
                instrument_ids: ids,
                start_time_ms: req.eval_config.start_time_ms,
                end_time_ms: req.eval_config.end_time_ms,
                warmup_bars: max_warmup.saturating_add(req.eval_config.resolved_norm_window()),
                fields,
            },
        )
        .map_err(|e| ProtoError::Storage(e.to_string()))?;
        Ok(qsuite_combine::run_time_series_combine(
            &view,
            &inputs,
            &req.combine_config,
            &req.eval_config,
            self.lgbm_library_path,
            stop,
        )?)
    }

    pub(super) fn run_crypto_gru(
        &mut self,
        req: RunCryptoGruRequest,
        stop: &AtomicBool,
    ) -> Result<RunCryptoGruOutput, ProtoError> {
        check_stop(stop)?;
        if req.gru_config.feature_neutralize.is_some() {
            return Err(ProtoError::Invalid(
                "feature_neutralize is not supported on market crypto",
            ));
        }
        let ids = parse_instruments(&req.instruments)?;
        let mut extras = Vec::with_capacity(req.extra_factors.len());
        let mut fields = FieldSet::new();
        fields.insert(BuiltinField::AdjClose);
        let mut max_warmup = req.gru_config.seq_len;
        for f in req.extra_factors {
            let spec = FactorSpec::parse_toml(&f.expr_toml)?;
            let checked = check_factor_for_market(&spec, MarketDomain::Crypto)?;
            max_warmup = max_warmup.max(checked.warmup_days);
            fields = fields.union(&FieldSet::from_checked(&checked));
            extras.push(checked);
        }
        let store = self.crypto_store()?;
        let view = load_crypto_view(
            &store,
            &CryptoDataRequest {
                interval: req.eval_config.interval,
                instrument_ids: ids,
                start_time_ms: req.eval_config.start_time_ms,
                end_time_ms: req.eval_config.end_time_ms,
                warmup_bars: max_warmup.saturating_add(req.eval_config.resolved_norm_window()),
                fields,
            },
        )
        .map_err(|e| ProtoError::Storage(e.to_string()))?;
        let is_cpu = qsuite_gru::is_cpu_device(req.gru_config.gru.device).map_err(|e| match e {
            qsuite_gru::GruError::Cancelled => ProtoError::Cancelled,
            qsuite_gru::GruError::DeviceUnavailable(..) => {
                ProtoError::CapabilityUnavailable(e.to_string())
            }
            other => ProtoError::Config(other.to_string()),
        })?;
        let desired = if is_cpu {
            self.pool.num_threads().max(1)
        } else {
            1
        };
        let lease = self.lease_external(desired, stop)?;
        let leased_threads = lease.as_ref().map_or(desired, ExternalThreadLease::threads);
        let options = self.gru_runtime_options(leased_threads);
        let out = qsuite_gru::train_crypto_gru_with_options(
            &view,
            &extras,
            &req.gru_config,
            &req.eval_config,
            req.build_fingerprint,
            options,
            stop,
        )
        .map_err(|e| match e {
            qsuite_gru::GruError::Cancelled => ProtoError::Cancelled,
            other => ProtoError::Config(other.to_string()),
        })?;
        let mut blobs = Vec::new();
        let mut fold_models = Vec::with_capacity(out.fold_models.len());
        for model in out.fold_models {
            let offset = u32::try_from(blobs.len()).map_err(|_| ProtoError::TooLarge)?;
            let len =
                u32::try_from(model.safetensors_bytes.len()).map_err(|_| ProtoError::TooLarge)?;
            let next_len = blobs
                .len()
                .checked_add(model.safetensors_bytes.len())
                .ok_or(ProtoError::TooLarge)?;
            if next_len > crate::frame::MAX_MESSAGE_BYTES {
                return Err(ProtoError::TooLarge);
            }
            blobs.extend_from_slice(&model.safetensors_bytes);
            fold_models.push(crate::WireTsGruModelEntry {
                fold_index: model.fold_index,
                seed: model.seed,
                pred_start_ms: model.pred_start_ms,
                pred_end_ms: model.pred_end_ms,
                best_epoch: model.best_epoch,
                safetensors_blob: crate::BlobRef { offset, len },
            });
        }
        Ok(RunCryptoGruOutput {
            eval: out.eval,
            folds: out.folds,
            fold_models,
            oos_predicted_cells: out.oos_predicted_cells,
            spec_hash: out.spec_hash,
            blobs,
        })
    }

    #[cfg(feature = "backtest")]
    pub(super) fn run_crypto_backtest(
        &mut self,
        req: RunCryptoBacktestRequest,
        stop: &AtomicBool,
    ) -> Result<ComputeResponse, ProtoError> {
        use qsuite_backtest::{
            BacktestError,
            crypto::{CryptoBacktestConfig, CryptoBacktestEngine},
        };
        use qsuite_core::BarInterval;
        use qsuite_strategy_sdk::FactorView;
        use sha2::{Digest, Sha256};
        use std::io::Write;

        check_stop(stop)?;
        let current_abi = WorkerTargetAbi::current();
        if req.plugin_target_abi != current_abi {
            return Err(ProtoError::AbiMismatch(format!(
                "strategy plugin targets {} but worker runs {}",
                req.plugin_target_abi, current_abi
            )));
        }
        let bytes = req.plugin_blob.bytes(&req.blobs)?;
        if format!("{:x}", Sha256::digest(bytes)) != req.plugin_sha256 {
            return Err(ProtoError::Invalid("plugin SHA-256 mismatch"));
        }
        let interval: BarInterval = req
            .interval
            .parse()
            .map_err(|e| ProtoError::Config(format!("invalid interval {:?}: {e}", req.interval)))?;
        let benchmark = req
            .benchmark
            .as_deref()
            .map(str::parse::<CryptoInstrumentId>)
            .transpose()
            .map_err(|e| ProtoError::Config(format!("invalid benchmark: {e}")))?;
        let mut config = CryptoBacktestConfig {
            interval,
            start_time_ms: req.start_time_ms,
            end_time_ms: req.end_time_ms,
            lookback_bars: req.lookback_bars,
            initial_cash: req.initial_cash,
            benchmark,
            spot_maker_fee_rate: req.spot_maker_fee_rate,
            spot_taker_fee_rate: req.spot_taker_fee_rate,
            perp_maker_fee_rate: req.perp_maker_fee_rate,
            perp_taker_fee_rate: req.perp_taker_fee_rate,
            slippage_bps: req.slippage_bps,
            max_leverage: req.max_leverage,
            maintenance_margin_rate: req.maintenance_margin_rate,
            liquidation_fee_rate: req.liquidation_fee_rate,
            intrabar_1m: req.intrabar_1m,
            ..CryptoBacktestConfig::new(interval, req.start_time_ms, req.end_time_ms)
        };
        config
            .validate()
            .map_err(|e| ProtoError::Config(e.to_string()))?;

        let store = self.crypto_store()?;
        if !req.mounted_factors.is_empty() {
            let manifest = store
                .read_manifest()
                .map_err(|e| ProtoError::Storage(e.to_string()))?;
            let instruments = store
                .read_instruments(&manifest)
                .map_err(|e| ProtoError::Storage(e.to_string()))?;
            let ids: Vec<_> = instruments.into_iter().map(|i| i.instrument_id).collect();
            for item in req.mounted_factors {
                check_stop(stop)?;
                let spec = FactorSpec::parse_toml(&item.expr_toml)?;
                let checked = check_factor_for_market(&spec, MarketDomain::Crypto)?;
                let mut fields = FieldSet::from_checked(&checked);
                fields.insert(BuiltinField::AdjClose);
                let view = load_crypto_view(
                    &store,
                    &CryptoDataRequest {
                        interval,
                        instrument_ids: ids.clone(),
                        start_time_ms: req.start_time_ms,
                        end_time_ms: Some(req.end_time_ms),
                        warmup_bars: checked.warmup_days,
                        fields,
                    },
                )
                .map_err(|e| ProtoError::Storage(e.to_string()))?;
                let out = qsuite_factor::evaluate_on_panel_from(
                    &checked,
                    &view.panel,
                    &view.mask,
                    view.eval_start_idx,
                )?;
                let cols = view.instrument_ids.len();
                let mut by_time: BTreeMap<i64, Vec<FactorView>> = BTreeMap::new();
                for (row_offset, &bt) in view.panel.bar_times[view.eval_start_idx..]
                    .iter()
                    .enumerate()
                {
                    let t_ms = bt.as_millis();
                    let mut values = Vec::with_capacity(cols);
                    for (col, inst) in view.instrument_ids.iter().enumerate() {
                        let v = out.values[row_offset * cols + col];
                        if v.is_finite() {
                            values.push(FactorView {
                                symbol: inst
                                    .to_string()
                                    .parse()
                                    .map_err(|e: &str| ProtoError::Config(e.to_owned()))?,
                                value: v,
                            });
                        }
                    }
                    values.sort_by_key(|v| v.symbol);
                    by_time.insert(t_ms, values);
                }
                let mut slots = item.slots;
                let last = slots
                    .pop()
                    .ok_or(ProtoError::Invalid("missing factor slot"))?;
                for slot in slots {
                    config.factors.insert(slot, by_time.clone());
                }
                config.factors.insert(last, by_time);
            }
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
        let mut strategy = qsuite_plugin_loader::DynamicStrategy::load(&path)
            .map_err(|e| ProtoError::Config(e.to_string()))?;
        // CryptoBacktestEngine does not archive daily positions.csv (intraday bar-based engine);
        // emit an empty 0-byte placeholder chunk so archive invariants and export remain consistent.
        let mut archive = super::backtest::archive::Archive::default();
        let position_chunks = archive
            .finish_file()
            .map_err(|e| ProtoError::Config(e.to_string()))?;
        let mut logs = Vec::new();
        let result = CryptoBacktestEngine::run_with_options(
            &store,
            config,
            &mut strategy,
            &req.params,
            Some(&mut logs),
            Some(stop),
        )
        .map_err(|e| match e {
            BacktestError::Cancelled => ProtoError::Cancelled,
            e => ProtoError::Config(e.to_string()),
        })?;
        std::io::Write::write_all(&mut archive, &logs)
            .map_err(|e| ProtoError::Config(e.to_string()))?;
        let log_chunks = archive
            .finish_file()
            .map_err(|e| ProtoError::Config(e.to_string()))?;
        Ok(ComputeResponse::BacktestCompleted(Box::new(
            RunBacktestOutput {
                panel_scope: format!(
                    "crypto_backtest:{}:{}:{}",
                    req.interval, req.start_time_ms, req.end_time_ms
                ),
                run: (&result).into(),
                position_chunks,
                log_chunks,
                archive: archive.bytes,
            },
        )))
    }
}
