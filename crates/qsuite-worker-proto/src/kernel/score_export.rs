use super::backtest_cache::{BacktestSignalCache, BacktestSignalKey, CacheOrigin};
use super::*;
use arrow_array::{Date32Array, Float64Array, RecordBatch, StringArray, UInt32Array};
use arrow_schema::{DataType, Field, Schema};
use parquet::{
    arrow::ArrowWriter,
    basic::{Compression, ZstdLevel},
    file::properties::WriterProperties,
};
use qsuite_backtest::DailyFactorTable;
use qsuite_combine::compute_factor_signals_cancellable;
use qsuite_core::TradeDate;
use qsuite_data_engine::DataRequest;
use qsuite_gru::{GruError, gru_inference_warmup};
use qsuite_strategy_sdk::Symbol;
use sha2::{Digest, Sha256};
use std::{cmp::Ordering, collections::BTreeSet, io::Write, path::Path, sync::Arc};

fn config_error(error: impl std::fmt::Display) -> ProtoError {
    ProtoError::Config(error.to_string())
}

fn compare_score_desc_then_symbol(a: &(Symbol, f64), b: &(Symbol, f64)) -> Ordering {
    let sa = if a.1 == 0.0 { 0.0 } else { a.1 };
    let sb = if b.1 == 0.0 { 0.0 } else { b.1 };
    sb.total_cmp(&sa).then_with(|| a.0.cmp(&b.0))
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct RankedScoreRow {
    pub trade_date: TradeDate,
    pub symbol: Symbol,
    pub score: f64,
    pub rank: u32,
    pub valid_count: u32,
}

pub(crate) fn select_daily_scores(
    table: &DailyFactorTable,
    dates: &[TradeDate],
    top_k: u32,
    bottom_k: u32,
) -> (Vec<RankedScoreRow>, u32) {
    let mut out = Vec::new();
    let mut day_count: u32 = 0;
    for &date in dates {
        let slice = table.slice_on(date);
        let mut finite: Vec<(Symbol, f64)> = slice
            .iter()
            .filter(|v| v.value.is_finite())
            .map(|v| (v.symbol, v.value))
            .collect();
        if finite.is_empty() {
            continue;
        }
        day_count += 1;
        let valid_count = finite.len() as u32;
        finite.sort_by(compare_score_desc_then_symbol);
        let n = finite.len();
        let top_end = (top_k as usize).min(n);
        let bot_start = n.saturating_sub(bottom_k as usize);
        let push_row = |out: &mut Vec<RankedScoreRow>, idx: usize| {
            let (symbol, score) = finite[idx];
            out.push(RankedScoreRow {
                trade_date: date,
                symbol,
                score,
                rank: (idx + 1) as u32,
                valid_count,
            });
        };
        if bottom_k == 0 || top_end >= bot_start {
            let end = if bottom_k == 0 { top_end } else { n };
            for idx in 0..end {
                push_row(&mut out, idx);
            }
        } else {
            for idx in 0..top_end {
                push_row(&mut out, idx);
            }
            for idx in bot_start..n {
                push_row(&mut out, idx);
            }
        }
    }
    (out, day_count)
}

pub(crate) fn encode_score_rows(
    rows: &[RankedScoreRow],
    format: ExportScoreFormat,
) -> Result<Vec<u8>, ProtoError> {
    let bytes = match format {
        ExportScoreFormat::Parquet => encode_parquet(rows)?,
        ExportScoreFormat::Csv => encode_csv(rows)?,
    };
    if bytes.len() as u64 > MAX_SCORE_EXPORT_BYTES {
        return Err(ProtoError::ResourceLimitExceeded(format!(
            "score export file size {} exceeds limit {} bytes; shorten date range or reduce top_k/bottom_k",
            bytes.len(),
            MAX_SCORE_EXPORT_BYTES
        )));
    }
    Ok(bytes)
}

fn encode_parquet(rows: &[RankedScoreRow]) -> Result<Vec<u8>, ProtoError> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("trade_date", DataType::Date32, false),
        Field::new("security_id", DataType::Utf8, false),
        Field::new("score", DataType::Float64, false),
        Field::new("rank", DataType::UInt32, false),
        Field::new("valid_count", DataType::UInt32, false),
    ]));
    let dates = Date32Array::from_iter_values(rows.iter().map(|r| r.trade_date.days_since_epoch()));
    let symbols = StringArray::from_iter_values(rows.iter().map(|r| r.symbol.as_str()));
    let scores = Float64Array::from_iter_values(rows.iter().map(|r| r.score));
    let ranks = UInt32Array::from_iter_values(rows.iter().map(|r| r.rank));
    let valids = UInt32Array::from_iter_values(rows.iter().map(|r| r.valid_count));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(dates),
            Arc::new(symbols),
            Arc::new(scores),
            Arc::new(ranks),
            Arc::new(valids),
        ],
    )
    .map_err(|e| ProtoError::Parse(format!("build parquet batch: {e}")))?;

    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .build();
    let mut out = Vec::new();
    {
        let mut writer = ArrowWriter::try_new(&mut out, schema, Some(props))
            .map_err(|e| ProtoError::Parse(format!("create parquet writer: {e}")))?;
        writer
            .write(&batch)
            .map_err(|e| ProtoError::Parse(format!("write parquet batch: {e}")))?;
        writer
            .close()
            .map_err(|e| ProtoError::Parse(format!("close parquet writer: {e}")))?;
    }
    Ok(out)
}

fn encode_csv(rows: &[RankedScoreRow]) -> Result<Vec<u8>, ProtoError> {
    let mut out = Vec::with_capacity(rows.len().saturating_mul(48).saturating_add(48));
    writeln!(out, "trade_date,security_id,score,rank,valid_count")?;
    for r in rows {
        writeln!(
            out,
            "{},{},{},{},{}",
            r.trade_date,
            r.symbol.as_str(),
            r.score,
            r.rank,
            r.valid_count
        )?;
        if out.len() as u64 > MAX_SCORE_EXPORT_BYTES {
            return Err(ProtoError::ResourceLimitExceeded(format!(
                "score export CSV exceeds limit {} bytes; shorten date range or reduce top_k/bottom_k",
                MAX_SCORE_EXPORT_BYTES
            )));
        }
    }
    Ok(out)
}

fn chunk_sizes_for(len: usize) -> Vec<u32> {
    if len == 0 {
        return vec![0];
    }
    let mut sizes = Vec::with_capacity(len.div_ceil(EXPORT_CHUNK_SIZE));
    let mut offset = 0;
    while offset < len {
        let take = (len - offset).min(EXPORT_CHUNK_SIZE);
        sizes.push(take as u32);
        offset += take;
    }
    sizes
}

impl KernelSession<'_> {
    #[expect(clippy::too_many_arguments)]
    pub(super) fn export_factor_scores(
        &mut self,
        req: ExportFactorScoresRequest,
        stop: &AtomicBool,
        library: Option<&Path>,
        signal_cache: &Arc<BacktestSignalCache>,
        admission: Option<Arc<ChunkAdmission>>,
        sec_hint: usize,
        enforce_budget: impl Fn(),
    ) -> Result<ComputeResponse, ProtoError> {
        check_stop(stop)?;
        req.source.validate_combine_projection()?;
        if !(1..=500).contains(&req.top_k) {
            return Err(ProtoError::Invalid("top_k must be in 1..=500"));
        }
        if req.bottom_k > 500 {
            return Err(ProtoError::Invalid("bottom_k must be in 0..=500"));
        }
        if req.export_start < req.window_start
            || req.export_end > req.window_end
            || req.export_start > req.export_end
        {
            return Err(ProtoError::Invalid("export date range outside window"));
        }
        let manifest_id_pinned = self
            .data
            .verify_pinned_manifest()
            .map_err(ProtoError::Eval)?;
        if manifest_id_pinned.as_str() != req.market_manifest {
            return Err(ProtoError::ManifestMismatch(format!(
                "expected market manifest {} but worker pinned {}",
                req.market_manifest,
                manifest_id_pinned.as_str()
            )));
        }
        let pinned_store = self
            .data
            .open_pinned_store(manifest_id_pinned.as_str())
            .map_err(ProtoError::Eval)?;
        let calendar = pinned_store.read_trading_calendar().map_err(config_error)?;
        let all_dates = calendar.dates();
        let win_a = all_dates.partition_point(|&d| d < req.window_start);
        let win_b = all_dates.partition_point(|&d| d <= req.window_end);
        let exp_a = all_dates.partition_point(|&d| d < req.export_start);
        let exp_b = all_dates.partition_point(|&d| d <= req.export_end);
        let export_dates = &all_dates[exp_a..exp_b];
        if export_dates.is_empty() {
            return Err(ProtoError::Invalid("no trading days in export range"));
        }
        let max_cells = (export_dates.len() as u64)
            .saturating_mul(u64::from(req.top_k).saturating_add(u64::from(req.bottom_k)));
        if max_cells > MAX_SCORE_EXPORT_CELLS {
            return Err(ProtoError::ResourceLimitExceeded(format!(
                "export cells {max_cells} exceed limit {MAX_SCORE_EXPORT_CELLS}; shorten date range or reduce top_k/bottom_k"
            )));
        }
        let eval_days = win_b.saturating_sub(win_a).max(1) as u64;
        let reserve_bytes = estimate_factor_signal_bytes(&req.source, eval_days, sec_hint as u64);
        let panel_scope = req.affinity_scope();
        let attachments = Arc::new(req.blobs);
        let sessions = self.data.session_factory();
        let manifest_id = manifest_id_pinned.as_str().to_owned();
        let start = req.window_start;
        let end = req.window_end;
        let gru_backend = qsuite_gru::probe_gru_backend();

        let (table, origin) = match req.source {
            WireFactorSource::Expr { expr_toml } => {
                let spec = FactorSpec::parse_toml(&expr_toml)?;
                let checked = check_factor(&spec)?;
                let key = BacktestSignalKey::for_expr(
                    manifest_id,
                    start,
                    end,
                    &checked,
                    &expr_toml,
                    &req.study_universe,
                    req.study_benchmark,
                    req.study_min_list_days,
                );
                signal_cache.get_or_load(key, admission.as_deref(), stop, || {
                    let _held = admission
                        .as_deref()
                        .filter(|_| reserve_bytes > 0)
                        .map(|a| a.reserve_private(reserve_bytes))
                        .transpose()?;
                    let mut data = sessions.open();
                    let rows = compute_factor_signals_cancellable(
                        &mut data,
                        start,
                        end,
                        &req.study_universe,
                        req.study_benchmark,
                        req.study_min_list_days,
                        &spec,
                        stop,
                    )
                    .map_err(|e| match e {
                        qsuite_combine::CombineError::Cancelled => ProtoError::Cancelled,
                        other => config_error(other),
                    })?;
                    Ok(Arc::new(DailyFactorTable::from_daily_rows(rows)))
                })?
            }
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
                let model_bytes = model_blob.bytes(&attachments)?;
                verify_blob_sha256(model_bytes, &model_sha256)?;
                for leg in &leg_sources {
                    leg.verify_attachments(&attachments)?;
                }
                if !leg_sources.is_empty() {
                    let key = BacktestSignalKey::for_combine_with_legs(
                        manifest_id,
                        start,
                        end,
                        model_kind,
                        preprocess,
                        sampling.as_ref(),
                        signal_ema_halflife,
                        post_neutralize.as_ref(),
                        feature_neutralize.as_ref(),
                        winsor_clip_sigma,
                        &train_universe,
                        train_benchmark,
                        train_min_list_days,
                        &leg_sources,
                        &model_sha256,
                    );
                    signal_cache.get_or_load(key, admission.as_deref(), stop, || {
                        let _held = admission
                            .as_deref()
                            .filter(|_| reserve_bytes > 0)
                            .map(|a| a.reserve_private(reserve_bytes))
                            .transpose()?;
                        let fold_models =
                            qsuite_factor_types::combine::decode_fold_models_blob(model_bytes)
                                .map_err(|e| ProtoError::Parse(e.to_string()))?;
                        let earliest = fold_models
                            .iter()
                            .map(|m| m.pred_start)
                            .min()
                            .ok_or_else(|| ProtoError::Parse("meta model has no folds".into()))?;
                        let extend_for_ema = signal_ema_halflife.is_some() && earliest < start;
                        let eval_start = if extend_for_ema { earliest } else { start };
                        let mut data = sessions.open();
                        let lease = self.lease_external(self.pool.num_threads(), stop)?;
                        let threads = lease
                            .as_ref()
                            .map_or_else(|| self.pool.num_threads(), ExternalThreadLease::threads);
                        let mut leg_eval = EvalConfig::new(eval_start);
                        leg_eval.end = Some(end);
                        leg_eval.universe = train_universe.clone();
                        leg_eval.benchmark = Some(train_benchmark);
                        leg_eval.min_list_days = train_min_list_days;
                        let mut leg_outputs = Vec::with_capacity(leg_sources.len());
                        for leg in &leg_sources {
                            leg_outputs.push(super::combine::compute_wire_source_signals_on_eval(
                                &mut data,
                                &leg_eval,
                                leg,
                                &attachments,
                                library,
                                threads,
                                stop,
                                1,
                            )?);
                        }
                        let leg_refs: Vec<&_> = leg_outputs.iter().collect();
                        let warmup = post_neutralize.as_ref().map_or(0, |p| p.warmup_days());
                        let fields = qsuite_combine::combine_fields_for_projection(
                            &[],
                            post_neutralize.as_ref(),
                            feature_neutralize.as_ref(),
                        );
                        let view = data.prepare(&DataRequest {
                            eval_start,
                            eval_end: Some(end),
                            warmup_days: warmup,
                            universe: train_universe.clone(),
                            benchmark: Some(train_benchmark),
                            min_list_days: train_min_list_days,
                            fields,
                            sim_context: None,
                        })?;
                        let target_first = if extend_for_ema {
                            let dates = view.panel_view().cn_a_dates();
                            let idx = dates.partition_point(|&d| d < start);
                            dates.get(idx.saturating_sub(1)).copied()
                        } else {
                            None
                        };
                        check_stop(stop)?;
                        let mut rows = qsuite_combine::predict_precomputed_legs_on_view(
                            view,
                            qsuite_combine::Projection {
                                preprocess,
                                sampling,
                                signal_ema_halflife,
                                post_neutralize,
                                feature_neutralize,
                                winsor_clip_sigma,
                                ts_norm_window,
                                ts_zscore_col_indices,
                            },
                            &leg_refs,
                            &fold_models,
                            || stop.load(std::sync::atomic::Ordering::Acquire),
                        )
                        .map_err(|e| match e {
                            qsuite_combine::CombineError::Cancelled => ProtoError::Cancelled,
                            other => config_error(other),
                        })?;
                        if let Some(first_date) = target_first {
                            rows.retain(|&date, _| date >= first_date);
                        }
                        drop(lease);
                        Ok(Arc::new(DailyFactorTable::from_daily_rows(rows)))
                    })?
                } else {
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
                    let extra_checked = extra_specs
                        .iter()
                        .map(check_factor)
                        .collect::<Result<Vec<_>, _>>()?;
                    let mut unified_checked =
                        Vec::with_capacity(checked.len() + extra_checked.len());
                    unified_checked.extend(checked.iter().cloned());
                    unified_checked.extend(extra_checked.iter().cloned());
                    let key = BacktestSignalKey::for_combine(
                        manifest_id,
                        start,
                        end,
                        model_kind,
                        preprocess,
                        sampling.as_ref(),
                        signal_ema_halflife,
                        post_neutralize.as_ref(),
                        feature_neutralize.as_ref(),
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
                    signal_cache.get_or_load(key, admission.as_deref(), stop, || {
                        let _held = admission
                            .as_deref()
                            .filter(|_| reserve_bytes > 0)
                            .map(|a| a.reserve_private(reserve_bytes))
                            .transpose()?;
                        let fold_models =
                            qsuite_factor_types::combine::decode_fold_models_blob(model_bytes)
                                .map_err(|e| ProtoError::Parse(e.to_string()))?;
                        let warmup = qsuite_combine::combine_inference_warmup_for_projection(
                            &unified_checked,
                            &ts_zscore_col_indices,
                            ts_norm_window,
                            post_neutralize.as_ref(),
                        );
                        let fields = qsuite_combine::combine_fields_for_projection(
                            &unified_checked,
                            post_neutralize.as_ref(),
                            feature_neutralize.as_ref(),
                        );
                        let earliest = fold_models
                            .iter()
                            .map(|m| m.pred_start)
                            .min()
                            .ok_or_else(|| ProtoError::Parse("lgbm model has no folds".into()))?;
                        let extend_for_ema = signal_ema_halflife.is_some() && earliest < start;
                        let mut data = sessions.open();
                        let view = data.prepare(&DataRequest {
                            eval_start: if extend_for_ema { earliest } else { start },
                            eval_end: Some(end),
                            warmup_days: warmup,
                            universe: qsuite_factor_types::combine::projection_universe(
                                &train_universe,
                                sampling.as_ref().and_then(|s| s.scope_universe.as_deref()),
                            ),
                            benchmark: Some(train_benchmark),
                            min_list_days: train_min_list_days,
                            fields,
                            sim_context: None,
                        })?;
                        let target_first = if extend_for_ema {
                            let dates = view.panel_view().cn_a_dates();
                            let idx = dates.partition_point(|&d| d < start);
                            dates.get(idx.saturating_sub(1)).copied()
                        } else {
                            None
                        };
                        check_stop(stop)?;
                        let lease = self.lease_external(self.pool.num_threads(), stop)?;
                        let threads = lease
                            .as_ref()
                            .map_or_else(|| self.pool.num_threads(), ExternalThreadLease::threads);
                        let mut rows = qsuite_combine::predict_on_view_for_window(
                            view,
                            start,
                            qsuite_combine::Projection {
                                preprocess,
                                sampling,
                                signal_ema_halflife,
                                post_neutralize,
                                feature_neutralize,
                                winsor_clip_sigma,
                                ts_norm_window,
                                ts_zscore_col_indices,
                            },
                            &unified_checked,
                            &fold_models,
                            library,
                            Some(threads),
                            || stop.load(std::sync::atomic::Ordering::Acquire),
                            None,
                        )
                        .map_err(|e| match e {
                            qsuite_combine::CombineError::Cancelled => ProtoError::Cancelled,
                            other => config_error(other),
                        })?;
                        if let Some(first_date) = target_first {
                            rows.retain(|&date, _| date >= first_date);
                        }
                        drop(lease);
                        Ok(Arc::new(DailyFactorTable::from_daily_rows(rows)))
                    })?
                }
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
                let key = BacktestSignalKey::for_gru(
                    manifest_id,
                    start,
                    end,
                    &spec_hash,
                    &train_universe,
                    train_benchmark,
                    train_min_list_days,
                    gru_backend,
                    &gru_config,
                    &extra_factors,
                    &model_sha256,
                );
                signal_cache.get_or_load(key, admission.as_deref(), stop, || {
                    let _held = admission
                        .as_deref()
                        .filter(|_| reserve_bytes > 0)
                        .map(|a| a.reserve_private(reserve_bytes))
                        .transpose()?;
                    let models =
                        qsuite_gru::decode_gru_models_blob(model_bytes).map_err(GruError::from)?;
                    let extra_specs = extra_factors
                        .iter()
                        .map(|f| FactorSpec::parse_toml(&f.expr_toml))
                        .collect::<Result<Vec<_>, _>>()?;
                    let extras = qsuite_gru::check_gru_extras(&extra_specs)?;
                    gru_config.validate(extras.len()).map_err(GruError::from)?;
                    let warmup =
                        gru_inference_warmup(&gru_config, extras.iter().map(|e| e.warmup_days));
                    let mut data = sessions.open();
                    let view = data.prepare(&DataRequest {
                        eval_start: start,
                        eval_end: Some(end),
                        universe: qsuite_factor_types::combine::projection_universe(
                            &train_universe,
                            gru_config.scope_universe.as_deref(),
                        ),
                        benchmark: Some(train_benchmark),
                        min_list_days: train_min_list_days,
                        warmup_days: warmup,
                        fields: qsuite_gru::feature_fields_for_config(&gru_config, &extras),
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
                    let threads = lease.as_ref().map_or(desired, ExternalThreadLease::threads);
                    let rows = qsuite_gru::predict_gru_signals_on_view_for_backtest(
                        view,
                        &extras,
                        &gru_config,
                        &models,
                        Some(threads),
                        stop,
                        None,
                    )?;
                    drop(lease);
                    Ok(Arc::new(DailyFactorTable::from_daily_rows(rows)))
                })?
            }
        };
        if origin == CacheOrigin::Miss {
            enforce_budget();
        }

        check_stop(stop)?;
        let (rows, day_count) = select_daily_scores(&table, export_dates, req.top_k, req.bottom_k);
        let row_count = rows.len() as u64;
        let payload = encode_score_rows(&rows, req.format)?;
        let total_bytes = payload.len() as u64;
        let file_sha256 = format!("{:x}", Sha256::digest(&payload));
        let chunk_sizes = chunk_sizes_for(payload.len());

        Ok(ComputeResponse::FactorScoresExported(Box::new(
            ExportFactorScoresOutput {
                panel_scope,
                format: req.format,
                row_count,
                day_count,
                total_bytes,
                file_sha256,
                chunk_sizes,
                payload,
            },
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::cast::AsArray;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use qsuite_strategy_sdk::FactorView;
    use std::collections::BTreeMap;

    #[test]
    fn ranking_handles_ties_neg_zero_nonfinite_overlap_and_roundtrips() {
        let d1 = TradeDate::from_ymd(2024, 1, 2).unwrap();
        let d_empty = TradeDate::from_ymd(2024, 1, 3).unwrap();
        let sym = |s: &str| Symbol::from_str(s);
        let mut map = BTreeMap::new();
        map.insert(
            d1,
            vec![
                FactorView {
                    symbol: sym("000005.SZ"),
                    value: f64::NAN,
                },
                FactorView {
                    symbol: sym("000006.SZ"),
                    value: f64::INFINITY,
                },
                FactorView {
                    symbol: sym("000004.SZ"),
                    value: -1.5,
                },
                FactorView {
                    symbol: sym("000002.SZ"),
                    value: -0.0,
                },
                FactorView {
                    symbol: sym("000001.SZ"),
                    value: 0.0,
                },
                FactorView {
                    symbol: sym("000003.SZ"),
                    value: 2.250000123456789,
                },
                FactorView {
                    symbol: sym("000007.SZ"),
                    value: -2.5,
                },
            ],
        );
        map.insert(
            d_empty,
            vec![FactorView {
                symbol: sym("000001.SZ"),
                value: f64::NEG_INFINITY,
            }],
        );
        let table = DailyFactorTable::from_factor_map(map);

        // 5 valid rows: top=3 & bottom=3 overlap -> all 5 rows, empty day omitted
        let (all_rows, days) = select_daily_scores(&table, &[d1, d_empty], 3, 3);
        assert_eq!(days, 1);
        assert_eq!(all_rows.len(), 5);
        assert_eq!(all_rows[0].symbol.as_str(), "000003.SZ");
        assert_eq!(all_rows[0].rank, 1);
        assert_eq!(all_rows[0].valid_count, 5);
        // +0.0 and -0.0 tie-break by Symbol ascending, preserving exact bit patterns!
        assert_eq!(all_rows[1].symbol.as_str(), "000001.SZ");
        assert_eq!(all_rows[1].score.to_bits(), 0.0_f64.to_bits());
        assert_eq!(all_rows[2].symbol.as_str(), "000002.SZ");
        assert_eq!(all_rows[2].score.to_bits(), (-0.0_f64).to_bits());
        assert_eq!(all_rows[4].symbol.as_str(), "000007.SZ");
        assert_eq!(all_rows[4].rank, 5);

        // Non-overlapping top=1 & bottom=1 -> ranks 1 and 5
        let (tb, _) = select_daily_scores(&table, &[d1], 1, 1);
        assert_eq!(tb.len(), 2);
        assert_eq!(tb[0].rank, 1);
        assert_eq!(tb[1].rank, 5);

        // Parquet round-trip preserves exact schema and Float64 bit patterns (incl. -0.0)
        let pq = encode_score_rows(&all_rows, ExportScoreFormat::Parquet).unwrap();
        let mut tmp = tempfile::tempfile().unwrap();
        tmp.write_all(&pq).unwrap();
        let mut reader = ParquetRecordBatchReaderBuilder::try_new(tmp)
            .unwrap()
            .build()
            .unwrap();
        let batch = reader.next().unwrap().unwrap();
        assert_eq!(batch.num_rows(), 5);
        assert_eq!(batch.schema().field(0).name(), "trade_date");
        assert_eq!(batch.schema().field(0).data_type(), &DataType::Date32);
        assert_eq!(batch.schema().field(1).data_type(), &DataType::Utf8);
        assert_eq!(batch.schema().field(2).data_type(), &DataType::Float64);
        assert_eq!(batch.schema().field(3).data_type(), &DataType::UInt32);
        assert_eq!(batch.schema().field(4).data_type(), &DataType::UInt32);
        let pq_scores = batch
            .column(2)
            .as_primitive::<arrow_array::types::Float64Type>();
        for (i, row) in all_rows.iter().enumerate() {
            assert_eq!(pq_scores.value(i).to_bits(), row.score.to_bits());
        }

        // CSV round-trip preserves exact Float64 bit patterns (incl. -0.0)
        let csv_bytes = encode_score_rows(&all_rows, ExportScoreFormat::Csv).unwrap();
        let csv_text = String::from_utf8(csv_bytes).unwrap();
        let mut lines = csv_text.lines();
        assert_eq!(
            lines.next().unwrap(),
            "trade_date,security_id,score,rank,valid_count"
        );
        for row in &all_rows {
            let line = lines.next().unwrap();
            let parts: Vec<&str> = line.split(',').collect();
            assert_eq!(parts[0], row.trade_date.to_string());
            assert_eq!(parts[1], row.symbol.as_str());
            let parsed: f64 = parts[2].parse().unwrap();
            assert_eq!(parsed.to_bits(), row.score.to_bits(), "line={line}");
            assert_eq!(parts[3].parse::<u32>().unwrap(), row.rank);
            assert_eq!(parts[4].parse::<u32>().unwrap(), row.valid_count);
        }
    }

    #[test]
    fn wire_combine_context_parity_across_run_eval_and_export_scores() {
        use qsuite_core::{
            Board, CALENDAR_START_DATE, DailyBar, Decimal, IndexConstituent, IndexDailyBar,
            RiskStatus, SecurityInfo, TradeStatus, TradingCalendar,
        };
        use qsuite_eval::UniverseSpec;
        use qsuite_factor_types::combine::{CombineConfig, CombineModelKind, FeaturePreprocess};
        use qsuite_store::DataStore;

        let dir = tempfile::tempdir().unwrap();
        let store = DataStore::new(dir.path());
        let first = CALENDAR_START_DATE.days_since_epoch();
        let days = 120i32;
        let width = 10u32;
        let dates: Vec<TradeDate> = (0..days)
            .map(|i| TradeDate::from_days_since_epoch(first + i + (i + 2) / 5 * 2).unwrap())
            .collect();
        let index = "000300.SH".parse().unwrap();
        let mut securities = vec![SecurityInfo::index(index, "Benchmark", dates[0], None).unwrap()];
        let index_bars: Vec<_> = dates
            .iter()
            .enumerate()
            .map(|(row, &date)| {
                let p = Decimal::from(1000 + row as i32);
                IndexDailyBar::new(index, date, p, p, p, p, p, 100, p).unwrap()
            })
            .collect();
        let mut bars = std::collections::BTreeMap::<_, Vec<_>>::new();
        let mut members = Vec::new();
        for col in 0..width {
            let id = format!("6000{col:02}.SH").parse().unwrap();
            securities.push(SecurityInfo::stock(id, Board::Main, "Stock", dates[0], None).unwrap());
            members.push(IndexConstituent::new(index, id, dates[0], None).unwrap());
            for (row, &date) in dates.iter().enumerate() {
                let open = 100 + col * 6 + row as u32 * (col + 1);
                let close = open + col % 3;
                bars.entry(date.year()).or_default().push(DailyBar {
                    security_id: id,
                    trade_date: date,
                    open: open.into(),
                    high: close.into(),
                    low: open.into(),
                    close: close.into(),
                    pre_close: open.into(),
                    volume: 100,
                    amount: ((open + close) * 50).into(),
                    has_price_limit: false,
                    limit_up: Decimal::ZERO,
                    limit_down: Decimal::ZERO,
                    trade_status: TradeStatus::Trading,
                    risk_status: RiskStatus::Normal,
                });
            }
        }
        store
            .publish_trading_calendar(&TradingCalendar::new(dates.clone()).unwrap())
            .unwrap();
        securities.sort_by_key(|s| s.security_id);
        store.publish_security_info(&securities).unwrap();
        store.publish_index_tables(&index_bars, &members).unwrap();
        store.publish_market_tables(&[], &bars, true).unwrap();

        let eval = EvalConfig {
            start: dates[70],
            end: Some(dates[115]),
            universe: UniverseSpec::AllStock,
            benchmark: Some(index),
            neutralize: Some(qsuite_eval::NeutralizeMode::None),
            ..EvalConfig::new(dates[70])
        };
        let mut cfg = CombineConfig {
            train_window: 24,
            valid_window: 8,
            retrain_every: 4,
            label_horizon: 1,
            embargo_days: Some(2),
            ts_norm_window: Some(12),
            preprocess: FeaturePreprocess::CsRank,
            ..Default::default()
        };
        cfg.lgbm.num_boost_round = 4;
        cfg.lgbm.early_stopping_rounds = 2;

        let input_exprs = vec![
            "[steps]\noutput = 'close / open - 1'".to_owned(),
            "[steps]\noutput = 'ts_sma(close, 3, 2) / close - 1'".to_owned(),
        ];
        let extra_exprs = vec!["[steps]\noutput = 'ts_std(close, 3)'".to_owned()];
        let inputs: Vec<WireCombineInputFactor> = input_exprs
            .iter()
            .enumerate()
            .map(|(i, e)| WireCombineInputFactor {
                id: Some(i as i64 + 1),
                name: format!("f{i}"),
                expr_toml: e.clone(),
            })
            .collect();
        let extra_inputs: Vec<WireCombineInputFactor> = extra_exprs
            .iter()
            .enumerate()
            .map(|(i, e)| WireCombineInputFactor {
                id: Some(100 + i as i64),
                name: format!("ctx{i}"),
                expr_toml: e.clone(),
            })
            .collect();

        let engine = DataEngine::new(store);
        let manifest_id = engine.verify_pinned_manifest().unwrap();
        let mut engine = engine;
        let pool = ComputePool::new(2);
        let stop = AtomicBool::new(false);
        let mut run_out = None;
        let mut eval_out = None;
        KernelSession::with_local_cache(&mut engine, &pool, |backend| {
            let run_req = ComputeRequest::RunCombine(RunCombineRequest {
                segment_start: eval.start,
                segment_end: eval.end,
                eval_template: eval.clone(),
                combine_config: cfg.clone(),
                inputs: inputs.clone(),
                extra_inputs: extra_inputs.clone(),
                factor_set_slices: vec![],
                fold_index_offset: 0,
                leg_sources: vec![],
                blobs: vec![],
            });
            let ComputeResponse::CombineCompleted(ran) =
                backend.execute_request(run_req, &stop).unwrap()
            else {
                panic!("expected CombineCompleted");
            };

            let eval_req = ComputeRequest::EvalCombine(EvalCombineRequest {
                diagnose_cne5: false,
                scope_parent: None,
                segment_start: eval.start,
                segment_end: eval.end,
                eval_template: eval.clone(),
                factor_expr_hash: ran.report.combo_hash.clone(),
                model_kind: CombineModelKind::Lgbm,
                preprocess: cfg.preprocess,
                sampling: cfg.sampling(),
                signal_ema_halflife: cfg.signal_ema_halflife,
                post_neutralize: cfg.post_neutralize.clone(),
                feature_neutralize: cfg.feature_neutralize.clone(),
                winsor_clip_sigma: cfg.effective_winsor_clip_sigma(),
                ts_norm_window: cfg.ts_norm_window,
                ts_zscore_col_indices: vec![],
                inputs: inputs.clone(),
                extra_inputs: extra_inputs.clone(),
                leg_sources: vec![],
                fold_count: Some(ran.report.folds.len()),
                model_sha256: ran.model_sha256.clone(),
                model_blob: ran.model_blob,
                blobs: ran.blobs.clone(),
            });
            let ComputeResponse::CombineEvaluated(ev) =
                backend.execute_request(eval_req, &stop).unwrap()
            else {
                panic!("expected CombineEvaluated");
            };

            // Also cover RunCombineShard + FinalizeCombine with extra_inputs and EMA EvalCombine.
            let shard_req = ComputeRequest::RunCombineShard(RunCombineShardRequest {
                segment_start: eval.start,
                segment_end: eval.end,
                eval_template: eval.clone(),
                combine_config: cfg.clone(),
                inputs: inputs.clone(),
                extra_inputs: extra_inputs.clone(),
                factor_set_slices: vec![],
                fold_index_offset: 0,
                fold_start: 0,
                fold_end: ran.report.folds.len(),
                total_folds: ran.report.folds.len(),
            });
            let ComputeResponse::CombineShardCompleted(shard_out) =
                backend.execute_request(shard_req, &stop).unwrap()
            else {
                panic!("expected CombineShardCompleted");
            };
            let shard_out = *shard_out;
            let finalize_req = ComputeRequest::FinalizeCombine(FinalizeCombineRequest {
                segment_start: eval.start,
                segment_end: eval.end,
                eval_template: eval.clone(),
                combine_config: cfg.clone(),
                inputs: inputs.clone(),
                extra_inputs: extra_inputs.clone(),
                factor_set_slices: vec![],
                factors: shard_out.factors.clone(),
                extra_factors: shard_out.extra_factors.clone(),
                shards: vec![WireCombineShardPart {
                    fold_start: shard_out.fold_start,
                    fold_end: shard_out.fold_end,
                    oos_row_start: shard_out.oos_row_start,
                    oos_row_end: shard_out.oos_row_end,
                    securities_count: shard_out.securities_count,
                    folds: shard_out.folds,
                    fold_summaries: shard_out.fold_summaries,
                    per_fold_gain: shard_out.per_fold_gain,
                    per_fold_split: shard_out.per_fold_split,
                    model_sha256: shard_out.model_sha256,
                    model_blob: shard_out.model_blob,
                    signal_sha256: shard_out.signal_sha256,
                    signal_blob: shard_out.signal_blob,
                }],
                blobs: shard_out.blobs,
            });
            let ComputeResponse::CombineCompleted(finalized) =
                backend.execute_request(finalize_req, &stop).unwrap()
            else {
                panic!("expected CombineCompleted from FinalizeCombine");
            };
            assert_eq!(
                serde_json::to_vec(&ran.report.eval.daily).unwrap(),
                serde_json::to_vec(&finalized.report.eval.daily).unwrap(),
                "RunCombine vs FinalizeCombine daily mismatch"
            );

            let mut later_eval = eval.clone();
            later_eval.start = dates[85];
            let ema_eval_req = ComputeRequest::EvalCombine(EvalCombineRequest {
                diagnose_cne5: false,
                scope_parent: None,
                segment_start: later_eval.start,
                segment_end: later_eval.end,
                eval_template: later_eval,
                factor_expr_hash: ran.report.combo_hash.clone(),
                model_kind: CombineModelKind::Lgbm,
                preprocess: cfg.preprocess,
                sampling: cfg.sampling(),
                signal_ema_halflife: Some(3.0),
                post_neutralize: cfg.post_neutralize.clone(),
                feature_neutralize: cfg.feature_neutralize.clone(),
                winsor_clip_sigma: cfg.effective_winsor_clip_sigma(),
                ts_norm_window: cfg.ts_norm_window,
                ts_zscore_col_indices: vec![],
                inputs: inputs.clone(),
                extra_inputs: extra_inputs.clone(),
                leg_sources: vec![],
                fold_count: Some(ran.report.folds.len()),
                model_sha256: ran.model_sha256.clone(),
                model_blob: ran.model_blob,
                blobs: ran.blobs.clone(),
            });
            let ComputeResponse::CombineEvaluated(ema_ev) =
                backend.execute_request(ema_eval_req, &stop).unwrap()
            else {
                panic!("expected CombineEvaluated with EMA");
            };
            assert!(!ema_ev.report.daily.is_empty());

            run_out = Some(*ran);
            eval_out = Some(*ev);
        });

        let ran = run_out.unwrap();
        let ev = eval_out.unwrap();
        let export_req = ExportFactorScoresRequest {
            blobs: ran.blobs.clone(),
            market_manifest: manifest_id.as_str().to_owned(),
            window_start: eval.start,
            window_end: eval.end.unwrap(),
            export_start: eval.start,
            export_end: eval.end.unwrap(),
            study_universe: eval.universe.clone(),
            study_benchmark: eval.benchmark,
            study_min_list_days: eval.min_list_days,
            source: WireFactorSource::Combine {
                model_kind: CombineModelKind::Lgbm,
                preprocess: cfg.preprocess,
                sampling: cfg.sampling(),
                signal_ema_halflife: cfg.signal_ema_halflife,
                post_neutralize: cfg.post_neutralize.clone(),
                feature_neutralize: cfg.feature_neutralize.clone(),
                winsor_clip_sigma: cfg.effective_winsor_clip_sigma(),
                train_universe: eval.universe.clone(),
                train_benchmark: eval.resolved_benchmark(),
                train_min_list_days: eval.min_list_days,
                input_exprs: input_exprs.clone(),
                extra_exprs: extra_exprs.clone(),
                ts_norm_window: cfg.ts_norm_window,
                ts_zscore_col_indices: vec![],
                leg_sources: vec![],
                model_sha256: ran.model_sha256.clone(),
                model_blob: ran.model_blob,
            },
            top_k: 50,
            bottom_k: 50,
            format: ExportScoreFormat::Csv,
        };
        let panel_cache = DedupPanelCache::new(0);
        let stash = EphemeralPanelStash::default();
        let curation = CurationRepCache::default();
        let signal_cache = Arc::new(BacktestSignalCache::new());
        let mut session = KernelSession {
            lgbm_library_path: None,
            crypto_store: None,
            crypto_manifest: None,
            data: &mut engine,
            pool: &pool,
            broker: None,
            panel_cache: &panel_cache,
            stash: &stash,
            curation: &curation,
            scratch: None,
            combine_memory_limit_bytes: None,
            gru_memory_limit_bytes: None,
        };
        let ComputeResponse::FactorScoresExported(exp) = session
            .export_factor_scores(export_req, &stop, None, &signal_cache, None, 10, || {})
            .unwrap()
        else {
            panic!("expected FactorScoresExported");
        };
        let exp = *exp;
        assert_eq!(
            serde_json::to_vec(&ran.report.eval.daily).unwrap(),
            serde_json::to_vec(&ev.report.daily).unwrap(),
            "RunCombine vs EvalCombine daily mismatch"
        );

        // Compare exported CSV daily scores bit-for-bit against predict_on_view_with_progress.
        let unified_checked: Vec<_> = input_exprs
            .iter()
            .chain(extra_exprs.iter())
            .map(|e| check_factor(&FactorSpec::parse_toml(e).unwrap()).unwrap())
            .collect();
        let fold_models =
            qsuite_factor_types::combine::decode_fold_models_blob(&ran.blobs).unwrap();
        let warmup =
            qsuite_combine::combine_inference_warmup(&unified_checked, &[], cfg.ts_norm_window);
        let fields = qsuite_combine::combine_fields(&unified_checked);
        let view = engine
            .prepare(&DataRequest {
                eval_start: eval.start,
                eval_end: eval.end,
                warmup_days: warmup,
                universe: eval.universe.clone(),
                benchmark: Some(eval.resolved_benchmark()),
                min_list_days: eval.min_list_days,
                fields,
                sim_context: None,
            })
            .unwrap();
        let direct = qsuite_combine::predict_on_view_with_progress(
            view,
            cfg.projection(),
            &unified_checked,
            &fold_models,
            None,
            Some(2),
            || false,
            None,
        )
        .unwrap();
        let direct_map: std::collections::BTreeMap<(String, String), u64> = direct
            .into_iter()
            .filter(|(td, _)| *td >= eval.start && *td <= eval.end.unwrap())
            .flat_map(|(td, rows)| {
                let d_str = td.to_string();
                rows.into_iter()
                    .filter(|&(_, val)| val.is_finite())
                    .map(move |(sym, val)| ((d_str.clone(), sym.to_string()), val.to_bits()))
            })
            .collect();
        let csv_text = String::from_utf8(exp.payload).unwrap();
        let mut seen = 0usize;
        for line in csv_text.lines().skip(1) {
            let parts: Vec<&str> = line.split(',').collect();
            let parsed: f64 = parts[2].parse().unwrap();
            let expected = direct_map
                .get(&(parts[0].to_owned(), parts[1].to_owned()))
                .copied()
                .expect("exported key must exist in direct prediction");
            assert_eq!(parsed.to_bits(), expected, "mismatch at {line}");
            seen += 1;
        }
        assert!(seen > 0);
        assert_eq!(seen, direct_map.len());
    }

    mod post_neutralize;

    #[test]
    fn eval_combine_rejects_invalid_post_neutralize_and_export_matches_replay() {
        assert_post_neutralize_export(qsuite_combine::PostNeutralizeStyle::Vol);
    }

    fn assert_post_neutralize_export(style: qsuite_combine::PostNeutralizeStyle) {
        use qsuite_core::{
            Board, DailyBar, Decimal, IndexConstituent, IndexDailyBar, RiskStatus, SecurityInfo,
            TradeDate, TradeStatus, TradingCalendar,
        };
        use qsuite_eval::UniverseSpec;
        use qsuite_factor_types::combine::{
            CombineConfig, LinearMethod, LinearTrainParams, PostNeutralizeConfig,
            PostNeutralizeControls, PostNeutralizeStyle,
        };
        use qsuite_store::DataStore;
        use std::collections::BTreeMap;

        let dir = tempfile::tempdir().unwrap();
        let store = DataStore::new(dir.path());
        let first = TradeDate::from_ymd(1990, 12, 19)
            .unwrap()
            .days_since_epoch();
        let dates: Vec<_> = (0..65i32)
            .map(|i| TradeDate::from_days_since_epoch(first + i + (i + 2) / 5 * 2).unwrap())
            .collect();
        let index = "000300.SH".parse().unwrap();
        let mut securities = vec![SecurityInfo::index(index, "Index", dates[0], None).unwrap()];
        let index_bars: Vec<_> = dates
            .iter()
            .enumerate()
            .map(|(row, &date)| {
                let p = Decimal::from(1000 + row as i32);
                IndexDailyBar::new(index, date, p, p, p, p, p, 100, p).unwrap()
            })
            .collect();
        let mut bars = BTreeMap::<_, Vec<_>>::new();
        let mut members = Vec::new();
        let mut caps = Vec::new();
        for col in 0..35u32 {
            let id = format!("6000{col:02}.SH").parse().unwrap();
            securities.push(SecurityInfo::stock(id, Board::Main, "Stock", dates[0], None).unwrap());
            members.push(IndexConstituent::new(index, id, dates[0], None).unwrap());
            caps.push(qsuite_core::ShareCapital {
                security_id: id,
                change_date: dates[0],
                total_shares: 1_000_000_000,
                circulating_shares: 300_000_000 + i64::from(col) * 15_000_000,
            });
            // Retain six sub-cent digits across days, rounding the published bars to cents.
            const CENT: i64 = 1_000_000;
            let mut px = (20 + i64::from(col % 5)) * 100 * CENT;
            for (row, &date) in dates.iter().enumerate() {
                let sign = if (row + col as usize).is_multiple_of(2) {
                    1
                } else {
                    -1
                };
                let per_mille = 1000 + sign * (8 + i64::from(col));
                px = ((px * per_mille + 500) / 1000).max(100 * CENT);
                let close = Decimal::new((px + CENT / 2) / CENT, 2);
                let open = Decimal::new((px * 999 + 500 * CENT) / (1000 * CENT), 2);
                let vol = 10_000_i64 + i64::from(35 - col) * 400 + (row as i64 * 13 % 100);
                bars.entry(date.year()).or_default().push(DailyBar {
                    security_id: id,
                    trade_date: date,
                    open,
                    high: close.max(open),
                    low: close.min(open),
                    close,
                    pre_close: open,
                    volume: vol,
                    amount: Decimal::from(vol * (100 + i64::from(col))),
                    has_price_limit: false,
                    limit_up: Decimal::ZERO,
                    limit_down: Decimal::ZERO,
                    trade_status: TradeStatus::Trading,
                    risk_status: RiskStatus::Normal,
                });
            }
        }
        store
            .publish_trading_calendar(&TradingCalendar::new(dates.clone()).unwrap())
            .unwrap();
        securities.sort_by_key(|s| s.security_id);
        store.publish_security_info(&securities).unwrap();
        store.publish_index_tables(&index_bars, &members).unwrap();
        store.publish_share_capital(&caps).unwrap();
        store.publish_market_tables(&[], &bars, true).unwrap();

        let eval = EvalConfig {
            start: dates[35],
            end: Some(dates[58]),
            universe: UniverseSpec::AllStock,
            benchmark: Some(index),
            neutralize: Some(qsuite_eval::NeutralizeMode::None),
            min_list_days: 0,
            decay: 0,
            ..EvalConfig::new(dates[35])
        };
        let pn = PostNeutralizeConfig {
            style,
            lookback_days: 20,
            strength: 0.5,
            controls: PostNeutralizeControls::None,
        };
        let cfg = CombineConfig {
            linear: Some(LinearTrainParams {
                method: LinearMethod::EqualRank,
                ..Default::default()
            }),
            feature_neutralize: None,
            post_neutralize: Some(pn.clone()),
            ..Default::default()
        };
        let input_exprs = vec![
            "[steps]\noutput = 'volume'".to_owned(),
            "[steps]\noutput = 'amount'".to_owned(),
        ];
        let pure_inputs: Vec<WireCombineInputFactor> = input_exprs
            .iter()
            .enumerate()
            .map(|(i, e)| WireCombineInputFactor {
                id: Some(i as i64 + 1),
                name: format!("v{i}"),
                expr_toml: e.clone(),
            })
            .collect();

        let mut engine = DataEngine::new(store);
        let manifest_id = engine.verify_pinned_manifest().unwrap();
        let pool = ComputePool::new(2);
        let stop = AtomicBool::new(false);
        let mut run_out = None;
        let mut eval_out = None;
        KernelSession::with_local_cache(&mut engine, &pool, |backend| {
            let run_req = ComputeRequest::RunCombine(RunCombineRequest {
                segment_start: eval.start,
                segment_end: eval.end,
                eval_template: eval.clone(),
                combine_config: cfg.clone(),
                inputs: pure_inputs.clone(),
                extra_inputs: vec![],
                factor_set_slices: vec![],
                fold_index_offset: 0,
                leg_sources: vec![],
                blobs: vec![],
            });
            let ComputeResponse::CombineCompleted(ran) =
                backend.execute_request(run_req, &stop).unwrap()
            else {
                panic!("expected CombineCompleted");
            };

            let bad_eval = ComputeRequest::EvalCombine(EvalCombineRequest {
                diagnose_cne5: false,
                scope_parent: None,
                segment_start: eval.start,
                segment_end: eval.end,
                eval_template: eval.clone(),
                factor_expr_hash: ran.report.combo_hash.clone(),
                model_kind: cfg.model_kind(),
                preprocess: cfg.effective_preprocess(),
                sampling: cfg.sampling(),
                signal_ema_halflife: cfg.signal_ema_halflife,
                feature_neutralize: None,
                post_neutralize: Some(PostNeutralizeConfig {
                    style: PostNeutralizeStyle::Vol,
                    lookback_days: 20,
                    strength: 0.0,
                    controls: PostNeutralizeControls::None,
                }),
                winsor_clip_sigma: cfg.effective_winsor_clip_sigma(),
                ts_norm_window: None,
                ts_zscore_col_indices: vec![],
                inputs: pure_inputs.clone(),
                extra_inputs: vec![],
                leg_sources: vec![],
                fold_count: Some(ran.report.folds.len()),
                model_sha256: ran.model_sha256.clone(),
                model_blob: ran.model_blob,
                blobs: ran.blobs.clone(),
            });
            assert!(matches!(
                backend.execute_request(bad_eval, &stop),
                Err(ProtoError::Invalid(_))
            ));

            let good_eval = ComputeRequest::EvalCombine(EvalCombineRequest {
                diagnose_cne5: false,
                scope_parent: None,
                segment_start: eval.start,
                segment_end: eval.end,
                eval_template: eval.clone(),
                factor_expr_hash: ran.report.combo_hash.clone(),
                model_kind: cfg.model_kind(),
                preprocess: cfg.effective_preprocess(),
                sampling: cfg.sampling(),
                signal_ema_halflife: cfg.signal_ema_halflife,
                feature_neutralize: None,
                post_neutralize: Some(pn.clone()),
                winsor_clip_sigma: cfg.effective_winsor_clip_sigma(),
                ts_norm_window: None,
                ts_zscore_col_indices: vec![],
                inputs: pure_inputs.clone(),
                extra_inputs: vec![],
                leg_sources: vec![],
                fold_count: Some(ran.report.folds.len()),
                model_sha256: ran.model_sha256.clone(),
                model_blob: ran.model_blob,
                blobs: ran.blobs.clone(),
            });
            let ComputeResponse::CombineEvaluated(ev) =
                backend.execute_request(good_eval, &stop).unwrap()
            else {
                panic!("expected CombineEvaluated");
            };
            run_out = Some(*ran);
            eval_out = Some(*ev);
        });

        let ran = run_out.unwrap();
        let ev = eval_out.unwrap();
        assert_eq!(
            serde_json::to_vec(&ran.report.eval.daily).unwrap(),
            serde_json::to_vec(&ev.report.daily).unwrap()
        );

        let export_req = ExportFactorScoresRequest {
            blobs: ran.blobs.clone(),
            market_manifest: manifest_id.as_str().to_owned(),
            window_start: eval.start,
            window_end: eval.end.unwrap(),
            export_start: eval.start,
            export_end: eval.end.unwrap(),
            study_universe: eval.universe.clone(),
            study_benchmark: eval.benchmark,
            study_min_list_days: eval.min_list_days,
            source: WireFactorSource::Combine {
                model_kind: cfg.model_kind(),
                preprocess: cfg.effective_preprocess(),
                sampling: cfg.sampling(),
                signal_ema_halflife: cfg.signal_ema_halflife,
                feature_neutralize: None,
                post_neutralize: Some(pn.clone()),
                winsor_clip_sigma: cfg.effective_winsor_clip_sigma(),
                train_universe: eval.universe.clone(),
                train_benchmark: eval.resolved_benchmark(),
                train_min_list_days: eval.min_list_days,
                input_exprs: input_exprs.clone(),
                extra_exprs: vec![],
                ts_norm_window: None,
                ts_zscore_col_indices: vec![],
                leg_sources: vec![],
                model_sha256: ran.model_sha256.clone(),
                model_blob: ran.model_blob,
            },
            top_k: 50,
            bottom_k: 50,
            format: ExportScoreFormat::Csv,
        };
        let panel_cache = DedupPanelCache::new(0);
        let stash = EphemeralPanelStash::default();
        let curation = CurationRepCache::default();
        let signal_cache = Arc::new(BacktestSignalCache::new());
        let mut session = KernelSession {
            lgbm_library_path: None,
            crypto_store: None,
            crypto_manifest: None,
            data: &mut engine,
            pool: &pool,
            broker: None,
            panel_cache: &panel_cache,
            stash: &stash,
            curation: &curation,
            scratch: None,
            combine_memory_limit_bytes: None,
            gru_memory_limit_bytes: None,
        };
        let ComputeResponse::FactorScoresExported(exp) = session
            .export_factor_scores(export_req, &stop, None, &signal_cache, None, 10, || {})
            .unwrap()
        else {
            panic!("expected FactorScoresExported");
        };
        let exp = *exp;
        let unified_checked: Vec<_> = input_exprs
            .iter()
            .map(|e| check_factor(&FactorSpec::parse_toml(e).unwrap()).unwrap())
            .collect();
        let fold_models =
            qsuite_factor_types::combine::decode_fold_models_blob(&ran.blobs).unwrap();
        let warmup = qsuite_combine::combine_inference_warmup_for_projection(
            &unified_checked,
            &[],
            None,
            cfg.post_neutralize.as_ref(),
        );
        assert_eq!(warmup, pn.warmup_days());
        let fields = qsuite_combine::combine_fields_for_projection(
            &unified_checked,
            cfg.post_neutralize.as_ref(),
            cfg.feature_neutralize.as_ref(),
        );
        let view = engine
            .prepare(&DataRequest {
                eval_start: eval.start,
                eval_end: eval.end,
                warmup_days: warmup,
                universe: eval.universe.clone(),
                benchmark: Some(eval.resolved_benchmark()),
                min_list_days: eval.min_list_days,
                fields,
                sim_context: None,
            })
            .unwrap();
        let direct = qsuite_combine::predict_on_view_with_progress(
            view,
            cfg.projection(),
            &unified_checked,
            &fold_models,
            None,
            Some(2),
            || false,
            None,
        )
        .unwrap();
        let mut raw = cfg.projection();
        raw.post_neutralize = None;
        let before =
            qsuite_combine::predict_on_view(view, raw, &unified_checked, &fold_models, None)
                .unwrap();
        assert_ne!(direct, before, "expected {style} to adjust scores");
        let direct_map: BTreeMap<(String, String), u64> = direct
            .into_iter()
            .filter(|(td, _)| *td >= eval.start && *td <= eval.end.unwrap())
            .flat_map(|(td, rows)| {
                let d_str = td.to_string();
                rows.into_iter()
                    .filter(|&(_, val)| val.is_finite())
                    .map(move |(sym, val)| ((d_str.clone(), sym.to_string()), val.to_bits()))
            })
            .collect();
        let csv_text = String::from_utf8(exp.payload).unwrap();
        let mut seen = 0usize;
        for line in csv_text.lines().skip(1) {
            let parts: Vec<&str> = line.split(',').collect();
            let parsed: f64 = parts[2].parse().unwrap();
            let expected = direct_map
                .get(&(parts[0].to_owned(), parts[1].to_owned()))
                .copied()
                .expect("exported key must exist");
            assert_eq!(parsed.to_bits(), expected);
            seen += 1;
        }
        assert!(seen > 0);
        assert_eq!(seen, direct_map.len());

        // Invalid post_neutralize values must be rejected upfront in both EvalCombine and ExportScores.
        let mut session = KernelSession {
            lgbm_library_path: None,
            crypto_store: None,
            crypto_manifest: None,
            data: &mut engine,
            pool: &pool,
            broker: None,
            panel_cache: &panel_cache,
            stash: &stash,
            curation: &curation,
            scratch: None,
            combine_memory_limit_bytes: None,
            gru_memory_limit_bytes: None,
        };
        let invalid_pns = [
            PostNeutralizeConfig {
                strength: 0.0,
                ..pn.clone()
            },
            PostNeutralizeConfig {
                strength: -0.1,
                ..pn.clone()
            },
            PostNeutralizeConfig {
                strength: 1.1,
                ..pn.clone()
            },
            PostNeutralizeConfig {
                strength: f64::NAN,
                ..pn.clone()
            },
            PostNeutralizeConfig {
                strength: f64::INFINITY,
                ..pn.clone()
            },
            PostNeutralizeConfig {
                lookback_days: 4,
                ..pn.clone()
            },
            PostNeutralizeConfig {
                lookback_days: 251,
                ..pn
            },
        ];
        for bad_pn in invalid_pns {
            let bad_eval = EvalCombineRequest {
                diagnose_cne5: false,
                scope_parent: None,
                segment_start: eval.start,
                segment_end: eval.end,
                eval_template: eval.clone(),
                factor_expr_hash: ran.report.combo_hash.clone(),
                model_kind: cfg.model_kind(),
                preprocess: cfg.effective_preprocess(),
                sampling: cfg.sampling(),
                signal_ema_halflife: cfg.signal_ema_halflife,
                feature_neutralize: None,
                post_neutralize: Some(bad_pn.clone()),
                winsor_clip_sigma: cfg.effective_winsor_clip_sigma(),
                ts_norm_window: None,
                ts_zscore_col_indices: vec![],
                inputs: pure_inputs.clone(),
                extra_inputs: vec![],
                leg_sources: vec![],
                fold_count: Some(ran.fold_summaries.len()),
                model_sha256: ran.model_sha256.clone(),
                model_blob: ran.model_blob,
                blobs: ran.blobs.clone(),
            };
            assert!(
                matches!(
                    session.eval_combine(bad_eval, &stop),
                    Err(ProtoError::Invalid("invalid combine projection"))
                ),
                "eval_combine must reject {bad_pn:?}"
            );

            let bad_export = ExportFactorScoresRequest {
                blobs: ran.blobs.clone(),
                market_manifest: manifest_id.as_str().to_owned(),
                window_start: eval.start,
                window_end: eval.end.unwrap(),
                export_start: eval.start,
                export_end: eval.end.unwrap(),
                study_universe: eval.universe.clone(),
                study_benchmark: eval.benchmark,
                study_min_list_days: eval.min_list_days,
                source: WireFactorSource::Combine {
                    model_kind: cfg.model_kind(),
                    preprocess: cfg.effective_preprocess(),
                    sampling: cfg.sampling(),
                    signal_ema_halflife: cfg.signal_ema_halflife,
                    feature_neutralize: None,
                    post_neutralize: Some(bad_pn.clone()),
                    winsor_clip_sigma: cfg.effective_winsor_clip_sigma(),
                    train_universe: eval.universe.clone(),
                    train_benchmark: eval.resolved_benchmark(),
                    train_min_list_days: eval.min_list_days,
                    input_exprs: input_exprs.clone(),
                    extra_exprs: vec![],
                    ts_norm_window: None,
                    ts_zscore_col_indices: vec![],
                    leg_sources: vec![],
                    model_sha256: ran.model_sha256.clone(),
                    model_blob: ran.model_blob,
                },
                top_k: 50,
                bottom_k: 50,
                format: ExportScoreFormat::Csv,
            };
            assert!(
                matches!(
                    session.export_factor_scores(
                        bad_export,
                        &stop,
                        None,
                        &signal_cache,
                        None,
                        10,
                        || {}
                    ),
                    Err(ProtoError::Invalid("invalid combine projection"))
                ),
                "export_factor_scores must reject {bad_pn:?}"
            );
        }
    }
}
