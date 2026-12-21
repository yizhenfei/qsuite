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
use qsuite_combine::{compute_factor_signals_cancellable, predict_on_view_with_progress};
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
            WireBacktestFactorSource::Expr { expr_toml } => {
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
            WireBacktestFactorSource::Combine {
                model_kind,
                preprocess,
                sampling,
                signal_ema_halflife,
                winsor_clip_sigma,
                train_universe,
                train_benchmark,
                train_min_list_days,
                input_exprs,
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
                let key = BacktestSignalKey::for_combine(
                    manifest_id,
                    start,
                    end,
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
                    let warmup = checked.iter().map(|f| f.warmup_days).max().unwrap_or(0);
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
                        universe: train_universe,
                        benchmark: Some(train_benchmark),
                        min_list_days: train_min_list_days,
                        fields: qsuite_combine::combine_fields(&checked),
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
                    let mut rows = predict_on_view_with_progress(
                        view,
                        qsuite_combine::Projection {
                            preprocess,
                            sampling,
                            signal_ema_halflife,
                            winsor_clip_sigma,
                        },
                        &checked,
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
            WireBacktestFactorSource::Gru {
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
                        universe: train_universe,
                        benchmark: Some(train_benchmark),
                        min_list_days: train_min_list_days,
                        warmup_days: warmup,
                        fields: qsuite_gru::feature_fields(gru_config.feature_set, &extras),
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
}
