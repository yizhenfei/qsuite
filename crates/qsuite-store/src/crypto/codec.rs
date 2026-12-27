use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Decimal64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder};
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use qsuite_core::{
    CRYPTO_PRICE_SCALE, CRYPTO_QTY_SCALE, CRYPTO_RATE_SCALE, CryptoExchange, CryptoFundingRate,
    CryptoInstrument, CryptoInstrumentId, CryptoKline, CryptoMarkIndexKline, CryptoOiMetrics,
    CryptoProductKind, CryptoTradeStatus, DECIMAL_PRECISION, Decimal, from_scaled_i64,
    to_scaled_i64,
};

use crate::error::StoreError;

const P: u8 = DECIMAL_PRECISION as u8;
const S_PRICE: i8 = CRYPTO_PRICE_SCALE as i8;
const S_QTY: i8 = CRYPTO_QTY_SCALE as i8;
const S_RATE: i8 = CRYPTO_RATE_SCALE as i8;

fn writer_props() -> WriterProperties {
    WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .build()
}

fn write_batch(path: &Path, schema: Schema, columns: Vec<ArrayRef>) -> Result<(), StoreError> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let schema = Arc::new(schema);
    let batch = RecordBatch::try_new(schema.clone(), columns)?;
    let file = File::create(path)?;
    let mut writer = ArrowWriter::try_new(file, schema, Some(writer_props()))?;
    writer.write(&batch)?;
    writer.close()?;
    Ok(())
}

fn read_batches_from_file(file: File) -> Result<Vec<RecordBatch>, StoreError> {
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)?.build()?;
    let mut batches = Vec::new();
    for batch in reader {
        batches.push(batch?);
    }
    Ok(batches)
}

fn dec_col_req(values: impl Iterator<Item = Decimal>, scale: u32) -> Result<ArrayRef, StoreError> {
    let raws = values
        .map(|v| to_scaled_i64(v, scale))
        .collect::<Result<Vec<_>, _>>()?;
    let arr = Decimal64Array::from(raws).with_precision_and_scale(P, scale as i8)?;
    Ok(Arc::new(arr))
}

fn dec_col_opt(
    values: impl Iterator<Item = Option<Decimal>>,
    scale: u32,
) -> Result<ArrayRef, StoreError> {
    let raws = values
        .map(|opt| opt.map(|v| to_scaled_i64(v, scale)).transpose())
        .collect::<Result<Vec<_>, _>>()?;
    let arr = Decimal64Array::from(raws).with_precision_and_scale(P, scale as i8)?;
    Ok(Arc::new(arr))
}

fn col<'a, T: 'static>(batch: &'a RecordBatch, name: &str) -> Result<&'a T, StoreError> {
    let idx = batch
        .schema()
        .index_of(name)
        .map_err(|_| StoreError::InvariantViolation(format!("missing column {name:?}")))?;
    batch
        .column(idx)
        .as_any()
        .downcast_ref::<T>()
        .ok_or_else(|| {
            StoreError::InvariantViolation(format!("unexpected column type for {name:?}"))
        })
}

fn req_dec(arr: &Decimal64Array, i: usize, scale: u32, name: &str) -> Result<Decimal, StoreError> {
    if arr.is_null(i) {
        return Err(StoreError::InvariantViolation(format!(
            "unexpected null in {name} at row {i}"
        )));
    }
    Ok(from_scaled_i64(arr.value(i), scale)?)
}

fn opt_dec(arr: &Decimal64Array, i: usize, scale: u32) -> Result<Option<Decimal>, StoreError> {
    if arr.is_null(i) {
        Ok(None)
    } else {
        Ok(Some(from_scaled_i64(arr.value(i), scale)?))
    }
}

fn req_str<'a>(arr: &'a StringArray, i: usize, name: &str) -> Result<&'a str, StoreError> {
    if arr.is_null(i) {
        return Err(StoreError::InvariantViolation(format!(
            "unexpected null in {name} at row {i}"
        )));
    }
    Ok(arr.value(i))
}

fn ensure_sorted_unique<T, K: Ord>(
    table: &str,
    rows: &[T],
    key: impl Fn(&T) -> K,
) -> Result<(), StoreError> {
    if !rows.iter().map(key).is_sorted_by(|a, b| a < b) {
        return Err(StoreError::InvariantViolation(format!(
            "unordered or duplicate {table} key"
        )));
    }
    Ok(())
}

// ---------- CryptoInstrument ----------

fn instrument_schema() -> Schema {
    use DataType::{Decimal64, Int64, Utf8};
    Schema::new(vec![
        Field::new("instrument_id", Utf8, false),
        Field::new("product_kind", Utf8, false),
        Field::new("exchange", Utf8, false),
        Field::new("symbol", Utf8, false),
        Field::new("base_asset", Utf8, false),
        Field::new("quote_asset", Utf8, false),
        Field::new("list_time_ms", Int64, false),
        Field::new("delist_time_ms", Int64, true),
        Field::new("tick_size", Decimal64(P, S_PRICE), false),
        Field::new("min_order_qty", Decimal64(P, S_QTY), false),
        Field::new("order_qty_step", Decimal64(P, S_QTY), false),
        Field::new("default_maker_fee_rate", Decimal64(P, S_RATE), false),
        Field::new("default_taker_fee_rate", Decimal64(P, S_RATE), false),
        Field::new("maintenance_margin_rate", Decimal64(P, S_RATE), false),
    ])
}

pub fn write_crypto_instruments_parquet(
    path: &Path,
    rows: &[CryptoInstrument],
) -> Result<(), StoreError> {
    if rows.is_empty() {
        return Err(StoreError::InvariantViolation(
            "empty crypto_instrument table".into(),
        ));
    }
    ensure_sorted_unique("crypto_instrument", rows, |r| r.instrument_id)?;
    for row in rows {
        row.validate()?;
    }
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.instrument_id.as_str()),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.product_kind.as_parquet_str()),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.exchange.as_parquet_str()),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.symbol.as_str()),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.base_asset.as_str()),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.quote_asset.as_str()),
        )),
        Arc::new(Int64Array::from_iter_values(
            rows.iter().map(|r| r.list_time_ms),
        )),
        Arc::new(Int64Array::from_iter(rows.iter().map(|r| r.delist_time_ms))),
        dec_col_req(rows.iter().map(|r| r.tick_size), CRYPTO_PRICE_SCALE)?,
        dec_col_req(rows.iter().map(|r| r.min_order_qty), CRYPTO_QTY_SCALE)?,
        dec_col_req(rows.iter().map(|r| r.order_qty_step), CRYPTO_QTY_SCALE)?,
        dec_col_req(
            rows.iter().map(|r| r.default_maker_fee_rate),
            CRYPTO_RATE_SCALE,
        )?,
        dec_col_req(
            rows.iter().map(|r| r.default_taker_fee_rate),
            CRYPTO_RATE_SCALE,
        )?,
        dec_col_req(
            rows.iter().map(|r| r.maintenance_margin_rate),
            CRYPTO_RATE_SCALE,
        )?,
    ];
    write_batch(path, instrument_schema(), columns)
}

pub fn read_crypto_instruments_parquet(path: &Path) -> Result<Vec<CryptoInstrument>, StoreError> {
    read_crypto_instruments_file(File::open(path)?)
}

pub fn read_crypto_instruments_file(file: File) -> Result<Vec<CryptoInstrument>, StoreError> {
    let mut rows = Vec::new();
    for batch in read_batches_from_file(file)? {
        let id_col = col::<StringArray>(&batch, "instrument_id")?;
        let kind_col = col::<StringArray>(&batch, "product_kind")?;
        let exch_col = col::<StringArray>(&batch, "exchange")?;
        let sym_col = col::<StringArray>(&batch, "symbol")?;
        let base_col = col::<StringArray>(&batch, "base_asset")?;
        let quote_col = col::<StringArray>(&batch, "quote_asset")?;
        let list_col = col::<Int64Array>(&batch, "list_time_ms")?;
        let delist_col = col::<Int64Array>(&batch, "delist_time_ms")?;
        let tick_col = col::<Decimal64Array>(&batch, "tick_size")?;
        let min_qty_col = col::<Decimal64Array>(&batch, "min_order_qty")?;
        let step_col = col::<Decimal64Array>(&batch, "order_qty_step")?;
        let maker_col = col::<Decimal64Array>(&batch, "default_maker_fee_rate")?;
        let taker_col = col::<Decimal64Array>(&batch, "default_taker_fee_rate")?;
        let mmr_col = col::<Decimal64Array>(&batch, "maintenance_margin_rate")?;
        for i in 0..batch.num_rows() {
            let inst = CryptoInstrument {
                instrument_id: CryptoInstrumentId::parse(req_str(id_col, i, "instrument_id")?)?,
                product_kind: CryptoProductKind::from_parquet_str(req_str(
                    kind_col,
                    i,
                    "product_kind",
                )?)?,
                exchange: CryptoExchange::from_parquet_str(req_str(exch_col, i, "exchange")?)?,
                symbol: req_str(sym_col, i, "symbol")?.to_owned(),
                base_asset: req_str(base_col, i, "base_asset")?.to_owned(),
                quote_asset: req_str(quote_col, i, "quote_asset")?.to_owned(),
                list_time_ms: list_col.value(i),
                delist_time_ms: (!delist_col.is_null(i)).then(|| delist_col.value(i)),
                tick_size: req_dec(tick_col, i, CRYPTO_PRICE_SCALE, "tick_size")?,
                min_order_qty: req_dec(min_qty_col, i, CRYPTO_QTY_SCALE, "min_order_qty")?,
                order_qty_step: req_dec(step_col, i, CRYPTO_QTY_SCALE, "order_qty_step")?,
                default_maker_fee_rate: req_dec(
                    maker_col,
                    i,
                    CRYPTO_RATE_SCALE,
                    "default_maker_fee_rate",
                )?,
                default_taker_fee_rate: req_dec(
                    taker_col,
                    i,
                    CRYPTO_RATE_SCALE,
                    "default_taker_fee_rate",
                )?,
                maintenance_margin_rate: req_dec(
                    mmr_col,
                    i,
                    CRYPTO_RATE_SCALE,
                    "maintenance_margin_rate",
                )?,
            };
            inst.validate()?;
            rows.push(inst);
        }
    }
    ensure_sorted_unique("crypto_instrument", &rows, |r| r.instrument_id)?;
    Ok(rows)
}

// ---------- CryptoKline ----------

fn kline_schema() -> Schema {
    use DataType::{Decimal64, Int64, Utf8};
    Schema::new(vec![
        Field::new("instrument_id", Utf8, false),
        Field::new("open_time_ms", Int64, false),
        Field::new("open", Decimal64(P, S_PRICE), false),
        Field::new("high", Decimal64(P, S_PRICE), false),
        Field::new("low", Decimal64(P, S_PRICE), false),
        Field::new("close", Decimal64(P, S_PRICE), false),
        Field::new("volume", Decimal64(P, S_QTY), false),
        Field::new("quote_amount", Decimal64(P, S_PRICE), false),
        Field::new("trade_count", Int64, false),
        Field::new("taker_buy_volume", Decimal64(P, S_QTY), false),
        Field::new("taker_buy_quote_amount", Decimal64(P, S_PRICE), false),
        Field::new("trade_status", Utf8, false),
    ])
}

pub fn write_crypto_klines_parquet(path: &Path, rows: &[CryptoKline]) -> Result<(), StoreError> {
    ensure_sorted_unique("crypto_kline", rows, |r| (r.instrument_id, r.open_time_ms))?;
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.instrument_id.as_str()),
        )),
        Arc::new(Int64Array::from_iter_values(
            rows.iter().map(|r| r.open_time_ms),
        )),
        dec_col_req(rows.iter().map(|r| r.open), CRYPTO_PRICE_SCALE)?,
        dec_col_req(rows.iter().map(|r| r.high), CRYPTO_PRICE_SCALE)?,
        dec_col_req(rows.iter().map(|r| r.low), CRYPTO_PRICE_SCALE)?,
        dec_col_req(rows.iter().map(|r| r.close), CRYPTO_PRICE_SCALE)?,
        dec_col_req(rows.iter().map(|r| r.volume), CRYPTO_QTY_SCALE)?,
        dec_col_req(rows.iter().map(|r| r.quote_amount), CRYPTO_PRICE_SCALE)?,
        Arc::new(Int64Array::from_iter_values(
            rows.iter().map(|r| r.trade_count),
        )),
        dec_col_req(rows.iter().map(|r| r.taker_buy_volume), CRYPTO_QTY_SCALE)?,
        dec_col_req(
            rows.iter().map(|r| r.taker_buy_quote_amount),
            CRYPTO_PRICE_SCALE,
        )?,
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.trade_status.as_parquet_str()),
        )),
    ];
    write_batch(path, kline_schema(), columns)
}

pub fn read_crypto_klines_parquet(path: &Path) -> Result<Vec<CryptoKline>, StoreError> {
    read_crypto_klines_file(File::open(path)?)
}

pub fn read_crypto_klines_file(file: File) -> Result<Vec<CryptoKline>, StoreError> {
    let mut rows = Vec::new();
    for batch in read_batches_from_file(file)? {
        let id_col = col::<StringArray>(&batch, "instrument_id")?;
        let t_col = col::<Int64Array>(&batch, "open_time_ms")?;
        let o_col = col::<Decimal64Array>(&batch, "open")?;
        let h_col = col::<Decimal64Array>(&batch, "high")?;
        let l_col = col::<Decimal64Array>(&batch, "low")?;
        let c_col = col::<Decimal64Array>(&batch, "close")?;
        let v_col = col::<Decimal64Array>(&batch, "volume")?;
        let q_col = col::<Decimal64Array>(&batch, "quote_amount")?;
        let cnt_col = col::<Int64Array>(&batch, "trade_count")?;
        let tbv_col = col::<Decimal64Array>(&batch, "taker_buy_volume")?;
        let tbq_col = col::<Decimal64Array>(&batch, "taker_buy_quote_amount")?;
        let st_col = col::<StringArray>(&batch, "trade_status")?;
        for i in 0..batch.num_rows() {
            rows.push(CryptoKline {
                instrument_id: CryptoInstrumentId::parse(req_str(id_col, i, "instrument_id")?)?,
                open_time_ms: t_col.value(i),
                open: req_dec(o_col, i, CRYPTO_PRICE_SCALE, "open")?,
                high: req_dec(h_col, i, CRYPTO_PRICE_SCALE, "high")?,
                low: req_dec(l_col, i, CRYPTO_PRICE_SCALE, "low")?,
                close: req_dec(c_col, i, CRYPTO_PRICE_SCALE, "close")?,
                volume: req_dec(v_col, i, CRYPTO_QTY_SCALE, "volume")?,
                quote_amount: req_dec(q_col, i, CRYPTO_PRICE_SCALE, "quote_amount")?,
                trade_count: cnt_col.value(i),
                taker_buy_volume: req_dec(tbv_col, i, CRYPTO_QTY_SCALE, "taker_buy_volume")?,
                taker_buy_quote_amount: req_dec(
                    tbq_col,
                    i,
                    CRYPTO_PRICE_SCALE,
                    "taker_buy_quote_amount",
                )?,
                trade_status: CryptoTradeStatus::from_parquet_str(req_str(
                    st_col,
                    i,
                    "trade_status",
                )?)?,
            });
        }
    }
    ensure_sorted_unique("crypto_kline", &rows, |r| (r.instrument_id, r.open_time_ms))?;
    Ok(rows)
}

// ---------- CryptoMarkIndexKline ----------

fn mark_index_schema() -> Schema {
    use DataType::{Decimal64, Int64, Utf8};
    Schema::new(vec![
        Field::new("instrument_id", Utf8, false),
        Field::new("open_time_ms", Int64, false),
        Field::new("mark_open", Decimal64(P, S_PRICE), false),
        Field::new("mark_high", Decimal64(P, S_PRICE), false),
        Field::new("mark_low", Decimal64(P, S_PRICE), false),
        Field::new("mark_close", Decimal64(P, S_PRICE), false),
        Field::new("index_open", Decimal64(P, S_PRICE), true),
        Field::new("index_high", Decimal64(P, S_PRICE), true),
        Field::new("index_low", Decimal64(P, S_PRICE), true),
        Field::new("index_close", Decimal64(P, S_PRICE), true),
    ])
}

pub fn write_crypto_mark_index_parquet(
    path: &Path,
    rows: &[CryptoMarkIndexKline],
) -> Result<(), StoreError> {
    ensure_sorted_unique("crypto_mark_index", rows, |r| {
        (r.instrument_id, r.open_time_ms)
    })?;
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.instrument_id.as_str()),
        )),
        Arc::new(Int64Array::from_iter_values(
            rows.iter().map(|r| r.open_time_ms),
        )),
        dec_col_req(rows.iter().map(|r| r.mark_open), CRYPTO_PRICE_SCALE)?,
        dec_col_req(rows.iter().map(|r| r.mark_high), CRYPTO_PRICE_SCALE)?,
        dec_col_req(rows.iter().map(|r| r.mark_low), CRYPTO_PRICE_SCALE)?,
        dec_col_req(rows.iter().map(|r| r.mark_close), CRYPTO_PRICE_SCALE)?,
        dec_col_opt(rows.iter().map(|r| r.index_open), CRYPTO_PRICE_SCALE)?,
        dec_col_opt(rows.iter().map(|r| r.index_high), CRYPTO_PRICE_SCALE)?,
        dec_col_opt(rows.iter().map(|r| r.index_low), CRYPTO_PRICE_SCALE)?,
        dec_col_opt(rows.iter().map(|r| r.index_close), CRYPTO_PRICE_SCALE)?,
    ];
    write_batch(path, mark_index_schema(), columns)
}

pub fn read_crypto_mark_index_parquet(
    path: &Path,
) -> Result<Vec<CryptoMarkIndexKline>, StoreError> {
    read_crypto_mark_index_file(File::open(path)?)
}

pub fn read_crypto_mark_index_file(file: File) -> Result<Vec<CryptoMarkIndexKline>, StoreError> {
    let mut rows = Vec::new();
    for batch in read_batches_from_file(file)? {
        let id_col = col::<StringArray>(&batch, "instrument_id")?;
        let t_col = col::<Int64Array>(&batch, "open_time_ms")?;
        let mo = col::<Decimal64Array>(&batch, "mark_open")?;
        let mh = col::<Decimal64Array>(&batch, "mark_high")?;
        let ml = col::<Decimal64Array>(&batch, "mark_low")?;
        let mc = col::<Decimal64Array>(&batch, "mark_close")?;
        let io = col::<Decimal64Array>(&batch, "index_open")?;
        let ih = col::<Decimal64Array>(&batch, "index_high")?;
        let il = col::<Decimal64Array>(&batch, "index_low")?;
        let ic = col::<Decimal64Array>(&batch, "index_close")?;
        for i in 0..batch.num_rows() {
            rows.push(CryptoMarkIndexKline {
                instrument_id: CryptoInstrumentId::parse(req_str(id_col, i, "instrument_id")?)?,
                open_time_ms: t_col.value(i),
                mark_open: req_dec(mo, i, CRYPTO_PRICE_SCALE, "mark_open")?,
                mark_high: req_dec(mh, i, CRYPTO_PRICE_SCALE, "mark_high")?,
                mark_low: req_dec(ml, i, CRYPTO_PRICE_SCALE, "mark_low")?,
                mark_close: req_dec(mc, i, CRYPTO_PRICE_SCALE, "mark_close")?,
                index_open: opt_dec(io, i, CRYPTO_PRICE_SCALE)?,
                index_high: opt_dec(ih, i, CRYPTO_PRICE_SCALE)?,
                index_low: opt_dec(il, i, CRYPTO_PRICE_SCALE)?,
                index_close: opt_dec(ic, i, CRYPTO_PRICE_SCALE)?,
            });
        }
    }
    ensure_sorted_unique("crypto_mark_index", &rows, |r| {
        (r.instrument_id, r.open_time_ms)
    })?;
    Ok(rows)
}

// ---------- CryptoFundingRate ----------

fn funding_schema() -> Schema {
    use DataType::{Decimal64, Int64, Utf8};
    Schema::new(vec![
        Field::new("instrument_id", Utf8, false),
        Field::new("funding_time_ms", Int64, false),
        Field::new("funding_rate", Decimal64(P, S_RATE), false),
        Field::new("mark_price", Decimal64(P, S_PRICE), true),
    ])
}

pub fn write_crypto_funding_rates_parquet(
    path: &Path,
    rows: &[CryptoFundingRate],
) -> Result<(), StoreError> {
    ensure_sorted_unique("crypto_funding_rate", rows, |r| {
        (r.instrument_id, r.funding_time_ms)
    })?;
    for row in rows {
        row.validate()?;
    }
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.instrument_id.as_str()),
        )),
        Arc::new(Int64Array::from_iter_values(
            rows.iter().map(|r| r.funding_time_ms),
        )),
        dec_col_req(rows.iter().map(|r| r.funding_rate), CRYPTO_RATE_SCALE)?,
        dec_col_opt(rows.iter().map(|r| r.mark_price), CRYPTO_PRICE_SCALE)?,
    ];
    write_batch(path, funding_schema(), columns)
}

pub fn read_crypto_funding_rates_parquet(
    path: &Path,
) -> Result<Vec<CryptoFundingRate>, StoreError> {
    read_crypto_funding_rates_file(File::open(path)?)
}

pub fn read_crypto_funding_rates_file(file: File) -> Result<Vec<CryptoFundingRate>, StoreError> {
    let mut rows = Vec::new();
    for batch in read_batches_from_file(file)? {
        let id_col = col::<StringArray>(&batch, "instrument_id")?;
        let t_col = col::<Int64Array>(&batch, "funding_time_ms")?;
        let rate_col = col::<Decimal64Array>(&batch, "funding_rate")?;
        let mark_col = col::<Decimal64Array>(&batch, "mark_price")?;
        for i in 0..batch.num_rows() {
            let row = CryptoFundingRate {
                instrument_id: CryptoInstrumentId::parse(req_str(id_col, i, "instrument_id")?)?,
                funding_time_ms: t_col.value(i),
                funding_rate: req_dec(rate_col, i, CRYPTO_RATE_SCALE, "funding_rate")?,
                mark_price: opt_dec(mark_col, i, CRYPTO_PRICE_SCALE)?,
            };
            row.validate()?;
            rows.push(row);
        }
    }
    ensure_sorted_unique("crypto_funding_rate", &rows, |r| {
        (r.instrument_id, r.funding_time_ms)
    })?;
    Ok(rows)
}

// ---------- CryptoOiMetrics ----------

fn oi_metrics_schema() -> Schema {
    use DataType::{Decimal64, Int64, Utf8};
    Schema::new(vec![
        Field::new("instrument_id", Utf8, false),
        Field::new("sample_time_ms", Int64, false),
        Field::new("open_interest", Decimal64(P, S_QTY), false),
        Field::new("open_interest_value", Decimal64(P, S_PRICE), false),
        Field::new("top_trader_ls_acc_ratio", Decimal64(P, S_RATE), true),
        Field::new("top_trader_ls_pos_ratio", Decimal64(P, S_RATE), true),
        Field::new("global_ls_acc_ratio", Decimal64(P, S_RATE), true),
        Field::new("taker_ls_vol_ratio", Decimal64(P, S_RATE), true),
    ])
}

pub fn write_crypto_oi_metrics_parquet(
    path: &Path,
    rows: &[CryptoOiMetrics],
) -> Result<(), StoreError> {
    ensure_sorted_unique("crypto_oi_metrics", rows, |r| {
        (r.instrument_id, r.sample_time_ms)
    })?;
    let columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.instrument_id.as_str()),
        )),
        Arc::new(Int64Array::from_iter_values(
            rows.iter().map(|r| r.sample_time_ms),
        )),
        dec_col_req(rows.iter().map(|r| r.open_interest), CRYPTO_QTY_SCALE)?,
        dec_col_req(
            rows.iter().map(|r| r.open_interest_value),
            CRYPTO_PRICE_SCALE,
        )?,
        dec_col_opt(
            rows.iter().map(|r| r.top_trader_ls_acc_ratio),
            CRYPTO_RATE_SCALE,
        )?,
        dec_col_opt(
            rows.iter().map(|r| r.top_trader_ls_pos_ratio),
            CRYPTO_RATE_SCALE,
        )?,
        dec_col_opt(
            rows.iter().map(|r| r.global_ls_acc_ratio),
            CRYPTO_RATE_SCALE,
        )?,
        dec_col_opt(rows.iter().map(|r| r.taker_ls_vol_ratio), CRYPTO_RATE_SCALE)?,
    ];
    write_batch(path, oi_metrics_schema(), columns)
}

pub fn read_crypto_oi_metrics_parquet(path: &Path) -> Result<Vec<CryptoOiMetrics>, StoreError> {
    read_crypto_oi_metrics_file(File::open(path)?)
}

pub fn read_crypto_oi_metrics_file(file: File) -> Result<Vec<CryptoOiMetrics>, StoreError> {
    let mut rows = Vec::new();
    for batch in read_batches_from_file(file)? {
        let id_col = col::<StringArray>(&batch, "instrument_id")?;
        let t_col = col::<Int64Array>(&batch, "sample_time_ms")?;
        let oi_col = col::<Decimal64Array>(&batch, "open_interest")?;
        let oiv_col = col::<Decimal64Array>(&batch, "open_interest_value")?;
        let t_acc = col::<Decimal64Array>(&batch, "top_trader_ls_acc_ratio")?;
        let t_pos = col::<Decimal64Array>(&batch, "top_trader_ls_pos_ratio")?;
        let g_acc = col::<Decimal64Array>(&batch, "global_ls_acc_ratio")?;
        let taker = col::<Decimal64Array>(&batch, "taker_ls_vol_ratio")?;
        for i in 0..batch.num_rows() {
            rows.push(CryptoOiMetrics {
                instrument_id: CryptoInstrumentId::parse(req_str(id_col, i, "instrument_id")?)?,
                sample_time_ms: t_col.value(i),
                open_interest: req_dec(oi_col, i, CRYPTO_QTY_SCALE, "open_interest")?,
                open_interest_value: req_dec(
                    oiv_col,
                    i,
                    CRYPTO_PRICE_SCALE,
                    "open_interest_value",
                )?,
                top_trader_ls_acc_ratio: opt_dec(t_acc, i, CRYPTO_RATE_SCALE)?,
                top_trader_ls_pos_ratio: opt_dec(t_pos, i, CRYPTO_RATE_SCALE)?,
                global_ls_acc_ratio: opt_dec(g_acc, i, CRYPTO_RATE_SCALE)?,
                taker_ls_vol_ratio: opt_dec(taker, i, CRYPTO_RATE_SCALE)?,
            });
        }
    }
    ensure_sorted_unique("crypto_oi_metrics", &rows, |r| {
        (r.instrument_id, r.sample_time_ms)
    })?;
    Ok(rows)
}
