use crate::StoreError;
use arrow_array::{
    Array, ArrayAccessor, ArrayRef, Date32Array, Decimal64Array, Int32Array, RecordBatch,
    StringArray,
};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder};
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use qsuite_core::{
    DECIMAL_PRECISION, FeeType, PRICE_SCALE, SecurityInfo, SettlementCycle, TradeDate,
    from_scaled_i64, to_scaled_i64,
};
use std::{fs::File, path::Path, sync::Arc};

pub const SECURITY_INFO_TABLE_STEM: &str = "security_info";
pub const COL_SECURITY_ID: &str = "security_id";
pub const COL_SECURITY_TYPE: &str = "security_type";
pub const COL_EXCHANGE: &str = "exchange";
pub const COL_BOARD: &str = "board";
pub const COL_DISPLAY_NAME: &str = "display_name";
pub const COL_LIST_DATE: &str = "list_date";
pub const COL_DELIST_DATE: &str = "delist_date";
pub const COL_TICK_SIZE: &str = "tick_size";
pub const COL_MIN_ORDER_QTY: &str = "min_order_qty";
pub const COL_ORDER_QTY_STEP: &str = "order_qty_step";
pub const COL_SETTLEMENT_CYCLE: &str = "settlement_cycle";
pub const COL_FEE_TYPE: &str = "fee_type";
const PRECISION: u8 = DECIMAL_PRECISION as u8;
const SCALE: i8 = PRICE_SCALE as i8;

fn schema() -> Schema {
    use DataType::{Date32, Decimal64, Int32, Utf8};
    Schema::new(vec![
        Field::new(COL_SECURITY_ID, Utf8, false),
        Field::new(COL_SECURITY_TYPE, Utf8, false),
        Field::new(COL_EXCHANGE, Utf8, false),
        Field::new(COL_BOARD, Utf8, false),
        Field::new(COL_DISPLAY_NAME, Utf8, false),
        Field::new(COL_LIST_DATE, Date32, false),
        Field::new(COL_DELIST_DATE, Date32, true),
        Field::new(COL_TICK_SIZE, Decimal64(PRECISION, SCALE), true),
        Field::new(COL_MIN_ORDER_QTY, Int32, true),
        Field::new(COL_ORDER_QTY_STEP, Int32, true),
        Field::new(COL_SETTLEMENT_CYCLE, Utf8, false),
        Field::new(COL_FEE_TYPE, Utf8, false),
    ])
}

pub fn validate_security_info_table(rows: &[SecurityInfo]) -> Result<(), StoreError> {
    if rows.is_empty() {
        return Err(StoreError::InvariantViolation(
            "empty security_info table".into(),
        ));
    }
    if !rows
        .iter()
        .map(|r| r.security_id)
        .is_sorted_by(|a, b| a < b)
    {
        return Err(StoreError::InvariantViolation(
            "security_id must be strictly ascending".into(),
        ));
    }
    for row in rows {
        row.validate()?;
    }
    Ok(())
}

pub fn write_security_info_parquet(path: &Path, rows: &[SecurityInfo]) -> Result<(), StoreError> {
    validate_security_info_table(rows)?;
    let strings = |field: fn(&SecurityInfo) -> &str| -> ArrayRef {
        Arc::new(StringArray::from_iter_values(rows.iter().map(field)))
    };
    let raw_ticks = rows
        .iter()
        .map(|r| {
            r.tick_size
                .map(|v| to_scaled_i64(v, PRICE_SCALE))
                .transpose()
        })
        .collect::<Result<Vec<_>, _>>()?;
    let ticks = Decimal64Array::from(raw_ticks).with_precision_and_scale(PRECISION, SCALE)?;
    let ids = StringArray::from_iter_values(rows.iter().map(|r| r.security_id.to_string()));
    let listed = Date32Array::from_iter_values(rows.iter().map(|r| r.list_date.days_since_epoch()));
    let delisted = Date32Array::from_iter(
        rows.iter()
            .map(|r| r.delist_date.map(TradeDate::days_since_epoch)),
    );
    let columns: Vec<ArrayRef> = vec![
        Arc::new(ids),
        strings(|r| r.security_type.as_parquet_str()),
        strings(|r| r.exchange.as_parquet_str()),
        strings(|r| r.board.as_parquet_str()),
        strings(|r| &r.display_name),
        Arc::new(listed),
        Arc::new(delisted),
        Arc::new(ticks),
        Arc::new(Int32Array::from_iter(rows.iter().map(|r| r.min_order_qty))),
        Arc::new(Int32Array::from_iter(rows.iter().map(|r| r.order_qty_step))),
        strings(|r| SettlementCycle::option_to_parquet_str(r.settlement_cycle)),
        strings(|r| FeeType::option_to_parquet_str(r.fee_type)),
    ];
    write_columns(path, schema(), columns)
}

pub(crate) fn parquet_writer(
    path: &Path,
    schema: Arc<Schema>,
) -> Result<ArrowWriter<File>, StoreError> {
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .set_dictionary_enabled(true)
        .build();
    Ok(ArrowWriter::try_new(
        File::create(path)?,
        schema,
        Some(props),
    )?)
}

pub(crate) fn write_columns(
    path: &Path,
    schema: Schema,
    columns: Vec<ArrayRef>,
) -> Result<(), StoreError> {
    let schema = Arc::new(schema);
    let batch = RecordBatch::try_new(schema.clone(), columns)?;
    let mut writer = parquet_writer(path, schema)?;
    writer.write(&batch)?;
    let file = writer.into_inner()?;
    qsuite_storage::fs::sync_file_for_path(&file, path)?;
    Ok(())
}

pub(crate) fn column<'a, T: Array + 'static>(
    batch: &'a RecordBatch,
    name: &str,
) -> Result<&'a T, StoreError> {
    batch
        .column_by_name(name)
        .and_then(|a| a.as_any().downcast_ref())
        .ok_or_else(|| StoreError::InvariantViolation(format!("invalid column {name}")))
}

pub(crate) fn optional<A: ArrayAccessor>(array: A, index: usize) -> Option<A::Item> {
    array.is_valid(index).then(|| array.value(index))
}

fn check_required_columns(batch: &RecordBatch) -> Result<(), StoreError> {
    for (field, array) in batch.schema().fields().iter().zip(batch.columns()) {
        if !field.is_nullable() && array.null_count() != 0 {
            return Err(StoreError::InvariantViolation(format!(
                "null in {}",
                field.name()
            )));
        }
    }
    Ok(())
}

fn decode(batch: &RecordBatch, rows: &mut Vec<SecurityInfo>) -> Result<(), StoreError> {
    let ids = column::<StringArray>(batch, COL_SECURITY_ID)?;
    let types = column::<StringArray>(batch, COL_SECURITY_TYPE)?;
    let exchanges = column::<StringArray>(batch, COL_EXCHANGE)?;
    let boards = column::<StringArray>(batch, COL_BOARD)?;
    let names = column::<StringArray>(batch, COL_DISPLAY_NAME)?;
    let listed = column::<Date32Array>(batch, COL_LIST_DATE)?;
    let delisted = column::<Date32Array>(batch, COL_DELIST_DATE)?;
    let ticks = column::<Decimal64Array>(batch, COL_TICK_SIZE)?;
    let minimums = column::<Int32Array>(batch, COL_MIN_ORDER_QTY)?;
    let steps = column::<Int32Array>(batch, COL_ORDER_QTY_STEP)?;
    let cycles = column::<StringArray>(batch, COL_SETTLEMENT_CYCLE)?;
    let fees = column::<StringArray>(batch, COL_FEE_TYPE)?;
    rows.reserve(batch.num_rows());
    for i in 0..batch.num_rows() {
        rows.push(SecurityInfo {
            security_id: ids.value(i).parse()?,
            security_type: types.value(i).parse()?,
            exchange: exchanges.value(i).parse()?,
            board: boards.value(i).parse()?,
            display_name: names.value(i).into(),
            list_date: TradeDate::from_days_since_epoch(listed.value(i))?,
            delist_date: optional(delisted, i)
                .map(TradeDate::from_days_since_epoch)
                .transpose()?,
            tick_size: optional(ticks, i)
                .map(|v| from_scaled_i64(v, PRICE_SCALE))
                .transpose()?,
            min_order_qty: optional(minimums, i),
            order_qty_step: optional(steps, i),
            settlement_cycle: SettlementCycle::option_from_parquet_str(cycles.value(i))?,
            fee_type: FeeType::option_from_parquet_str(fees.value(i))?,
        });
    }
    Ok(())
}

pub fn read_security_info_parquet(path: &Path) -> Result<Vec<SecurityInfo>, StoreError> {
    read_rows(path, schema(), decode, validate_security_info_table)
}

pub(crate) fn read_security_info_file(file: File) -> Result<Vec<SecurityInfo>, StoreError> {
    read_rows_with_schemas_file(file, &[schema()], decode, validate_security_info_table)
}

pub(crate) fn read_rows<T>(
    path: &Path,
    schema: Schema,
    decode: impl Fn(&RecordBatch, &mut Vec<T>) -> Result<(), StoreError>,
    validate: impl Fn(&[T]) -> Result<(), StoreError>,
) -> Result<Vec<T>, StoreError> {
    read_rows_with_schemas(path, &[schema], decode, validate)
}

pub(crate) fn read_rows_with_schemas<T>(
    path: &Path,
    schemas: &[Schema],
    decode: impl Fn(&RecordBatch, &mut Vec<T>) -> Result<(), StoreError>,
    validate: impl Fn(&[T]) -> Result<(), StoreError>,
) -> Result<Vec<T>, StoreError> {
    let mut rows = Vec::new();
    scan_parquet_batches(path, schemas, |batch| decode(batch, &mut rows))?;
    validate(&rows)?;
    Ok(rows)
}

pub(crate) fn read_rows_with_schemas_file<T>(
    file: File,
    schemas: &[Schema],
    decode: impl Fn(&RecordBatch, &mut Vec<T>) -> Result<(), StoreError>,
    validate: impl Fn(&[T]) -> Result<(), StoreError>,
) -> Result<Vec<T>, StoreError> {
    let mut rows = Vec::new();
    scan_parquet_batches_file(file, schemas, |batch| decode(batch, &mut rows))?;
    validate(&rows)?;
    Ok(rows)
}

pub(crate) fn scan_parquet_batches(
    path: &Path,
    schemas: &[Schema],
    on_batch: impl FnMut(&RecordBatch) -> Result<(), StoreError>,
) -> Result<u64, StoreError> {
    scan_parquet_batches_file(File::open(path)?, schemas, on_batch)
}

pub(crate) fn scan_parquet_batches_file(
    file: File,
    schemas: &[Schema],
    mut on_batch: impl FnMut(&RecordBatch) -> Result<(), StoreError>,
) -> Result<u64, StoreError> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    if !schemas
        .iter()
        .any(|schema| builder.schema().fields() == schema.fields())
    {
        return Err(StoreError::InvariantViolation(format!(
            "unexpected parquet schema: {:?}",
            builder.schema()
        )));
    }
    let mut rows = 0;
    for batch in builder.build()? {
        let batch = batch?;
        check_required_columns(&batch)?;
        on_batch(&batch)?;
        rows += batch.num_rows() as u64;
    }
    Ok(rows)
}
