use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use arrow_array::{Array, Date32Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use qsuite_core::{CALENDAR_START_DATE, TradeDate, TradingCalendar};

use crate::error::StoreError;

/// Column name for `trading_calendar` Parquet files.
pub const CALENDAR_COLUMN_NAME: &str = "trade_date";
/// File stem for `trading_calendar` immutable Parquet files.
pub const CALENDAR_TABLE_STEM: &str = "trading_calendar";

/// Verifies `TradingCalendar` invariants (starts at `1990-12-19`).
pub fn validate_trading_calendar(calendar: &TradingCalendar) -> Result<(), StoreError> {
    if calendar.first() != CALENDAR_START_DATE {
        return Err(StoreError::InvariantViolation(format!(
            "trading calendar must start at {CALENDAR_START_DATE}, got {}",
            calendar.first()
        )));
    }
    Ok(())
}

/// Writes `calendar` to `path` as `DATE32` with `ZSTD` compression and `sync_all()`.
pub fn write_trading_calendar_parquet(
    path: &Path,
    calendar: &TradingCalendar,
) -> Result<(), StoreError> {
    validate_trading_calendar(calendar)?;
    let schema = Arc::new(Schema::new(vec![Field::new(
        CALENDAR_COLUMN_NAME,
        DataType::Date32,
        false,
    )]));
    let array =
        Date32Array::from_iter_values(calendar.dates().iter().map(|d| d.days_since_epoch()));
    let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(array)])?;
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .build();
    let file = File::create(path)?;
    let mut writer = ArrowWriter::try_new(file, schema, Some(props))?;
    writer.write(&batch)?;
    let file = writer.into_inner()?;
    qsuite_storage::fs::sync_file_for_path(&file, path)?;
    Ok(())
}

/// Reads and validates a `TradingCalendar` from `path`.
pub fn read_trading_calendar_parquet(path: &Path) -> Result<TradingCalendar, StoreError> {
    read_trading_calendar_file(File::open(path)?)
}

pub(crate) fn read_trading_calendar_file(file: File) -> Result<TradingCalendar, StoreError> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let schema = builder.schema();
    if schema.fields().len() != 1
        || schema.field(0).is_nullable()
        || schema.field(0).name() != CALENDAR_COLUMN_NAME
        || schema.field(0).data_type() != &DataType::Date32
    {
        return Err(StoreError::InvariantViolation(format!(
            "unexpected trading_calendar schema: {schema:?}"
        )));
    }
    let reader = builder.build()?;
    let mut dates = Vec::new();
    for batch_res in reader {
        let batch = batch_res?;
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Date32Array>()
            .ok_or_else(|| {
                StoreError::InvariantViolation("trade_date column is not Date32".into())
            })?;
        if col.null_count() > 0 {
            return Err(StoreError::InvariantViolation(
                "trade_date column contains nulls".into(),
            ));
        }
        dates.reserve(col.len());
        for idx in 0..col.len() {
            dates.push(TradeDate::from_days_since_epoch(col.value(idx))?);
        }
    }
    let calendar = TradingCalendar::new(dates)?;
    validate_trading_calendar(&calendar)?;
    Ok(calendar)
}
