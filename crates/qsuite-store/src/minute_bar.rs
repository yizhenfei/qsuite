use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use arrow_array::{Date32Array, Decimal64Array, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::{ArrowWriter, ProjectionMask};
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use qsuite_core::{
    DECIMAL_PRECISION, Decimal, MinuteBar, PRICE_SCALE, SecurityId, TradeDate, TradingCalendar,
    from_scaled_i64, is_regular_minute_bar_time, to_scaled_i64,
};

use crate::dataset_codec::SecurityReferences;
use crate::error::StoreError;
use crate::manifest::MonthlyPartitionedTableManifest;
use crate::security_info::{column, read_rows};
use crate::verify::{VerifyOptions, check_physical_layout};

pub const MINUTE_BAR_TABLE_STEM: &str = "minute_bar";
pub const MINUTE_BAR_DIR: &str = "data/minute_bar";

const PRECISION: u8 = DECIMAL_PRECISION as u8;
const SCALE: i8 = PRICE_SCALE as i8;
const STREAM_BATCH_SIZE: usize = 65_536;

pub fn minute_bar_schema() -> Schema {
    Schema::new(vec![
        Field::new("security_id", DataType::Utf8, false),
        Field::new("trade_date", DataType::Date32, false),
        Field::new("bar_time", DataType::Int32, false),
        Field::new("bar_mins", DataType::Int32, false),
        Field::new("open", DataType::Decimal64(PRECISION, SCALE), false),
        Field::new("high", DataType::Decimal64(PRECISION, SCALE), false),
        Field::new("low", DataType::Decimal64(PRECISION, SCALE), false),
        Field::new("close", DataType::Decimal64(PRECISION, SCALE), false),
        Field::new("volume", DataType::Int64, false),
        Field::new("amount", DataType::Decimal64(PRECISION, SCALE), false),
    ])
}

pub fn validate_minute_bar_row(bar: &MinuteBar) -> Result<(), StoreError> {
    if !matches!(bar.bar_mins, 1 | 5) {
        return Err(StoreError::InvariantViolation(format!(
            "minute_bar {} {} bar_mins must be 1 or 5, got {}",
            bar.security_id, bar.trade_date, bar.bar_mins
        )));
    }
    if !is_regular_minute_bar_time(bar.bar_time) {
        return Err(StoreError::InvariantViolation(format!(
            "minute_bar {} {} invalid bar_time {}",
            bar.security_id, bar.trade_date, bar.bar_time
        )));
    }
    if bar.open <= Decimal::ZERO
        || bar.high <= Decimal::ZERO
        || bar.low <= Decimal::ZERO
        || bar.close <= Decimal::ZERO
    {
        return Err(StoreError::InvariantViolation(format!(
            "minute_bar {} {} {} OHLC must be positive",
            bar.security_id, bar.trade_date, bar.bar_time
        )));
    }
    let hi_bound = bar.open.max(bar.close);
    let lo_bound = bar.open.min(bar.close);
    if bar.high < hi_bound || bar.low > lo_bound {
        return Err(StoreError::InvariantViolation(format!(
            "minute_bar {} {} {} violates high >= max(open,close) >= min(open,close) >= low",
            bar.security_id, bar.trade_date, bar.bar_time
        )));
    }
    if bar.volume < 0 {
        return Err(StoreError::InvariantViolation(format!(
            "minute_bar {} {} {} volume must be non-negative",
            bar.security_id, bar.trade_date, bar.bar_time
        )));
    }
    if bar.amount < Decimal::ZERO {
        return Err(StoreError::InvariantViolation(format!(
            "minute_bar {} {} {} amount must be non-negative",
            bar.security_id, bar.trade_date, bar.bar_time
        )));
    }
    Ok(())
}

pub fn validate_minute_bar_rows(rows: &[MinuteBar]) -> Result<(), StoreError> {
    let mut prev_key: Option<(SecurityId, TradeDate, i32)> = None;
    let mut prev_day: Option<(SecurityId, TradeDate, i32)> = None;
    for bar in rows {
        validate_minute_bar_row(bar)?;
        let key = (bar.security_id, bar.trade_date, bar.bar_time);
        if prev_key.is_some_and(|p| key <= p) {
            return Err(StoreError::InvariantViolation(format!(
                "unordered or duplicate minute_bar key ({}, {}, {})",
                bar.security_id, bar.trade_date, bar.bar_time
            )));
        }
        prev_key = Some(key);
        let day = (bar.security_id, bar.trade_date);
        match prev_day {
            Some((ps, pd, mins)) if (ps, pd) == day && mins != bar.bar_mins => {
                return Err(StoreError::InvariantViolation(format!(
                    "inconsistent bar_mins for minute_bar {} {}: {mins} vs {}",
                    bar.security_id, bar.trade_date, bar.bar_mins
                )));
            }
            _ => prev_day = Some((bar.security_id, bar.trade_date, bar.bar_mins)),
        }
    }
    Ok(())
}

fn decimal_array(values: impl Iterator<Item = Decimal>) -> Result<Arc<Decimal64Array>, StoreError> {
    let scaled = values
        .map(|v| to_scaled_i64(v, PRICE_SCALE))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Arc::new(
        Decimal64Array::from(scaled).with_precision_and_scale(PRECISION, SCALE)?,
    ))
}

fn rows_to_batch(schema: Arc<Schema>, rows: &[MinuteBar]) -> Result<RecordBatch, StoreError> {
    let security_id = Arc::new(StringArray::from_iter_values(
        rows.iter().map(|r| r.security_id.to_string()),
    ));
    let trade_date = Arc::new(Date32Array::from_iter_values(
        rows.iter().map(|r| r.trade_date.days_since_epoch()),
    ));
    let bar_time = Arc::new(Int32Array::from_iter_values(
        rows.iter().map(|r| r.bar_time),
    ));
    let bar_mins = Arc::new(Int32Array::from_iter_values(
        rows.iter().map(|r| r.bar_mins),
    ));
    let open = decimal_array(rows.iter().map(|r| r.open))?;
    let high = decimal_array(rows.iter().map(|r| r.high))?;
    let low = decimal_array(rows.iter().map(|r| r.low))?;
    let close = decimal_array(rows.iter().map(|r| r.close))?;
    let volume = Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.volume)));
    let amount = decimal_array(rows.iter().map(|r| r.amount))?;
    Ok(RecordBatch::try_new(
        schema,
        vec![
            security_id,
            trade_date,
            bar_time,
            bar_mins,
            open,
            high,
            low,
            close,
            volume,
            amount,
        ],
    )?)
}

/// Streaming ZSTD Parquet writer for canonical `minute_bar` monthly partitions.
///
/// Enforces strict ascending `(security_id, trade_date, bar_time)`, per-row OHLC/volume/amount
/// invariants, and uniform `bar_mins` within each `(security_id, trade_date)` across chunks.
pub struct MinuteBarParquetWriter {
    writer: ArrowWriter<File>,
    schema: Arc<Schema>,
    prev_key: Option<(SecurityId, TradeDate, i32)>,
    prev_day: Option<(SecurityId, TradeDate, i32)>,
    row_count: u64,
    latest_trade_date: Option<TradeDate>,
}

impl MinuteBarParquetWriter {
    pub fn create(path: &Path) -> Result<Self, StoreError> {
        let schema = Arc::new(minute_bar_schema());
        let file = File::create(path)?;
        let props = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::default()))
            .set_max_row_group_row_count(Some(STREAM_BATCH_SIZE))
            .build();
        let writer = ArrowWriter::try_new(file, Arc::clone(&schema), Some(props))?;
        Ok(Self {
            writer,
            schema,
            prev_key: None,
            prev_day: None,
            row_count: 0,
            latest_trade_date: None,
        })
    }

    pub fn write_chunk(&mut self, rows: &[MinuteBar]) -> Result<(), StoreError> {
        if rows.is_empty() {
            return Ok(());
        }
        for bar in rows {
            validate_minute_bar_row(bar)?;
            let key = (bar.security_id, bar.trade_date, bar.bar_time);
            if self.prev_key.is_some_and(|p| key <= p) {
                return Err(StoreError::InvariantViolation(format!(
                    "unordered or duplicate minute_bar key ({}, {}, {})",
                    bar.security_id, bar.trade_date, bar.bar_time
                )));
            }
            self.prev_key = Some(key);
            match self.prev_day {
                Some((ps, pd, mins))
                    if ps == bar.security_id && pd == bar.trade_date && mins != bar.bar_mins =>
                {
                    return Err(StoreError::InvariantViolation(format!(
                        "inconsistent bar_mins for minute_bar {} {}: {mins} vs {}",
                        bar.security_id, bar.trade_date, bar.bar_mins
                    )));
                }
                _ => self.prev_day = Some((bar.security_id, bar.trade_date, bar.bar_mins)),
            }
            self.latest_trade_date = Some(
                self.latest_trade_date
                    .map_or(bar.trade_date, |d| d.max(bar.trade_date)),
            );
        }
        for chunk in rows.chunks(STREAM_BATCH_SIZE) {
            let batch = rows_to_batch(Arc::clone(&self.schema), chunk)?;
            self.writer.write(&batch)?;
            self.row_count += chunk.len() as u64;
        }
        Ok(())
    }

    pub fn row_count(&self) -> u64 {
        self.row_count
    }

    pub fn latest_trade_date(&self) -> Option<TradeDate> {
        self.latest_trade_date
    }

    pub fn finish(self) -> Result<(u64, Option<TradeDate>), StoreError> {
        let row_count = self.row_count;
        let latest = self.latest_trade_date;
        let file = self.writer.into_inner()?;
        file.sync_all()?;
        Ok((row_count, latest))
    }
}

pub fn write_minute_bar_parquet(path: &Path, rows: &[MinuteBar]) -> Result<(), StoreError> {
    let mut writer = MinuteBarParquetWriter::create(path)?;
    writer.write_chunk(rows)?;
    let _ = writer.finish()?;
    Ok(())
}

pub fn read_minute_bar_parquet(path: &Path) -> Result<Vec<MinuteBar>, StoreError> {
    read_rows(
        path,
        minute_bar_schema(),
        |batch, rows| {
            decode_minute_bar_batch(batch, |bar| {
                rows.push(bar);
                Ok(())
            })
        },
        validate_minute_bar_rows,
    )
}

fn decode_minute_bar_batch(
    batch: &RecordBatch,
    mut on_row: impl FnMut(MinuteBar) -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    let security_id = column::<StringArray>(batch, "security_id")?;
    let trade_date = column::<Date32Array>(batch, "trade_date")?;
    let bar_time = column::<Int32Array>(batch, "bar_time")?;
    let bar_mins = column::<Int32Array>(batch, "bar_mins")?;
    let open = column::<Decimal64Array>(batch, "open")?;
    let high = column::<Decimal64Array>(batch, "high")?;
    let low = column::<Decimal64Array>(batch, "low")?;
    let close = column::<Decimal64Array>(batch, "close")?;
    let volume = column::<Int64Array>(batch, "volume")?;
    let amount = column::<Decimal64Array>(batch, "amount")?;
    for i in 0..batch.num_rows() {
        let bar = MinuteBar {
            security_id: security_id.value(i).parse()?,
            trade_date: TradeDate::from_days_since_epoch(trade_date.value(i))?,
            bar_time: bar_time.value(i),
            bar_mins: bar_mins.value(i),
            open: from_scaled_i64(open.value(i), PRICE_SCALE)?,
            high: from_scaled_i64(high.value(i), PRICE_SCALE)?,
            low: from_scaled_i64(low.value(i), PRICE_SCALE)?,
            close: from_scaled_i64(close.value(i), PRICE_SCALE)?,
            volume: volume.value(i),
            amount: from_scaled_i64(amount.value(i), PRICE_SCALE)?,
        };
        on_row(bar)?;
    }
    Ok(())
}

/// Streams Arrow `RecordBatch`es from a `minute_bar` Parquet file with optional column projection.
pub fn visit_minute_bar_batches(
    path: &Path,
    columns: Option<&[&str]>,
    mut visitor: impl FnMut(&RecordBatch) -> Result<(), StoreError>,
) -> Result<u64, StoreError> {
    let file = File::open(path)?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let reader = if let Some(cols) = columns {
        let indices = cols
            .iter()
            .map(|col| {
                builder.schema().index_of(col).map_err(|_| {
                    StoreError::InvariantViolation(format!(
                        "missing column '{col}' in minute_bar file {}",
                        path.display()
                    ))
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mask = ProjectionMask::roots(builder.parquet_schema(), indices);
        builder
            .with_projection(mask)
            .with_batch_size(STREAM_BATCH_SIZE)
            .build()?
    } else {
        builder.with_batch_size(STREAM_BATCH_SIZE).build()?
    };
    let mut total = 0_u64;
    for batch in reader {
        let batch = batch?;
        total += batch.num_rows() as u64;
        visitor(&batch)?;
    }
    Ok(total)
}

/// Streams a `minute_bar` Parquet file grouped by `(security_id, trade_date)` with O(day bars) memory.
pub fn visit_minute_bar_days(
    path: &Path,
    mut visitor: impl FnMut(SecurityId, TradeDate, &[MinuteBar]) -> Result<(), StoreError>,
) -> Result<u64, StoreError> {
    let mut current: Vec<MinuteBar> = Vec::with_capacity(241);
    let mut current_key: Option<(SecurityId, TradeDate)> = None;
    let total = visit_minute_bar_batches(path, None, |batch| {
        decode_minute_bar_batch(batch, |bar| {
            let key = (bar.security_id, bar.trade_date);
            match current_key {
                Some(prev) if prev != key => {
                    visitor(prev.0, prev.1, &current)?;
                    current.clear();
                    current_key = Some(key);
                }
                None => current_key = Some(key),
                _ => {}
            }
            current.push(bar);
            Ok(())
        })
    })?;
    if let Some((sec, date)) = current_key
        && !current.is_empty()
    {
        visitor(sec, date, &current)?;
    }
    Ok(total)
}

/// Validates a `minute_bar` monthly snapshot strictly in streaming mode (bounded memory).
pub(crate) fn validate_minute_bar_snapshot(
    root: &Path,
    table: &MonthlyPartitionedTableManifest,
    refs: Option<(&TradingCalendar, &SecurityReferences)>,
    snapshot_latest: TradeDate,
    options: VerifyOptions,
) -> Result<(), StoreError> {
    table.validate_partitions(MINUTE_BAR_TABLE_STEM)?;
    let mut latest = None;
    let mut covered = std::collections::HashSet::new();
    let check_coverage = !options.allow_coverage_lag;
    for part in &table.partitions {
        let abs = root.join(&part.path);
        check_physical_layout(&abs)?;
        let expected_schema = minute_bar_schema();
        let file = File::open(&abs)?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
        if builder.schema().as_ref() != &expected_schema {
            return Err(StoreError::InvariantViolation(format!(
                "minute_bar schema mismatch in {}",
                part.path
            )));
        }
        let mut prev_key: Option<(SecurityId, TradeDate, i32)> = None;
        let mut prev_day: Option<(SecurityId, TradeDate, i32)> = None;
        let mut row_count = 0_u64;
        for batch in builder.with_batch_size(STREAM_BATCH_SIZE).build()? {
            let batch = batch?;
            row_count += batch.num_rows() as u64;
            decode_minute_bar_batch(&batch, |bar| {
                validate_minute_bar_row(&bar)?;
                if bar.trade_date.year() != part.year || bar.trade_date.month() != part.month {
                    return Err(StoreError::InvariantViolation(format!(
                        "minute_bar {} {} falls outside partition {:04}-{:02}",
                        bar.security_id, bar.trade_date, part.year, part.month
                    )));
                }
                let key = (bar.security_id, bar.trade_date, bar.bar_time);
                if prev_key.is_some_and(|p| key <= p) {
                    return Err(StoreError::InvariantViolation(format!(
                        "unordered or duplicate minute_bar key ({}, {}, {}) in {}",
                        bar.security_id, bar.trade_date, bar.bar_time, part.path
                    )));
                }
                prev_key = Some(key);
                match prev_day {
                    Some((ps, pd, mins))
                        if ps == bar.security_id
                            && pd == bar.trade_date
                            && mins != bar.bar_mins =>
                    {
                        return Err(StoreError::InvariantViolation(format!(
                            "inconsistent bar_mins for minute_bar {} {} in {}",
                            bar.security_id, bar.trade_date, part.path
                        )));
                    }
                    _ => prev_day = Some((bar.security_id, bar.trade_date, bar.bar_mins)),
                }
                if let Some((calendar, securities)) = refs {
                    securities.check(MINUTE_BAR_TABLE_STEM, bar.security_id, false)?;
                    if !calendar.contains(bar.trade_date) {
                        return Err(StoreError::InvariantViolation(format!(
                            "minute_bar {} {} is outside trading calendar",
                            bar.security_id, bar.trade_date
                        )));
                    }
                    if bar.trade_date > snapshot_latest {
                        return Err(StoreError::InvariantViolation(format!(
                            "minute_bar {} {} exceeds latest_trade_date {snapshot_latest}",
                            bar.security_id, bar.trade_date
                        )));
                    }
                }
                if check_coverage {
                    covered.insert(bar.trade_date);
                }
                latest = latest.max(Some(bar.trade_date));
                Ok(())
            })?;
        }
        if row_count != part.row_count {
            return Err(StoreError::InvariantViolation(format!(
                "minute_bar {} row_count expected {}, found {row_count}",
                part.path, part.row_count
            )));
        }
    }
    table.validate_latest(MINUTE_BAR_TABLE_STEM, latest)?;
    if check_coverage
        && let Some((calendar, _)) = refs
        && let Some(latest_date) = latest
    {
        let start = TradeDate::from_ymd(
            qsuite_core::MINUTE_BAR_START_DATE.0,
            qsuite_core::MINUTE_BAR_START_DATE.1,
            qsuite_core::MINUTE_BAR_START_DATE.2,
        )?;
        let expected: Vec<TradeDate> = calendar
            .dates()
            .iter()
            .copied()
            .filter(|&d| d >= start)
            .collect();
        if let Some(last_cal) = expected.last().copied()
            && latest_date < last_cal
        {
            return Err(StoreError::InvariantViolation(format!(
                "minute_bar latest_trade_date {latest_date} lags calendar latest {last_cal}"
            )));
        }
        let missing = expected
            .into_iter()
            .filter(|&d| d <= latest_date && !covered.contains(&d))
            .collect::<Vec<_>>();
        if !missing.is_empty() {
            return Err(StoreError::InvariantViolation(format!(
                "minute_bar missing {} trading day(s), first missing {}",
                missing.len(),
                missing[0]
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use qsuite_core::{
        Board, Exchange, FeeType, SecurityInfo, SecurityType, SettlementCycle, parse_decimal_exact,
    };

    fn dec(s: &str) -> Decimal {
        parse_decimal_exact(s).unwrap()
    }

    #[expect(clippy::too_many_arguments, reason = "Compact test bar constructor")]
    fn bar(
        id: &str,
        d: (i32, u8, u8),
        bar_time: i32,
        bar_mins: i32,
        o: &str,
        h: &str,
        l: &str,
        c: &str,
        volume: i64,
        amount: &str,
    ) -> MinuteBar {
        MinuteBar {
            security_id: id.parse().unwrap(),
            trade_date: TradeDate::from_ymd(d.0, d.1, d.2).unwrap(),
            bar_time,
            bar_mins,
            open: dec(o),
            high: dec(h),
            low: dec(l),
            close: dec(c),
            volume,
            amount: dec(amount),
        }
    }

    fn stock(id: &str) -> SecurityInfo {
        let sid: SecurityId = id.parse().unwrap();
        SecurityInfo {
            security_id: sid,
            security_type: SecurityType::Stock,
            exchange: Exchange::Sse,
            board: Board::Main,
            display_name: "T".into(),
            list_date: TradeDate::from_ymd(2000, 1, 1).unwrap(),
            delist_date: None,
            tick_size: Some(dec("0.01")),
            min_order_qty: Some(100),
            order_qty_step: Some(100),
            settlement_cycle: Some(SettlementCycle::TPlus1),
            fee_type: Some(FeeType::Stock),
        }
    }

    #[test]
    fn minute_bar_streaming_write_read_verify_and_invariants() {
        let dir = tempfile::tempdir().unwrap();
        let store = crate::DataStore::new(dir.path());
        store.ensure_layout().unwrap();
        let d1 = TradeDate::from_ymd(2024, 6, 3).unwrap();
        let d2 = TradeDate::from_ymd(2024, 6, 4).unwrap();
        let cal = TradingCalendar::new(vec![qsuite_core::CALENDAR_START_DATE, d1, d2]).unwrap();
        store.publish_trading_calendar(&cal).unwrap();
        store.publish_security_info(&[stock("600000.SH")]).unwrap();

        let rows = vec![
            bar(
                "600000.SH",
                (2024, 6, 3),
                930,
                1,
                "10",
                "10",
                "10",
                "10",
                100,
                "1000",
            ),
            bar(
                "600000.SH",
                (2024, 6, 3),
                931,
                1,
                "10",
                "10.2",
                "9.9",
                "10.1",
                200,
                "2020",
            ),
            bar(
                "600000.SH",
                (2024, 6, 4),
                935,
                5,
                "10.1",
                "10.3",
                "10.0",
                "10.2",
                500,
                "5100",
            ),
        ];
        let mut session = store.begin_publish().unwrap();
        let mut manifest = store.read_manifest().unwrap();
        let part = crate::DataStore::stage_minute_bar_partition(&mut session, 2024, 6, |p| {
            let mut w = MinuteBarParquetWriter::create(p)?;
            w.write_chunk(&rows[..2])?;
            w.write_chunk(&rows[2..])?;
            let (count, _) = w.finish()?;
            Ok(count)
        })
        .unwrap();
        crate::DataStore::set_minute_bar_manifest(&mut manifest, vec![part], Some(d2)).unwrap();
        session.commit(manifest).unwrap();

        assert_eq!(store.read_minute_bar_month(2024, 6).unwrap(), rows);
        assert!(store.read_minute_bar_month(2024, 7).unwrap().is_empty());

        let mut days = Vec::new();
        store
            .visit_minute_bar_days_in_year(2024, |sid, td, chunk| {
                days.push((sid, td, chunk.len()));
                Ok(())
            })
            .unwrap();
        assert_eq!(days.len(), 2);
        assert_eq!(days[0].2, 2);
        assert_eq!(days[1].2, 1);

        let mut proj_rows = 0usize;
        store
            .visit_minute_bar_range(d1, d2, Some(&["security_id", "trade_date", "close"]), |b| {
                proj_rows += b.num_rows();
                Ok(())
            })
            .unwrap();
        assert_eq!(proj_rows, 3);

        // Verify passes with strict coverage flag because 2024-06-03 & 2024-06-04 are covered.
        let report = store
            .verify_minute_bar(VerifyOptions {
                allow_coverage_lag: false,
            })
            .unwrap();
        assert_eq!(report.tables[0].row_count, 3);

        // Invalid cases must be rejected.
        let bad_cases = vec![
            bar(
                "600000.SH",
                (2024, 6, 3),
                931,
                3,
                "10",
                "10",
                "10",
                "10",
                10,
                "100",
            ),
            bar(
                "600000.SH",
                (2024, 6, 3),
                1200,
                1,
                "10",
                "10",
                "10",
                "10",
                10,
                "100",
            ),
            bar(
                "600000.SH",
                (2024, 6, 3),
                931,
                1,
                "0",
                "10",
                "0",
                "10",
                10,
                "100",
            ),
            bar(
                "600000.SH",
                (2024, 6, 3),
                931,
                1,
                "10",
                "9",
                "9",
                "9",
                10,
                "100",
            ),
            bar(
                "600000.SH",
                (2024, 6, 3),
                931,
                1,
                "10",
                "10",
                "10",
                "10",
                -1,
                "100",
            ),
            bar(
                "600000.SH",
                (2024, 6, 3),
                931,
                1,
                "10",
                "10",
                "10",
                "10",
                1,
                "-1",
            ),
        ];
        for bad in bad_cases {
            assert!(validate_minute_bar_row(&bad).is_err(), "{bad:?}");
        }
        // Mixed bar_mins on same stock-day rejected.
        assert!(
            validate_minute_bar_rows(&[
                bar(
                    "600000.SH",
                    (2024, 6, 3),
                    931,
                    1,
                    "10",
                    "10",
                    "10",
                    "10",
                    10,
                    "100"
                ),
                bar(
                    "600000.SH",
                    (2024, 6, 3),
                    935,
                    5,
                    "10",
                    "10",
                    "10",
                    "10",
                    10,
                    "100"
                ),
            ])
            .is_err()
        );
        // Duplicate key rejected.
        assert!(
            validate_minute_bar_rows(&[
                bar(
                    "600000.SH",
                    (2024, 6, 3),
                    931,
                    1,
                    "10",
                    "10",
                    "10",
                    "10",
                    10,
                    "100"
                ),
                bar(
                    "600000.SH",
                    (2024, 6, 3),
                    931,
                    1,
                    "10",
                    "10",
                    "10",
                    "10",
                    10,
                    "100"
                ),
            ])
            .is_err()
        );
        // Verify GC recognizes minute_bar partition as referenced.
        let mf = store.read_manifest().unwrap();
        assert!(
            mf.referenced_paths()
                .iter()
                .any(|p| p.starts_with("data/minute_bar/2024-06."))
        );
        assert!(
            MonthlyPartitionedTableManifest {
                row_count: 1,
                partitions: vec![crate::MonthPartition {
                    year: 2024,
                    month: 13,
                    path: "x".into(),
                    row_count: 1,
                    byte_size: 1,
                    sha256: "a".into(),
                }],
                latest_trade_date: None,
            }
            .validate_partitions("minute_bar")
            .is_err()
        );
    }

    #[test]
    fn writer_and_streaming_validator_reject_corruption_and_gaps() {
        let dir = tempfile::tempdir().unwrap();
        let tmp_pq = dir.path().join("w.parquet");
        let mut w = MinuteBarParquetWriter::create(&tmp_pq).unwrap();
        w.write_chunk(&[]).unwrap();
        assert_eq!(w.row_count(), 0);
        assert_eq!(w.latest_trade_date(), None);

        let b1 = bar(
            "600000.SH",
            (2024, 6, 3),
            931,
            1,
            "10",
            "10.1",
            "9.9",
            "10",
            100,
            "1000",
        );
        let b1_dup = b1.clone();
        let b1_5m = bar(
            "600000.SH",
            (2024, 6, 3),
            935,
            5,
            "10",
            "10.1",
            "9.9",
            "10",
            100,
            "1000",
        );
        w.write_chunk(&[b1]).unwrap();
        assert_eq!(w.row_count(), 1);
        assert_eq!(
            w.latest_trade_date(),
            Some(TradeDate::from_ymd(2024, 6, 3).unwrap())
        );
        // Duplicate/unordered key rejected by writer.
        assert!(w.write_chunk(&[b1_dup]).is_err());
        // Inconsistent bar_mins within same (security_id, trade_date) rejected by writer.
        assert!(w.write_chunk(&[b1_5m]).is_err());
        let (rows, latest) = w.finish().unwrap();
        assert_eq!(rows, 1);
        assert_eq!(latest, Some(TradeDate::from_ymd(2024, 6, 3).unwrap()));

        // Missing projected column rejected.
        assert!(visit_minute_bar_batches(&tmp_pq, Some(&["no_such_col"]), |_| Ok(())).is_err());

        // Set up store with both minute_bar and intraday_agg_daily, then exercise verify_snapshot.
        let store = crate::DataStore::new(dir.path().join("store"));
        store.ensure_layout().unwrap();
        let d1 = TradeDate::from_ymd(2024, 6, 3).unwrap();
        let d2 = TradeDate::from_ymd(2024, 6, 4).unwrap();
        let d3 = TradeDate::from_ymd(2024, 6, 5).unwrap();
        let cal = TradingCalendar::new(vec![qsuite_core::CALENDAR_START_DATE, d1, d2, d3]).unwrap();
        store.publish_trading_calendar(&cal).unwrap();
        let sec = stock("600000.SH");
        store
            .publish_security_info(std::slice::from_ref(&sec))
            .unwrap();

        let good_rows = vec![
            bar(
                "600000.SH",
                (2024, 6, 3),
                931,
                1,
                "10",
                "10.1",
                "9.9",
                "10",
                100,
                "1000",
            ),
            bar(
                "600000.SH",
                (2024, 6, 4),
                931,
                1,
                "10",
                "10.1",
                "9.9",
                "10",
                100,
                "1000",
            ),
        ];
        let mut session = store.begin_publish().unwrap();
        let part = crate::DataStore::stage_minute_bar_partition(&mut session, 2024, 6, |dest| {
            write_minute_bar_parquet(dest, &good_rows)?;
            Ok(good_rows.len() as u64)
        })
        .unwrap();
        let mut mf = store.read_manifest().unwrap();
        crate::DataStore::set_minute_bar_manifest(&mut mf, vec![part.clone()], Some(d2)).unwrap();
        session.commit(mf).unwrap();

        // Full snapshot verify runs minute_bar validation (other required tables absent in minimal fixture).
        let strict_report = store
            .verify_all_report_with_options(VerifyOptions {
                allow_coverage_lag: false,
            })
            .unwrap();
        assert!(
            strict_report
                .issues
                .iter()
                .any(|i| i.table == MINUTE_BAR_TABLE_STEM)
        );
        let lag_report = store
            .verify_all_report_with_options(VerifyOptions {
                allow_coverage_lag: true,
            })
            .unwrap();
        assert!(
            lag_report
                .issues
                .iter()
                .all(|i| i.table != MINUTE_BAR_TABLE_STEM)
        );
        store
            .verify_minute_bar(VerifyOptions {
                allow_coverage_lag: true,
            })
            .unwrap();
        store
            .publish_minute_bar_partitions(vec![part.clone()], Some(d2))
            .unwrap();

        // Wrong row_count in manifest rejected by streaming visitor and validator.
        let bad_part = crate::MonthPartition {
            row_count: 99,
            ..part.clone()
        };
        let bad_table = MonthlyPartitionedTableManifest {
            row_count: 99,
            partitions: vec![bad_part],
            latest_trade_date: Some(d2.to_string()),
        };
        assert!(
            validate_minute_bar_snapshot(
                store.root(),
                &bad_table,
                None,
                d3,
                VerifyOptions {
                    allow_coverage_lag: true,
                },
            )
            .is_err()
        );
        // Out-of-partition month rejected.
        let wrong_ym_table = MonthlyPartitionedTableManifest {
            row_count: 2,
            partitions: vec![crate::MonthPartition {
                year: 2024,
                month: 7,
                ..part.clone()
            }],
            latest_trade_date: Some(d2.to_string()),
        };
        assert!(
            validate_minute_bar_snapshot(
                store.root(),
                &wrong_ym_table,
                None,
                d3,
                VerifyOptions {
                    allow_coverage_lag: true,
                },
            )
            .is_err()
        );
        // Exceeds snapshot_latest rejected.
        let refs = crate::dataset_codec::SecurityReferences::new(&[sec]);
        let good_table = store.read_manifest().unwrap().tables.minute_bar.unwrap();
        assert!(
            validate_minute_bar_snapshot(
                store.root(),
                &good_table,
                Some((&cal, &refs)),
                d1,
                VerifyOptions {
                    allow_coverage_lag: true,
                },
            )
            .is_err()
        );
        // Missing latest_trade_date mismatch rejected.
        let bad_latest = MonthlyPartitionedTableManifest {
            latest_trade_date: Some(d1.to_string()),
            ..good_table.clone()
        };
        assert!(bad_latest.validate_latest("minute_bar", Some(d2)).is_err());

        // Also write a raw file with mismatched schema, duplicate keys, inconsistent bar_mins,
        // and non-calendar trade date to cover validator branches.
        let bad_schema_path = store.root().join("data/minute_bar/bad_schema.parquet");
        let zstd_props = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::try_new(3).unwrap()))
            .build();
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![1]))])
            .unwrap();
        let mut bw = ArrowWriter::try_new(
            File::create(&bad_schema_path).unwrap(),
            schema,
            Some(zstd_props.clone()),
        )
        .unwrap();
        bw.write(&batch).unwrap();
        bw.close().unwrap();
        let (_, bad_sha) = crate::hash_and_size_file(&bad_schema_path).unwrap();
        let bad_schema_table = MonthlyPartitionedTableManifest {
            row_count: 1,
            partitions: vec![crate::MonthPartition {
                year: 2024,
                month: 6,
                path: "data/minute_bar/bad_schema.parquet".into(),
                row_count: 1,
                byte_size: 1,
                sha256: bad_sha,
            }],
            latest_trade_date: None,
        };
        let schema_err = validate_minute_bar_snapshot(
            store.root(),
            &bad_schema_table,
            None,
            d3,
            VerifyOptions {
                allow_coverage_lag: true,
            },
        )
        .unwrap_err();
        assert!(schema_err.to_string().contains("schema mismatch"));
        let dup_raw_path = store.root().join("data/minute_bar/dup.parquet");
        let dup_batch = rows_to_batch(
            Arc::new(minute_bar_schema()),
            &[
                bar(
                    "600000.SH",
                    (2024, 6, 3),
                    931,
                    1,
                    "10",
                    "10",
                    "10",
                    "10",
                    1,
                    "10",
                ),
                bar(
                    "600000.SH",
                    (2024, 6, 3),
                    931,
                    1,
                    "10",
                    "10",
                    "10",
                    "10",
                    1,
                    "10",
                ),
            ],
        )
        .unwrap();
        let mut dw = ArrowWriter::try_new(
            File::create(&dup_raw_path).unwrap(),
            Arc::new(minute_bar_schema()),
            Some(zstd_props.clone()),
        )
        .unwrap();
        dw.write(&dup_batch).unwrap();
        dw.close().unwrap();
        let dup_table = MonthlyPartitionedTableManifest {
            row_count: 2,
            partitions: vec![crate::MonthPartition {
                year: 2024,
                month: 6,
                path: "data/minute_bar/dup.parquet".into(),
                row_count: 2,
                byte_size: 1,
                sha256: "a".into(),
            }],
            latest_trade_date: Some(d1.to_string()),
        };
        assert!(
            validate_minute_bar_snapshot(
                store.root(),
                &dup_table,
                None,
                d3,
                VerifyOptions {
                    allow_coverage_lag: true,
                },
            )
            .is_err()
        );
        // Non-trading date inside valid partition rejected when calendar ref provided.
        let noncal_path = store.root().join("data/minute_bar/noncal.parquet");
        let noncal_rows = vec![bar(
            "600000.SH",
            (2024, 6, 8),
            931,
            1,
            "10",
            "10",
            "10",
            "10",
            1,
            "10",
        )];
        write_minute_bar_parquet(&noncal_path, &noncal_rows).unwrap();
        let noncal_table = MonthlyPartitionedTableManifest {
            row_count: 1,
            partitions: vec![crate::MonthPartition {
                year: 2024,
                month: 6,
                path: "data/minute_bar/noncal.parquet".into(),
                row_count: 1,
                byte_size: 1,
                sha256: "a".into(),
            }],
            latest_trade_date: Some("2024-06-08".into()),
        };
        assert!(
            validate_minute_bar_snapshot(
                store.root(),
                &noncal_table,
                Some((&cal, &refs)),
                d3,
                VerifyOptions {
                    allow_coverage_lag: true,
                },
            )
            .is_err()
        );
        // Missing trading day when latest == last_cal rejected.
        let missing_day_cal =
            TradingCalendar::new(vec![qsuite_core::CALENDAR_START_DATE, d1, d2, d3]).unwrap();
        let gap_rows = vec![
            bar(
                "600000.SH",
                (2024, 6, 3),
                931,
                1,
                "10",
                "10",
                "10",
                "10",
                1,
                "10",
            ),
            bar(
                "600000.SH",
                (2024, 6, 5),
                931,
                1,
                "10",
                "10",
                "10",
                "10",
                1,
                "10",
            ),
        ];
        let gap_path = store.root().join("data/minute_bar/gap.parquet");
        write_minute_bar_parquet(&gap_path, &gap_rows).unwrap();
        let gap_table = MonthlyPartitionedTableManifest {
            row_count: 2,
            partitions: vec![crate::MonthPartition {
                year: 2024,
                month: 6,
                path: "data/minute_bar/gap.parquet".into(),
                row_count: 2,
                byte_size: 1,
                sha256: "a".into(),
            }],
            latest_trade_date: Some(d3.to_string()),
        };
        assert!(
            validate_minute_bar_snapshot(
                store.root(),
                &gap_table,
                Some((&missing_day_cal, &refs)),
                d3,
                VerifyOptions {
                    allow_coverage_lag: false,
                },
            )
            .is_err()
        );

        // Inconsistent bar_mins (1 then 5) in raw ZSTD parquet rejected by streaming validator.
        let mixed_path = store.root().join("data/minute_bar/mixed_mins.parquet");
        let mixed_batch = rows_to_batch(
            Arc::new(minute_bar_schema()),
            &[
                bar(
                    "600000.SH",
                    (2024, 6, 3),
                    931,
                    1,
                    "10",
                    "10",
                    "10",
                    "10",
                    1,
                    "10",
                ),
                bar(
                    "600000.SH",
                    (2024, 6, 3),
                    935,
                    5,
                    "10",
                    "10",
                    "10",
                    "10",
                    1,
                    "10",
                ),
            ],
        )
        .unwrap();
        let mut mw = ArrowWriter::try_new(
            File::create(&mixed_path).unwrap(),
            Arc::new(minute_bar_schema()),
            Some(zstd_props),
        )
        .unwrap();
        mw.write(&mixed_batch).unwrap();
        mw.close().unwrap();
        let mixed_table = MonthlyPartitionedTableManifest {
            row_count: 2,
            partitions: vec![crate::MonthPartition {
                year: 2024,
                month: 6,
                path: "data/minute_bar/mixed_mins.parquet".into(),
                row_count: 2,
                byte_size: 1,
                sha256: "a".into(),
            }],
            latest_trade_date: Some(d1.to_string()),
        };
        let mixed_err = validate_minute_bar_snapshot(
            store.root(),
            &mixed_table,
            None,
            d3,
            VerifyOptions {
                allow_coverage_lag: true,
            },
        )
        .unwrap_err();
        assert!(mixed_err.to_string().contains("inconsistent bar_mins"));

        // Publish intraday_agg_daily row and verify via verify_all_report_with_options & validate_retained_tushare.
        let mut agg_session = store.begin_publish().unwrap();
        let mut agg_mf = store.read_manifest().unwrap();
        let agg_row = qsuite_core::IntradayAggDaily {
            security_id: "600000.SH".parse().unwrap(),
            trade_date: d1,
            source_bar_mins: 1,
            valid_bars: 240,
            id_ret_first30m: Some(0.01),
            id_ret_last30m: None,
            id_vol_share_first30m: Some(0.2),
            id_vol_share_last30m: None,
            id_vol: Some(0.02),
            id_skew: None,
            id_kurt: None,
            id_down_vol_share: Some(0.4),
            id_corr_close_vol: None,
            id_corr_ret_vol: None,
            id_corr_ret_vol_lag1: None,
            id_smart_vwap_ratio: None,
            id_smart_q_vwap_ratio: None,
            id_up_vol_share: Some(0.5),
            id_amihud: None,
            id_path_efficiency: Some(0.6),
        };
        let agg_rows = std::collections::BTreeMap::from([(2024, vec![agg_row])]);
        crate::DataStore::stage_intraday_agg_daily(
            &mut agg_session,
            &mut agg_mf,
            &cal,
            &[stock("600000.SH")],
            &agg_rows,
        )
        .unwrap();
        let agg_mf = agg_session.commit(agg_mf).unwrap();
        let full_report = store
            .verify_all_report_with_options(VerifyOptions {
                allow_coverage_lag: true,
            })
            .unwrap();
        assert!(
            full_report
                .issues
                .iter()
                .all(|i| i.table != "intraday_agg_daily" && i.table != MINUTE_BAR_TABLE_STEM)
        );
        store
            .validate_retained_tushare(&agg_mf, &cal, &[stock("600000.SH")])
            .unwrap();

        // Missing-table errors on an empty initialized store cover verify.rs & store.rs guards.
        let empty = crate::DataStore::new(dir.path().join("empty"));
        empty.ensure_layout().unwrap();
        empty.publish_trading_calendar(&cal).unwrap();
        empty.publish_security_info(&[stock("600000.SH")]).unwrap();
        assert!(
            empty
                .verify_minute_bar(VerifyOptions {
                    allow_coverage_lag: true,
                })
                .is_err()
        );
        assert!(
            empty
                .verify_intraday_agg_daily(VerifyOptions {
                    allow_coverage_lag: true,
                })
                .is_err()
        );
        assert!(
            empty
                .visit_minute_bar_range(d1, d2, None, |_| Ok(()))
                .is_err()
        );
        assert!(
            empty
                .visit_minute_bar_days_in_year(2024, |_, _, _| Ok(()))
                .is_err()
        );
    }
}
