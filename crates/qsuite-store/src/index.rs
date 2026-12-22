use crate::StoreError::{self, InvariantViolation};
use crate::security_info::{COL_SECURITY_ID, column, optional, read_rows, write_columns};
use arrow_array::{ArrayRef, Date32Array, Decimal64Array, Int64Array, StringArray};
use arrow_schema::{DataType::*, Field, Schema};
use qsuite_core::*;
use std::{collections::HashMap, path::Path, sync::Arc};

pub const INDEX_DAILY_BAR_TABLE_STEM: &str = "index_daily_bar";
pub const INDEX_CONSTITUENT_TABLE_STEM: &str = "index_constituent";
pub const COL_INDEX_ID: &str = "index_id";
pub const COL_TRADE_DATE: &str = "trade_date";
pub const COL_PRE_CLOSE: &str = "pre_close";
pub const COL_OPEN: &str = "open";
pub const COL_HIGH: &str = "high";
pub const COL_LOW: &str = "low";
pub const COL_CLOSE: &str = "close";
pub const COL_VOLUME: &str = "volume";
pub const COL_AMOUNT: &str = "amount";
pub const COL_IN_DATE: &str = "in_date";
pub const COL_OUT_DATE: &str = "out_date";

const PRECISION: u8 = DECIMAL_PRECISION as u8;
const SCALE: i8 = PRICE_SCALE as i8;
const PRICES: [&str; 5] = [COL_PRE_CLOSE, COL_OPEN, COL_HIGH, COL_LOW, COL_CLOSE];

fn bar_schema() -> Schema {
    let decimal = |name| Field::new(name, Decimal64(PRECISION, SCALE), false);
    let mut fields = vec![
        Field::new(COL_INDEX_ID, Utf8, false),
        Field::new(COL_TRADE_DATE, Date32, false),
    ];
    fields.extend(PRICES.map(decimal));
    fields.push(Field::new(COL_VOLUME, Int64, false));
    fields.push(decimal(COL_AMOUNT));
    Schema::new(fields)
}

fn constituent_schema() -> Schema {
    Schema::new(vec![
        Field::new(COL_INDEX_ID, Utf8, false),
        Field::new(COL_SECURITY_ID, Utf8, false),
        Field::new(COL_IN_DATE, Date32, false),
        Field::new(COL_OUT_DATE, Date32, true),
    ])
}

fn check_keys<T, K: Ord>(rows: &[T], key: impl Fn(&T) -> K) -> Result<(), StoreError> {
    if rows.is_empty() || !rows.iter().map(key).is_sorted_by(|a, b| a < b) {
        return Err(InvariantViolation(
            "expected nonempty, strictly ordered index table".into(),
        ));
    }
    Ok(())
}

pub fn validate_index_daily_bar_table(rows: &[IndexDailyBar]) -> Result<(), StoreError> {
    check_keys(rows, |r| (r.index_id, r.trade_date))?;
    for row in rows {
        row.validate()?;
    }
    Ok(())
}

pub fn validate_index_constituent_table(rows: &[IndexConstituent]) -> Result<(), StoreError> {
    check_keys(rows, |r| (r.index_id, r.security_id, r.in_date))?;
    for row in rows {
        row.validate()?;
    }
    for (prev, next) in rows.iter().zip(rows.iter().skip(1)) {
        if prev.index_id == next.index_id
            && prev.security_id == next.security_id
            && prev.out_date.is_none_or(|d| d > next.in_date)
        {
            return Err(InvariantViolation(
                "overlapping constituent intervals".into(),
            ));
        }
    }
    Ok(())
}

fn security_lookup<'a>(
    securities: &'a [SecurityInfo],
) -> impl Fn(SecurityId, SecurityType) -> Result<&'a SecurityInfo, StoreError> {
    let by_id: HashMap<_, _> = securities.iter().map(|s| (s.security_id, s)).collect();
    move |id, kind| {
        by_id
            .get(&id)
            .copied()
            .filter(|s| s.security_type == kind)
            .ok_or_else(|| InvariantViolation(format!("expected {kind} security {id}")))
    }
}

pub fn validate_index_daily_bars_against_refs(
    rows: &[IndexDailyBar],
    calendar: &TradingCalendar,
    securities: &[SecurityInfo],
) -> Result<(), StoreError> {
    validate_index_daily_bar_table(rows)?;
    let lookup = security_lookup(securities);
    for row in rows {
        let sec = lookup(row.index_id, SecurityType::Index)?;
        let date = row.trade_date;
        if !calendar.contains(date)
            || date < sec.list_date
            || sec.delist_date.is_some_and(|d| date >= d)
        {
            return Err(InvariantViolation(format!(
                "invalid trade date {date} for {}",
                row.index_id
            )));
        }
    }
    Ok(())
}

pub fn validate_index_constituents_against_refs(
    rows: &[IndexConstituent],
    calendar: &TradingCalendar,
    securities: &[SecurityInfo],
) -> Result<(), StoreError> {
    validate_index_constituent_table(rows)?;
    let lookup = security_lookup(securities);
    for row in rows {
        lookup(row.index_id, SecurityType::Index)?;
        let sec = lookup(row.security_id, SecurityType::Stock)?;
        if !calendar.contains(row.in_date)
            || row
                .out_date
                .is_some_and(|d| !calendar.contains(d) && sec.delist_date != Some(d))
        {
            return Err(InvariantViolation(format!(
                "invalid membership dates for {}",
                row.security_id
            )));
        }
    }
    Ok(())
}

fn ids(values: impl Iterator<Item = SecurityId>) -> ArrayRef {
    Arc::new(StringArray::from_iter_values(
        values.map(|id| id.to_string()),
    ))
}
fn dates(values: impl Iterator<Item = TradeDate>) -> ArrayRef {
    Arc::new(Date32Array::from_iter_values(
        values.map(TradeDate::days_since_epoch),
    ))
}

pub fn write_index_daily_bar_parquet(
    path: &Path,
    rows: &[IndexDailyBar],
) -> Result<(), StoreError> {
    validate_index_daily_bar_table(rows)?;
    let decimal = |field: fn(&IndexDailyBar) -> Decimal| -> Result<ArrayRef, StoreError> {
        let raw = rows
            .iter()
            .map(|r| to_scaled_i64(field(r), PRICE_SCALE))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Arc::new(
            Decimal64Array::from(raw).with_precision_and_scale(PRECISION, SCALE)?,
        ))
    };
    let columns = vec![
        ids(rows.iter().map(|r| r.index_id)),
        dates(rows.iter().map(|r| r.trade_date)),
        decimal(|r| r.pre_close)?,
        decimal(|r| r.open)?,
        decimal(|r| r.high)?,
        decimal(|r| r.low)?,
        decimal(|r| r.close)?,
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.volume))),
        decimal(|r| r.amount)?,
    ];
    write_columns(path, bar_schema(), columns)
}

pub fn read_index_daily_bar_parquet(path: &Path) -> Result<Vec<IndexDailyBar>, StoreError> {
    read_rows(
        path,
        bar_schema(),
        |batch, rows| {
            let ids = column::<StringArray>(batch, COL_INDEX_ID)?;
            let dates = column::<Date32Array>(batch, COL_TRADE_DATE)?;
            let volumes = column::<Int64Array>(batch, COL_VOLUME)?;
            let decimals = |name| column::<Decimal64Array>(batch, name);
            let pre_close = decimals(COL_PRE_CLOSE)?;
            let open = decimals(COL_OPEN)?;
            let high = decimals(COL_HIGH)?;
            let low = decimals(COL_LOW)?;
            let close = decimals(COL_CLOSE)?;
            let amounts = decimals(COL_AMOUNT)?;
            for i in 0..batch.num_rows() {
                let value = |a: &Decimal64Array| from_scaled_i64(a.value(i), PRICE_SCALE);
                rows.push(IndexDailyBar {
                    index_id: ids.value(i).parse()?,
                    trade_date: TradeDate::from_days_since_epoch(dates.value(i))?,
                    pre_close: value(pre_close)?,
                    open: value(open)?,
                    high: value(high)?,
                    low: value(low)?,
                    close: value(close)?,
                    volume: volumes.value(i),
                    amount: value(amounts)?,
                });
            }
            Ok(())
        },
        validate_index_daily_bar_table,
    )
}

pub fn write_index_constituent_parquet(
    path: &Path,
    rows: &[IndexConstituent],
) -> Result<(), StoreError> {
    validate_index_constituent_table(rows)?;
    let out = rows
        .iter()
        .map(|r| r.out_date.map(TradeDate::days_since_epoch));
    let columns = vec![
        ids(rows.iter().map(|r| r.index_id)),
        ids(rows.iter().map(|r| r.security_id)),
        dates(rows.iter().map(|r| r.in_date)),
        Arc::new(Date32Array::from_iter(out)),
    ];
    write_columns(path, constituent_schema(), columns)
}

pub fn read_index_constituent_parquet(path: &Path) -> Result<Vec<IndexConstituent>, StoreError> {
    read_rows(
        path,
        constituent_schema(),
        |batch, rows| {
            let indices = column::<StringArray>(batch, COL_INDEX_ID)?;
            let stocks = column::<StringArray>(batch, COL_SECURITY_ID)?;
            let starts = column::<Date32Array>(batch, COL_IN_DATE)?;
            let ends = column::<Date32Array>(batch, COL_OUT_DATE)?;
            for i in 0..batch.num_rows() {
                rows.push(IndexConstituent {
                    index_id: indices.value(i).parse()?,
                    security_id: stocks.value(i).parse()?,
                    in_date: TradeDate::from_days_since_epoch(starts.value(i))?,
                    out_date: optional(ends, i)
                        .map(TradeDate::from_days_since_epoch)
                        .transpose()?,
                });
            }
            Ok(())
        },
        validate_index_constituent_table,
    )
}

fn dec_to_f64(d: Decimal) -> f64 {
    d.to_string().parse::<f64>().unwrap_or(f64::NAN)
}

fn pct_chg_decimal(close: Decimal, pre_close: Decimal) -> f64 {
    if pre_close > Decimal::ZERO {
        dec_to_f64((close - pre_close) / pre_close)
    } else {
        f64::NAN
    }
}

/// Encodes `IndexDailyBar` rows into a Zstd-compressed Parquet export buffer (10 columns).
pub fn encode_index_daily_bar_export_parquet(
    rows: &[IndexDailyBar],
) -> Result<Vec<u8>, StoreError> {
    use arrow_array::Float64Array;
    use parquet::{
        arrow::ArrowWriter,
        basic::{Compression, ZstdLevel},
        file::properties::WriterProperties,
    };

    let schema = Arc::new(Schema::new(vec![
        Field::new(COL_INDEX_ID, Utf8, false),
        Field::new(COL_TRADE_DATE, Date32, false),
        Field::new(COL_PRE_CLOSE, Float64, false),
        Field::new(COL_OPEN, Float64, false),
        Field::new(COL_HIGH, Float64, false),
        Field::new(COL_LOW, Float64, false),
        Field::new(COL_CLOSE, Float64, false),
        Field::new("pct_chg", Float64, false),
        Field::new(COL_VOLUME, Int64, false),
        Field::new(COL_AMOUNT, Float64, false),
    ]));
    let pct_chg = |r: &IndexDailyBar| pct_chg_decimal(r.close, r.pre_close);
    let batch = arrow_array::RecordBatch::try_new(
        schema.clone(),
        vec![
            ids(rows.iter().map(|r| r.index_id)),
            dates(rows.iter().map(|r| r.trade_date)),
            Arc::new(Float64Array::from_iter_values(
                rows.iter().map(|r| dec_to_f64(r.pre_close)),
            )),
            Arc::new(Float64Array::from_iter_values(
                rows.iter().map(|r| dec_to_f64(r.open)),
            )),
            Arc::new(Float64Array::from_iter_values(
                rows.iter().map(|r| dec_to_f64(r.high)),
            )),
            Arc::new(Float64Array::from_iter_values(
                rows.iter().map(|r| dec_to_f64(r.low)),
            )),
            Arc::new(Float64Array::from_iter_values(
                rows.iter().map(|r| dec_to_f64(r.close)),
            )),
            Arc::new(Float64Array::from_iter_values(rows.iter().map(pct_chg))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.volume))),
            Arc::new(Float64Array::from_iter_values(
                rows.iter().map(|r| dec_to_f64(r.amount)),
            )),
        ],
    )?;
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .build();
    let mut out = Vec::new();
    {
        let mut writer = ArrowWriter::try_new(&mut out, schema, Some(props))?;
        writer.write(&batch)?;
        writer.close()?;
    }
    Ok(out)
}

/// Encodes `IndexDailyBar` rows into a UTF-8 CSV export buffer (10 columns).
pub fn encode_index_daily_bar_export_csv(rows: &[IndexDailyBar]) -> Result<Vec<u8>, StoreError> {
    use std::fmt::Write as _;

    let mut out = String::with_capacity(rows.len().saturating_mul(88).saturating_add(80));
    out.push_str("index_id,trade_date,pre_close,open,high,low,close,pct_chg,volume,amount\n");
    for r in rows {
        let pct = pct_chg_decimal(r.close, r.pre_close);
        let _ = writeln!(
            out,
            "{},{},{},{},{},{},{},{},{},{}",
            r.index_id,
            r.trade_date,
            dec_to_f64(r.pre_close),
            dec_to_f64(r.open),
            dec_to_f64(r.high),
            dec_to_f64(r.low),
            dec_to_f64(r.close),
            pct,
            r.volume,
            dec_to_f64(r.amount),
        );
    }
    Ok(out.into_bytes())
}

#[cfg(test)]
mod export_tests {
    use super::*;
    use arrow_array::Float64Array;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    #[test]
    fn encodes_csi_index_daily_bars_to_parquet_and_csv() {
        let rows = vec![IndexDailyBar {
            index_id: "H00300.CSI".parse().unwrap(),
            trade_date: "2024-12-31".parse().unwrap(),
            pre_close: Decimal::from(5000),
            open: Decimal::from(5050),
            high: Decimal::from(5050),
            low: Decimal::from(5050),
            close: Decimal::from(5050),
            volume: 123456,
            amount: Decimal::from(789000),
        }];
        let pq = encode_index_daily_bar_export_parquet(&rows).unwrap();
        let mut tmp = tempfile::tempfile().unwrap();
        std::io::Write::write_all(&mut tmp, &pq).unwrap();
        std::io::Seek::seek(&mut tmp, std::io::SeekFrom::Start(0)).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(tmp)
            .unwrap()
            .build()
            .unwrap();
        let batches: Vec<_> = reader.map(Result::unwrap).collect();
        assert_eq!(batches[0].num_columns(), 10);
        assert_eq!(batches[0].num_rows(), 1);
        let ids = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let pct = batches[0]
            .column(7)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!(ids.value(0), "H00300.CSI");
        assert!((pct.value(0) - 0.01).abs() < 1e-12);

        let csv = String::from_utf8(encode_index_daily_bar_export_csv(&rows).unwrap()).unwrap();
        let lines: Vec<_> = csv.lines().collect();
        assert_eq!(
            lines[0],
            "index_id,trade_date,pre_close,open,high,low,close,pct_chg,volume,amount"
        );
        assert!(lines[1].starts_with("H00300.CSI,2024-12-31,5000,5050,5050,5050,5050,0.01,"));
    }
}
