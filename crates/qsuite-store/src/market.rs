use crate::{
    StoreError,
    security_info::{column, parquet_writer, read_rows, scan_parquet_batches, write_columns},
};
use arrow_array::{
    ArrayRef, BooleanArray, Date32Array, Decimal64Array, Int64Array, RecordBatch, StringArray,
};
use arrow_schema::{DataType::*, Field, Schema};
use qsuite_core::*;
use std::{collections::HashMap, path::Path, sync::Arc};

pub const CORPORATE_ACTION_TABLE_STEM: &str = "corporate_action";
pub const DAILY_BAR_TABLE_STEM: &str = "daily_bar";
fn invariant(message: impl Into<String>) -> StoreError {
    StoreError::InvariantViolation(message.into())
}

fn check_keys<K: Ord>(keys: impl Iterator<Item = K>) -> Result<(), StoreError> {
    if !keys.is_sorted_by(|a, b| a < b) {
        return Err(invariant("duplicate or unordered market primary key"));
    }
    Ok(())
}
pub fn validate_corporate_action_table(rows: &[CorporateAction]) -> Result<(), StoreError> {
    check_keys(rows.iter().map(|r| (r.security_id, r.ex_date)))?;
    for row in rows {
        row.validate()?;
    }
    Ok(())
}
fn validate_daily_bar_table(rows: &[DailyBar]) -> Result<(), StoreError> {
    check_keys(rows.iter().map(|r| (r.security_id, r.trade_date)))?;
    for row in rows {
        row.validate()?;
    }
    Ok(())
}
pub fn validate_daily_bar_partition(year: i32, rows: &[DailyBar]) -> Result<(), StoreError> {
    if rows.iter().any(|r| r.trade_date.year() != year) {
        return Err(invariant(format!("daily bar outside partition {year}")));
    }
    validate_daily_bar_table(rows)
}
fn lookup<'a>(
    calendar: &'a TradingCalendar,
    securities: &'a [SecurityInfo],
) -> impl Fn(SecurityId, TradeDate) -> Result<&'a SecurityInfo, StoreError> {
    let refs: HashMap<_, _> = securities.iter().map(|s| (s.security_id, s)).collect();
    move |id, date| {
        refs.get(&id)
            .copied()
            .filter(|s| {
                s.security_type != SecurityType::Index
                    && date >= s.list_date
                    && s.delist_date.is_none_or(|end| date < end)
                    && calendar.contains(date)
            })
            .ok_or_else(|| invariant(format!("invalid market reference {id} {date}")))
    }
}
pub fn validate_corporate_actions_against_refs(
    rows: &[CorporateAction],
    calendar: &TradingCalendar,
    securities: &[SecurityInfo],
) -> Result<(), StoreError> {
    validate_corporate_action_table(rows)?;
    let lookup = lookup(calendar, securities);
    for r in rows {
        let sec = lookup(r.security_id, r.ex_date)?;
        r.validate_for_security_type(sec.security_type)?;
    }
    Ok(())
}
pub fn validate_daily_bars_against_refs(
    rows: &[DailyBar],
    calendar: &TradingCalendar,
    securities: &[SecurityInfo],
) -> Result<(), StoreError> {
    validate_daily_bar_table(rows)?;
    let lookup = lookup(calendar, securities);
    for r in rows {
        let sec = lookup(r.security_id, r.trade_date)?;
        let tick = sec
            .tick_size
            .filter(|v| *v > Decimal::ZERO)
            .ok_or_else(|| invariant("missing tick size"))?;
        validate_tick_alignment(r, tick)?;
    }
    Ok(())
}

pub(crate) fn validate_tick_alignment(r: &DailyBar, tick: Decimal) -> Result<(), StoreError> {
    if [
        r.open,
        r.high,
        r.low,
        r.close,
        r.pre_close,
        r.limit_up,
        r.limit_down,
    ]
    .iter()
    .any(|p| !(*p % tick).is_zero())
    {
        return Err(invariant(format!(
            "off-tick price for {} {}",
            r.security_id, r.trade_date
        )));
    }
    Ok(())
}

fn decimal_column(
    values: impl Iterator<Item = Decimal>,
    scale: u32,
) -> Result<ArrayRef, StoreError> {
    let raw = values
        .map(|v| to_scaled_i64(v, scale))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Arc::new(
        Decimal64Array::from(raw).with_precision_and_scale(18, scale as i8)?,
    ))
}
fn corporate_action_schema() -> Schema {
    Schema::new(vec![
        Field::new("security_id", Utf8, false),
        Field::new("ex_date", Date32, false),
        Field::new("action_kind", Utf8, false),
        Field::new("cash_dividend_per_unit", Decimal64(18, 8), false),
        Field::new("share_multiplier", Decimal64(18, 8), false),
        Field::new("rights_ratio", Decimal64(18, 8), false),
        Field::new("rights_price", Decimal64(18, 4), false),
        Field::new("cum_adj_factor", Decimal64(18, 10), false),
    ])
}
fn corporate_action_columns(rows: &[CorporateAction]) -> Result<Vec<ArrayRef>, StoreError> {
    Ok(vec![
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.security_id.to_string()),
        )),
        Arc::new(Date32Array::from_iter_values(
            rows.iter().map(|r| r.ex_date.days_since_epoch()),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.action_kind.as_parquet_str()),
        )),
        decimal_column(rows.iter().map(|r| r.cash_dividend_per_unit), 8)?,
        decimal_column(rows.iter().map(|r| r.share_multiplier), 8)?,
        decimal_column(rows.iter().map(|r| r.rights_ratio), 8)?,
        decimal_column(rows.iter().map(|r| r.rights_price), 4)?,
        decimal_column(rows.iter().map(|r| r.cum_adj_factor), 10)?,
    ])
}
pub fn read_corporate_action_parquet(path: &Path) -> Result<Vec<CorporateAction>, StoreError> {
    read_rows(
        path,
        corporate_action_schema(),
        |batch, rows| {
            let security_id = column::<StringArray>(batch, "security_id")?;
            let ex_date = column::<Date32Array>(batch, "ex_date")?;
            let action_kind = column::<StringArray>(batch, "action_kind")?;
            let cash_dividend_per_unit = column::<Decimal64Array>(batch, "cash_dividend_per_unit")?;
            let share_multiplier = column::<Decimal64Array>(batch, "share_multiplier")?;
            let rights_ratio = column::<Decimal64Array>(batch, "rights_ratio")?;
            let rights_price = column::<Decimal64Array>(batch, "rights_price")?;
            let cum_adj_factor = column::<Decimal64Array>(batch, "cum_adj_factor")?;
            for i in 0..batch.num_rows() {
                rows.push(CorporateAction {
                    security_id: security_id.value(i).parse()?,
                    ex_date: TradeDate::from_days_since_epoch(ex_date.value(i))?,
                    action_kind: action_kind.value(i).parse()?,
                    cash_dividend_per_unit: from_scaled_i64(cash_dividend_per_unit.value(i), 8)?,
                    share_multiplier: from_scaled_i64(share_multiplier.value(i), 8)?,
                    rights_ratio: from_scaled_i64(rights_ratio.value(i), 8)?,
                    rights_price: from_scaled_i64(rights_price.value(i), 4)?,
                    cum_adj_factor: from_scaled_i64(cum_adj_factor.value(i), 10)?,
                });
            }
            Ok(())
        },
        validate_corporate_action_table,
    )
}
pub struct RawDailyBarBatch<'a> {
    pub security_id: &'a StringArray,
    pub trade_date: &'a Date32Array,
    pub pre_close: &'a Decimal64Array,
    pub open: &'a Decimal64Array,
    pub high: &'a Decimal64Array,
    pub low: &'a Decimal64Array,
    pub close: &'a Decimal64Array,
    pub volume: &'a Int64Array,
    pub amount: &'a Decimal64Array,
    pub trade_status: &'a StringArray,
    pub risk_status: &'a StringArray,
    pub has_price_limit: &'a BooleanArray,
    pub limit_up: &'a Decimal64Array,
    pub limit_down: &'a Decimal64Array,
    pub num_rows: usize,
}

impl RawDailyBarBatch<'_> {
    #[inline]
    pub fn num_rows(&self) -> usize {
        self.num_rows
    }

    #[inline]
    pub fn security_id(&self, row: usize) -> &str {
        self.security_id.value(row)
    }

    #[inline]
    pub fn trade_date_days(&self, row: usize) -> i32 {
        self.trade_date.value(row)
    }

    #[inline]
    pub fn pre_close_scaled(&self, row: usize) -> i64 {
        self.pre_close.value(row)
    }

    #[inline]
    pub fn open_scaled(&self, row: usize) -> i64 {
        self.open.value(row)
    }

    #[inline]
    pub fn high_scaled(&self, row: usize) -> i64 {
        self.high.value(row)
    }

    #[inline]
    pub fn low_scaled(&self, row: usize) -> i64 {
        self.low.value(row)
    }

    #[inline]
    pub fn close_scaled(&self, row: usize) -> i64 {
        self.close.value(row)
    }

    #[inline]
    pub fn volume(&self, row: usize) -> i64 {
        self.volume.value(row)
    }

    #[inline]
    pub fn amount_scaled(&self, row: usize) -> i64 {
        self.amount.value(row)
    }

    #[inline]
    pub fn trade_status(&self, row: usize) -> &str {
        self.trade_status.value(row)
    }

    #[inline]
    pub fn risk_status(&self, row: usize) -> &str {
        self.risk_status.value(row)
    }

    #[inline]
    pub fn has_price_limit(&self, row: usize) -> bool {
        self.has_price_limit.value(row)
    }

    #[inline]
    pub fn limit_up_scaled(&self, row: usize) -> i64 {
        self.limit_up.value(row)
    }

    #[inline]
    pub fn limit_down_scaled(&self, row: usize) -> i64 {
        self.limit_down.value(row)
    }
}

pub(crate) fn scan_daily_bar_parquet(
    path: &Path,
    mut on_batch: impl FnMut(RawDailyBarBatch<'_>) -> Result<(), StoreError>,
) -> Result<u64, StoreError> {
    scan_parquet_batches(path, &[daily_bar_schema()], |batch| {
        on_batch(RawDailyBarBatch {
            security_id: column(batch, "security_id")?,
            trade_date: column(batch, "trade_date")?,
            pre_close: column(batch, "pre_close")?,
            open: column(batch, "open")?,
            high: column(batch, "high")?,
            low: column(batch, "low")?,
            close: column(batch, "close")?,
            volume: column(batch, "volume")?,
            amount: column(batch, "amount")?,
            trade_status: column(batch, "trade_status")?,
            risk_status: column(batch, "risk_status")?,
            has_price_limit: column(batch, "has_price_limit")?,
            limit_up: column(batch, "limit_up")?,
            limit_down: column(batch, "limit_down")?,
            num_rows: batch.num_rows(),
        })
    })
}

fn daily_bar_schema() -> Schema {
    Schema::new(vec![
        Field::new("security_id", Utf8, false),
        Field::new("trade_date", Date32, false),
        Field::new("pre_close", Decimal64(18, 4), false),
        Field::new("open", Decimal64(18, 4), false),
        Field::new("high", Decimal64(18, 4), false),
        Field::new("low", Decimal64(18, 4), false),
        Field::new("close", Decimal64(18, 4), false),
        Field::new("volume", Int64, false),
        Field::new("amount", Decimal64(18, 4), false),
        Field::new("trade_status", Utf8, false),
        Field::new("risk_status", Utf8, false),
        Field::new("has_price_limit", Boolean, false),
        Field::new("limit_up", Decimal64(18, 4), false),
        Field::new("limit_down", Decimal64(18, 4), false),
    ])
}
fn daily_bar_columns(rows: &[DailyBar]) -> Result<Vec<ArrayRef>, StoreError> {
    Ok(vec![
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.security_id.to_string()),
        )),
        Arc::new(Date32Array::from_iter_values(
            rows.iter().map(|r| r.trade_date.days_since_epoch()),
        )),
        decimal_column(rows.iter().map(|r| r.pre_close), 4)?,
        decimal_column(rows.iter().map(|r| r.open), 4)?,
        decimal_column(rows.iter().map(|r| r.high), 4)?,
        decimal_column(rows.iter().map(|r| r.low), 4)?,
        decimal_column(rows.iter().map(|r| r.close), 4)?,
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.volume))),
        decimal_column(rows.iter().map(|r| r.amount), 4)?,
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.trade_status.as_parquet_str()),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.risk_status.as_parquet_str()),
        )),
        Arc::new(BooleanArray::from(
            rows.iter().map(|r| r.has_price_limit).collect::<Vec<_>>(),
        )),
        decimal_column(rows.iter().map(|r| r.limit_up), 4)?,
        decimal_column(rows.iter().map(|r| r.limit_down), 4)?,
    ])
}
pub fn read_daily_bar_parquet(path: &Path) -> Result<Vec<DailyBar>, StoreError> {
    read_daily_bar_rows(path, validate_daily_bar_table)
}

pub(crate) fn read_bar_partition(path: &Path, year: i32) -> Result<Vec<DailyBar>, StoreError> {
    read_daily_bar_rows(path, |rows| validate_daily_bar_partition(year, rows))
}

fn read_daily_bar_rows(
    path: &Path,
    validate: impl Fn(&[DailyBar]) -> Result<(), StoreError>,
) -> Result<Vec<DailyBar>, StoreError> {
    let mut rows = Vec::new();
    scan_daily_bar_parquet(path, |batch| {
        for i in 0..batch.num_rows() {
            rows.push(DailyBar {
                security_id: batch.security_id(i).parse()?,
                trade_date: TradeDate::from_days_since_epoch(batch.trade_date_days(i))?,
                pre_close: from_scaled_i64(batch.pre_close_scaled(i), 4)?,
                open: from_scaled_i64(batch.open_scaled(i), 4)?,
                high: from_scaled_i64(batch.high_scaled(i), 4)?,
                low: from_scaled_i64(batch.low_scaled(i), 4)?,
                close: from_scaled_i64(batch.close_scaled(i), 4)?,
                volume: batch.volume(i),
                amount: from_scaled_i64(batch.amount_scaled(i), 4)?,
                trade_status: batch.trade_status(i).parse()?,
                risk_status: batch.risk_status(i).parse()?,
                has_price_limit: batch.has_price_limit(i),
                limit_up: from_scaled_i64(batch.limit_up_scaled(i), 4)?,
                limit_down: from_scaled_i64(batch.limit_down_scaled(i), 4)?,
            });
        }
        Ok(())
    })?;
    validate(&rows)?;
    Ok(rows)
}
pub fn write_corporate_action_parquet(
    path: &Path,
    rows: &[CorporateAction],
) -> Result<(), StoreError> {
    validate_corporate_action_table(rows)?;
    write_columns(
        path,
        corporate_action_schema(),
        corporate_action_columns(rows)?,
    )
}
pub fn write_daily_bar_parquet(
    path: &Path,
    year: i32,
    rows: &[DailyBar],
) -> Result<(), StoreError> {
    validate_daily_bar_partition(year, rows)?;
    let schema = Arc::new(daily_bar_schema());
    let mut writer = parquet_writer(path, schema.clone())?;
    for chunk in rows.chunks(65_536) {
        writer.write(&RecordBatch::try_new(
            schema.clone(),
            daily_bar_columns(chunk)?,
        )?)?;
    }
    let file = writer.into_inner()?;
    qsuite_storage::fs::sync_file_for_path(&file, path)?;
    Ok(())
}
