use crate::{
    StoreError,
    security_info::{column, parquet_writer, read_rows, write_columns},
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
    read_rows(
        path,
        daily_bar_schema(),
        |batch, rows| {
            let security_id = column::<StringArray>(batch, "security_id")?;
            let trade_date = column::<Date32Array>(batch, "trade_date")?;
            let pre_close = column::<Decimal64Array>(batch, "pre_close")?;
            let open = column::<Decimal64Array>(batch, "open")?;
            let high = column::<Decimal64Array>(batch, "high")?;
            let low = column::<Decimal64Array>(batch, "low")?;
            let close = column::<Decimal64Array>(batch, "close")?;
            let volume = column::<Int64Array>(batch, "volume")?;
            let amount = column::<Decimal64Array>(batch, "amount")?;
            let trade_status = column::<StringArray>(batch, "trade_status")?;
            let risk_status = column::<StringArray>(batch, "risk_status")?;
            let has_price_limit = column::<BooleanArray>(batch, "has_price_limit")?;
            let limit_up = column::<Decimal64Array>(batch, "limit_up")?;
            let limit_down = column::<Decimal64Array>(batch, "limit_down")?;
            for i in 0..batch.num_rows() {
                rows.push(DailyBar {
                    security_id: security_id.value(i).parse()?,
                    trade_date: TradeDate::from_days_since_epoch(trade_date.value(i))?,
                    pre_close: from_scaled_i64(pre_close.value(i), 4)?,
                    open: from_scaled_i64(open.value(i), 4)?,
                    high: from_scaled_i64(high.value(i), 4)?,
                    low: from_scaled_i64(low.value(i), 4)?,
                    close: from_scaled_i64(close.value(i), 4)?,
                    volume: volume.value(i),
                    amount: from_scaled_i64(amount.value(i), 4)?,
                    trade_status: trade_status.value(i).parse()?,
                    risk_status: risk_status.value(i).parse()?,
                    has_price_limit: has_price_limit.value(i),
                    limit_up: from_scaled_i64(limit_up.value(i), 4)?,
                    limit_down: from_scaled_i64(limit_down.value(i), 4)?,
                });
            }
            Ok(())
        },
        validate,
    )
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
    writer.into_inner()?.sync_all()?;
    Ok(())
}
