//! Parquet storage, validation, and cross-table invariants for CFFEX financial futures tables.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;
use std::sync::Arc;

use arrow_array::{ArrayRef, Date32Array, Decimal128Array, Int32Array, Int64Array, StringArray};
use arrow_schema::{DataType, Field, Schema};
use qsuite_core::{
    Decimal, FutureContract, FutureContractId, FutureDailyBar, FutureDominant, FutureProduct,
    PRICE_SCALE, TradeDate, TradingCalendar, round_half_up,
};

use crate::security_info::{column, optional, read_rows, read_rows_with_schemas, write_columns};
use crate::{ManifestTables, StoreError, VerifyOptions, VerifyReport};

pub const FUTURE_CONTRACT_TABLE_STEM: &str = "future_contract";
pub const FUTURE_DAILY_BAR_TABLE_STEM: &str = "future_daily_bar";
pub const FUTURE_DAILY_BAR_DIR: &str = "data/future_daily_bar";
pub const FUTURE_DOMINANT_TABLE_STEM: &str = "future_dominant";

const PRICE_PRECISION: u8 = 18;
const AMOUNT_PRECISION: u8 = 20;

fn invariant(msg: impl Into<String>) -> StoreError {
    StoreError::InvariantViolation(msg.into())
}

fn decimal_to_i128(value: Decimal, scale: u32, precision: u8) -> Result<i128, StoreError> {
    let mut rounded = round_half_up(value, scale)?;
    rounded.rescale(scale);
    let raw = rounded.mantissa();
    let max_abs = 10_i128
        .checked_pow(u32::from(precision))
        .ok_or_else(|| invariant("decimal precision overflow"))?
        - 1;
    if raw.abs() > max_abs {
        return Err(invariant(format!(
            "decimal {value} overflows Decimal128({precision}, {scale})"
        )));
    }
    Ok(raw)
}

fn i128_to_decimal(raw: i128, scale: u32) -> Decimal {
    Decimal::from_i128_with_scale(raw, scale)
}

fn check_strictly_sorted<K: Ord>(
    table: &str,
    keys: impl Iterator<Item = K>,
) -> Result<(), StoreError> {
    if !keys.is_sorted_by(|a, b| a < b) {
        return Err(invariant(format!(
            "unordered or duplicate {table} primary key"
        )));
    }
    Ok(())
}

// =============================================================================
// future_contract
// =============================================================================

fn future_contract_schema(nullable_underlying: bool) -> Schema {
    Schema::new(vec![
        Field::new("contract_id", DataType::Utf8, false),
        Field::new("product", DataType::Utf8, false),
        Field::new("underlying_index", DataType::Utf8, nullable_underlying),
        Field::new("name", DataType::Utf8, false),
        Field::new("multiplier", DataType::Int32, false),
        Field::new(
            "tick_size",
            DataType::Decimal128(PRICE_PRECISION, PRICE_SCALE as i8),
            false,
        ),
        Field::new("list_date", DataType::Date32, false),
        Field::new("delist_date", DataType::Date32, false),
        Field::new("last_delivery_date", DataType::Date32, false),
    ])
}

pub fn validate_future_contract_table(rows: &[FutureContract]) -> Result<(), StoreError> {
    check_strictly_sorted(
        FUTURE_CONTRACT_TABLE_STEM,
        rows.iter().map(|r| r.contract_id),
    )?;
    for row in rows {
        if row.contract_id.product() != row.product {
            return Err(invariant(format!(
                "future_contract {}: product {} mismatches contract_id",
                row.contract_id, row.product
            )));
        }
        if row.underlying_index != row.product.underlying_index() {
            return Err(invariant(format!(
                "future_contract {}: underlying_index {:?} mismatches product {}",
                row.contract_id, row.underlying_index, row.product
            )));
        }
        if row.name.trim().is_empty() {
            return Err(invariant(format!(
                "future_contract {}: name cannot be empty",
                row.contract_id
            )));
        }
        if row.multiplier <= 0 {
            return Err(invariant(format!(
                "future_contract {}: multiplier {} must be positive",
                row.contract_id, row.multiplier
            )));
        }
        if row.tick_size <= Decimal::ZERO {
            return Err(invariant(format!(
                "future_contract {}: tick_size {} must be positive",
                row.contract_id, row.tick_size
            )));
        }
        if row.list_date > row.delist_date || row.delist_date > row.last_delivery_date {
            return Err(invariant(format!(
                "future_contract {}: invalid date order list={} delist={} delivery={}",
                row.contract_id, row.list_date, row.delist_date, row.last_delivery_date
            )));
        }
    }
    Ok(())
}

pub fn write_future_contract_parquet(
    path: &Path,
    rows: &[FutureContract],
) -> Result<(), StoreError> {
    validate_future_contract_table(rows)?;
    let schema = future_contract_schema(true);
    let tick_values: Result<Vec<i128>, _> = rows
        .iter()
        .map(|r| decimal_to_i128(r.tick_size, PRICE_SCALE, PRICE_PRECISION))
        .collect();
    let tick_arr = Decimal128Array::from_iter_values(tick_values?)
        .with_precision_and_scale(PRICE_PRECISION, PRICE_SCALE as i8)?;
    let underlying_strings: Vec<Option<String>> = rows
        .iter()
        .map(|r| r.underlying_index.map(|u| u.to_string()))
        .collect();
    let cols: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.contract_id.to_string()),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.product.as_parquet_str()),
        )),
        Arc::new(StringArray::from_iter(
            underlying_strings.iter().map(Option::as_deref),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.name.as_str()),
        )),
        Arc::new(Int32Array::from_iter_values(
            rows.iter().map(|r| r.multiplier),
        )),
        Arc::new(tick_arr),
        Arc::new(Date32Array::from_iter_values(
            rows.iter().map(|r| r.list_date.days_since_epoch()),
        )),
        Arc::new(Date32Array::from_iter_values(
            rows.iter().map(|r| r.delist_date.days_since_epoch()),
        )),
        Arc::new(Date32Array::from_iter_values(
            rows.iter().map(|r| r.last_delivery_date.days_since_epoch()),
        )),
    ];
    write_columns(path, schema, cols)
}

pub fn read_future_contract_parquet(path: &Path) -> Result<Vec<FutureContract>, StoreError> {
    read_rows_with_schemas(
        path,
        &[future_contract_schema(true), future_contract_schema(false)],
        |batch, rows| {
            let contract_ids = column::<StringArray>(batch, "contract_id")?;
            let products = column::<StringArray>(batch, "product")?;
            let underlyings = column::<StringArray>(batch, "underlying_index")?;
            let names = column::<StringArray>(batch, "name")?;
            let multipliers = column::<Int32Array>(batch, "multiplier")?;
            let ticks = column::<Decimal128Array>(batch, "tick_size")?;
            let list_dates = column::<Date32Array>(batch, "list_date")?;
            let delist_dates = column::<Date32Array>(batch, "delist_date")?;
            let delivery_dates = column::<Date32Array>(batch, "last_delivery_date")?;
            rows.reserve(batch.num_rows());
            for i in 0..batch.num_rows() {
                rows.push(FutureContract {
                    contract_id: contract_ids.value(i).parse()?,
                    product: FutureProduct::from_parquet_str(products.value(i))?,
                    underlying_index: optional(underlyings, i).map(str::parse).transpose()?,
                    name: names.value(i).to_owned(),
                    multiplier: multipliers.value(i),
                    tick_size: i128_to_decimal(ticks.value(i), PRICE_SCALE),
                    list_date: TradeDate::from_days_since_epoch(list_dates.value(i))?,
                    delist_date: TradeDate::from_days_since_epoch(delist_dates.value(i))?,
                    last_delivery_date: TradeDate::from_days_since_epoch(delivery_dates.value(i))?,
                });
            }
            Ok(())
        },
        validate_future_contract_table,
    )
}

// =============================================================================
// future_daily_bar
// =============================================================================

fn future_daily_bar_schema() -> Schema {
    let price_ty = DataType::Decimal128(PRICE_PRECISION, PRICE_SCALE as i8);
    let amount_ty = DataType::Decimal128(AMOUNT_PRECISION, PRICE_SCALE as i8);
    Schema::new(vec![
        Field::new("contract_id", DataType::Utf8, false),
        Field::new("trade_date", DataType::Date32, false),
        Field::new("pre_close", price_ty.clone(), false),
        Field::new("pre_settle", price_ty.clone(), false),
        Field::new("open", price_ty.clone(), false),
        Field::new("high", price_ty.clone(), false),
        Field::new("low", price_ty.clone(), false),
        Field::new("close", price_ty.clone(), false),
        Field::new("settle", price_ty.clone(), false),
        Field::new("volume", DataType::Int64, false),
        Field::new("amount", amount_ty, false),
        Field::new("open_interest", DataType::Int64, false),
        Field::new("limit_up", price_ty.clone(), false),
        Field::new("limit_down", price_ty, false),
    ])
}

pub fn validate_future_daily_bar_table(rows: &[FutureDailyBar]) -> Result<(), StoreError> {
    check_strictly_sorted(
        FUTURE_DAILY_BAR_TABLE_STEM,
        rows.iter().map(|r| (r.trade_date, r.contract_id)),
    )?;
    for row in rows {
        let label = format!("{}@{}", row.contract_id, row.trade_date);
        for (name, val) in [
            ("pre_close", row.pre_close),
            ("pre_settle", row.pre_settle),
            ("open", row.open),
            ("high", row.high),
            ("low", row.low),
            ("close", row.close),
            ("settle", row.settle),
            ("limit_up", row.limit_up),
            ("limit_down", row.limit_down),
        ] {
            if val <= Decimal::ZERO {
                return Err(invariant(format!(
                    "future_daily_bar {label}: {name} {val} must be positive"
                )));
            }
        }
        if row.low > row.open || row.open > row.high || row.low > row.close || row.close > row.high
        {
            return Err(invariant(format!(
                "future_daily_bar {label}: OHLC invariant violated"
            )));
        }
        if row.limit_down > row.low || row.high > row.limit_up {
            return Err(invariant(format!(
                "future_daily_bar {label}: price outside [limit_down, limit_up]"
            )));
        }
        if row.volume < 0 || row.amount < Decimal::ZERO || row.open_interest < 0 {
            return Err(invariant(format!(
                "future_daily_bar {label}: negative volume/amount/open_interest"
            )));
        }
    }
    Ok(())
}

pub fn validate_future_daily_bar_partition(
    year: i32,
    rows: &[FutureDailyBar],
) -> Result<(), StoreError> {
    if rows.iter().any(|r| r.trade_date.year() != year) {
        return Err(invariant(format!(
            "future_daily_bar row outside partition year {year}"
        )));
    }
    validate_future_daily_bar_table(rows)
}

fn price_col(
    rows: &[FutureDailyBar],
    get: impl Fn(&FutureDailyBar) -> Decimal,
) -> Result<ArrayRef, StoreError> {
    let vals: Result<Vec<i128>, _> = rows
        .iter()
        .map(|r| decimal_to_i128(get(r), PRICE_SCALE, PRICE_PRECISION))
        .collect();
    Ok(Arc::new(
        Decimal128Array::from_iter_values(vals?)
            .with_precision_and_scale(PRICE_PRECISION, PRICE_SCALE as i8)?,
    ))
}

pub fn write_future_daily_bar_parquet(
    path: &Path,
    rows: &[FutureDailyBar],
) -> Result<(), StoreError> {
    validate_future_daily_bar_table(rows)?;
    let schema = future_daily_bar_schema();
    let amounts: Result<Vec<i128>, _> = rows
        .iter()
        .map(|r| decimal_to_i128(r.amount, PRICE_SCALE, AMOUNT_PRECISION))
        .collect();
    let amount_arr = Decimal128Array::from_iter_values(amounts?)
        .with_precision_and_scale(AMOUNT_PRECISION, PRICE_SCALE as i8)?;
    let cols: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.contract_id.to_string()),
        )),
        Arc::new(Date32Array::from_iter_values(
            rows.iter().map(|r| r.trade_date.days_since_epoch()),
        )),
        price_col(rows, |r| r.pre_close)?,
        price_col(rows, |r| r.pre_settle)?,
        price_col(rows, |r| r.open)?,
        price_col(rows, |r| r.high)?,
        price_col(rows, |r| r.low)?,
        price_col(rows, |r| r.close)?,
        price_col(rows, |r| r.settle)?,
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.volume))),
        Arc::new(amount_arr),
        Arc::new(Int64Array::from_iter_values(
            rows.iter().map(|r| r.open_interest),
        )),
        price_col(rows, |r| r.limit_up)?,
        price_col(rows, |r| r.limit_down)?,
    ];
    write_columns(path, schema, cols)
}

pub fn read_future_daily_bar_parquet(path: &Path) -> Result<Vec<FutureDailyBar>, StoreError> {
    read_rows(
        path,
        future_daily_bar_schema(),
        |batch, rows| {
            let contract_ids = column::<StringArray>(batch, "contract_id")?;
            let trade_dates = column::<Date32Array>(batch, "trade_date")?;
            let pre_close = column::<Decimal128Array>(batch, "pre_close")?;
            let pre_settle = column::<Decimal128Array>(batch, "pre_settle")?;
            let open = column::<Decimal128Array>(batch, "open")?;
            let high = column::<Decimal128Array>(batch, "high")?;
            let low = column::<Decimal128Array>(batch, "low")?;
            let close = column::<Decimal128Array>(batch, "close")?;
            let settle = column::<Decimal128Array>(batch, "settle")?;
            let volume = column::<Int64Array>(batch, "volume")?;
            let amount = column::<Decimal128Array>(batch, "amount")?;
            let open_interest = column::<Int64Array>(batch, "open_interest")?;
            let limit_up = column::<Decimal128Array>(batch, "limit_up")?;
            let limit_down = column::<Decimal128Array>(batch, "limit_down")?;
            rows.reserve(batch.num_rows());
            for i in 0..batch.num_rows() {
                rows.push(FutureDailyBar {
                    contract_id: contract_ids.value(i).parse()?,
                    trade_date: TradeDate::from_days_since_epoch(trade_dates.value(i))?,
                    pre_close: i128_to_decimal(pre_close.value(i), PRICE_SCALE),
                    pre_settle: i128_to_decimal(pre_settle.value(i), PRICE_SCALE),
                    open: i128_to_decimal(open.value(i), PRICE_SCALE),
                    high: i128_to_decimal(high.value(i), PRICE_SCALE),
                    low: i128_to_decimal(low.value(i), PRICE_SCALE),
                    close: i128_to_decimal(close.value(i), PRICE_SCALE),
                    settle: i128_to_decimal(settle.value(i), PRICE_SCALE),
                    volume: volume.value(i),
                    amount: i128_to_decimal(amount.value(i), PRICE_SCALE),
                    open_interest: open_interest.value(i),
                    limit_up: i128_to_decimal(limit_up.value(i), PRICE_SCALE),
                    limit_down: i128_to_decimal(limit_down.value(i), PRICE_SCALE),
                });
            }
            Ok(())
        },
        validate_future_daily_bar_table,
    )
}

// =============================================================================
// future_dominant
// =============================================================================

fn future_dominant_schema() -> Schema {
    Schema::new(vec![
        Field::new("product", DataType::Utf8, false),
        Field::new("trade_date", DataType::Date32, false),
        Field::new("dominant_contract_id", DataType::Utf8, false),
    ])
}

pub fn validate_future_dominant_table(rows: &[FutureDominant]) -> Result<(), StoreError> {
    check_strictly_sorted(
        FUTURE_DOMINANT_TABLE_STEM,
        rows.iter().map(|r| (r.product, r.trade_date)),
    )?;
    for row in rows {
        if row.dominant_contract_id.product() != row.product {
            return Err(invariant(format!(
                "future_dominant {}@{}: dominant {} mismatches product",
                row.product, row.trade_date, row.dominant_contract_id
            )));
        }
    }
    Ok(())
}

pub fn write_future_dominant_parquet(
    path: &Path,
    rows: &[FutureDominant],
) -> Result<(), StoreError> {
    validate_future_dominant_table(rows)?;
    let schema = future_dominant_schema();
    let cols: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.product.as_parquet_str()),
        )),
        Arc::new(Date32Array::from_iter_values(
            rows.iter().map(|r| r.trade_date.days_since_epoch()),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.dominant_contract_id.to_string()),
        )),
    ];
    write_columns(path, schema, cols)
}

pub fn read_future_dominant_parquet(path: &Path) -> Result<Vec<FutureDominant>, StoreError> {
    read_rows(
        path,
        future_dominant_schema(),
        |batch, rows| {
            let products = column::<StringArray>(batch, "product")?;
            let trade_dates = column::<Date32Array>(batch, "trade_date")?;
            let dominants = column::<StringArray>(batch, "dominant_contract_id")?;
            rows.reserve(batch.num_rows());
            for i in 0..batch.num_rows() {
                rows.push(FutureDominant {
                    product: FutureProduct::from_parquet_str(products.value(i))?,
                    trade_date: TradeDate::from_days_since_epoch(trade_dates.value(i))?,
                    dominant_contract_id: dominants.value(i).parse()?,
                });
            }
            Ok(())
        },
        validate_future_dominant_table,
    )
}

// =============================================================================
// Cross-table snapshot verification
// =============================================================================

pub(crate) fn verify_futures(
    root: &Path,
    tables: &ManifestTables,
    calendar: Option<&TradingCalendar>,
    latest: TradeDate,
    options: VerifyOptions,
    report: &mut VerifyReport,
) {
    let contract_entry = tables.future_contract.as_ref();
    let daily_entry = tables.future_daily_bar.as_ref();
    let dominant_entry = tables.future_dominant.as_ref();
    if contract_entry.is_none() && daily_entry.is_none() && dominant_entry.is_none() {
        return;
    }

    let contracts = contract_entry
        .and_then(|e| {
            report.read(
                root,
                FUTURE_CONTRACT_TABLE_STEM,
                Some(e),
                false,
                read_future_contract_parquet,
                Vec::len,
            )
        })
        .unwrap_or_default();

    if contract_entry.is_none() && (daily_entry.is_some() || dominant_entry.is_some()) {
        report.check(
            FUTURE_CONTRACT_TABLE_STEM,
            "required",
            Err(invariant(
                "future_contract is required when future_daily_bar or future_dominant is present",
            )),
        );
    }

    let contract_map: HashMap<FutureContractId, &FutureContract> =
        contracts.iter().map(|c| (c.contract_id, c)).collect();

    let mut bar_keys: BTreeSet<(FutureContractId, TradeDate)> = BTreeSet::new();
    if let Some(table) = daily_entry {
        report.check(
            FUTURE_DAILY_BAR_TABLE_STEM,
            "partitions",
            table.validate_partitions(FUTURE_DAILY_BAR_TABLE_STEM),
        );
        let mut max_date: Option<TradeDate> = None;
        let mut total_rows = 0u64;
        let mut ref_err: Option<StoreError> = None;
        for part in &table.partitions {
            let abs = root.join(&part.path);
            let read = read_future_daily_bar_parquet(&abs).and_then(|rows| {
                validate_future_daily_bar_partition(part.year, &rows)?;
                if rows.len() as u64 != part.row_count {
                    return Err(invariant(format!(
                        "future_daily_bar/{} row_count {} != {}",
                        part.year,
                        rows.len(),
                        part.row_count
                    )));
                }
                Ok(rows)
            });
            match read {
                Ok(rows) => {
                    total_rows += rows.len() as u64;
                    for row in rows {
                        max_date = Some(max_date.map_or(row.trade_date, |d| d.max(row.trade_date)));
                        if ref_err.is_none() {
                            if row.trade_date > latest {
                                ref_err = Some(invariant(format!(
                                    "future_daily_bar {}@{} exceeds latest_trade_date {latest}",
                                    row.contract_id, row.trade_date
                                )));
                            } else if let Some(cal) = calendar
                                && !cal.contains(row.trade_date)
                            {
                                ref_err = Some(invariant(format!(
                                    "future_daily_bar {}@{} is not a trading date",
                                    row.contract_id, row.trade_date
                                )));
                            } else if !contract_map.is_empty() {
                                match contract_map.get(&row.contract_id) {
                                    None => {
                                        ref_err = Some(invariant(format!(
                                            "future_daily_bar references unknown contract {}",
                                            row.contract_id
                                        )));
                                    }
                                    Some(c)
                                        if row.trade_date < c.list_date
                                            || row.trade_date > c.delist_date =>
                                    {
                                        ref_err = Some(invariant(format!(
                                            "future_daily_bar {}@{} outside [{}, {}]",
                                            row.contract_id,
                                            row.trade_date,
                                            c.list_date,
                                            c.delist_date
                                        )));
                                    }
                                    Some(_) => {}
                                }
                            }
                        }
                        bar_keys.insert((row.contract_id, row.trade_date));
                    }
                }
                Err(e) => {
                    report.check(FUTURE_DAILY_BAR_TABLE_STEM, "read", Err(e));
                }
            }
        }
        report.tables.push(crate::TableSummary {
            name: FUTURE_DAILY_BAR_TABLE_STEM.into(),
            row_count: total_rows,
            byte_size: table.partitions.iter().map(|p| p.byte_size).sum(),
            partitions: table.partitions.len(),
        });
        if let Some(e) = ref_err {
            report.check(FUTURE_DAILY_BAR_TABLE_STEM, "references", Err(e));
        }
        report.check(
            FUTURE_DAILY_BAR_TABLE_STEM,
            "latest_trade_date",
            table.validate_latest(FUTURE_DAILY_BAR_TABLE_STEM, max_date),
        );
        if !options.allow_coverage_lag
            && let Some(cal) = calendar
            && !contracts.is_empty()
        {
            let dates = cal.dates();
            let mut cov_res = Ok(());
            for c in &contracts {
                let start = c.list_date;
                let end = latest.min(c.delist_date);
                if start > end {
                    continue;
                }
                let lo = dates.partition_point(|&d| d < start);
                let hi = dates.partition_point(|&d| d <= end);
                for &d in &dates[lo..hi] {
                    if !bar_keys.contains(&(c.contract_id, d)) {
                        cov_res = Err(invariant(format!(
                            "future_daily_bar missing {} on {d}",
                            c.contract_id
                        )));
                        break;
                    }
                }
                if cov_res.is_err() {
                    break;
                }
            }
            report.check(FUTURE_DAILY_BAR_TABLE_STEM, "coverage", cov_res);
        }
    }

    if let Some(entry) = dominant_entry {
        let rows = report.read(
            root,
            FUTURE_DOMINANT_TABLE_STEM,
            Some(entry),
            false,
            read_future_dominant_parquet,
            Vec::len,
        );
        if let Some(rows) = rows {
            let mut ref_res = Ok(());
            let mut by_product: BTreeMap<FutureProduct, BTreeSet<TradeDate>> = BTreeMap::new();
            for row in &rows {
                if row.trade_date > latest {
                    ref_res = Err(invariant(format!(
                        "future_dominant {}@{} exceeds latest_trade_date {latest}",
                        row.product, row.trade_date
                    )));
                    break;
                }
                if let Some(cal) = calendar
                    && !cal.contains(row.trade_date)
                {
                    ref_res = Err(invariant(format!(
                        "future_dominant {}@{} is not a trading date",
                        row.product, row.trade_date
                    )));
                    break;
                }
                if !contract_map.is_empty() {
                    match contract_map.get(&row.dominant_contract_id) {
                        None => {
                            ref_res = Err(invariant(format!(
                                "future_dominant references unknown contract {}",
                                row.dominant_contract_id
                            )));
                            break;
                        }
                        Some(c)
                            if row.trade_date < c.list_date || row.trade_date > c.delist_date =>
                        {
                            ref_res = Err(invariant(format!(
                                "future_dominant {}@{} outside [{}, {}]",
                                row.dominant_contract_id,
                                row.trade_date,
                                c.list_date,
                                c.delist_date
                            )));
                            break;
                        }
                        Some(_) => {}
                    }
                }
                if daily_entry.is_some()
                    && !bar_keys.contains(&(row.dominant_contract_id, row.trade_date))
                {
                    ref_res = Err(invariant(format!(
                        "future_dominant {}@{} has no matching future_daily_bar for {}",
                        row.product, row.trade_date, row.dominant_contract_id
                    )));
                    break;
                }
                by_product
                    .entry(row.product)
                    .or_default()
                    .insert(row.trade_date);
            }
            report.check(FUTURE_DOMINANT_TABLE_STEM, "references", ref_res);

            if !options.allow_coverage_lag
                && let Some(cal) = calendar
                && !contract_map.is_empty()
            {
                let mut bounds: BTreeMap<FutureProduct, (TradeDate, TradeDate)> = BTreeMap::new();
                for c in &contracts {
                    bounds
                        .entry(c.product)
                        .and_modify(|(lo, hi)| {
                            *lo = (*lo).min(c.list_date);
                            *hi = (*hi).max(c.delist_date);
                        })
                        .or_insert((c.list_date, c.delist_date));
                }
                let mut cov_res = Ok(());
                for (product, (first_list, max_delist)) in bounds {
                    let start = first_list.max(product.launch_date());
                    let end = latest.min(max_delist);
                    if start > end {
                        continue;
                    }
                    let present = by_product.get(&product);
                    for &d in cal.dates() {
                        if d < start || d > end {
                            continue;
                        }
                        if !present.is_some_and(|s| s.contains(&d)) {
                            cov_res = Err(invariant(format!(
                                "future_dominant missing {product} on {d}"
                            )));
                            break;
                        }
                    }
                    if cov_res.is_err() {
                        break;
                    }
                }
                report.check(FUTURE_DOMINANT_TABLE_STEM, "coverage", cov_res);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_future_contract_accepts_legacy_non_nullable_underlying_schema() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy_future_contract.parquet");
        let cid: FutureContractId = "IF2406.CCFX".parse().unwrap();
        let idx = FutureProduct::If.underlying_index().unwrap();
        let list_date: TradeDate = "2023-10-23".parse().unwrap();
        let delist_date: TradeDate = "2024-06-21".parse().unwrap();
        let tick_arr = Decimal128Array::from_iter_values([2000_i128])
            .with_precision_and_scale(PRICE_PRECISION, PRICE_SCALE as i8)
            .unwrap();
        let cols: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from_iter_values([cid.to_string()])),
            Arc::new(StringArray::from_iter_values(["IF"])),
            Arc::new(StringArray::from_iter_values([idx.to_string()])),
            Arc::new(StringArray::from_iter_values(["沪深300股指2406"])),
            Arc::new(Int32Array::from_iter_values([300])),
            Arc::new(tick_arr),
            Arc::new(Date32Array::from_iter_values(
                [list_date.days_since_epoch()],
            )),
            Arc::new(Date32Array::from_iter_values([
                delist_date.days_since_epoch()
            ])),
            Arc::new(Date32Array::from_iter_values([
                delist_date.days_since_epoch()
            ])),
        ];
        write_columns(&path, future_contract_schema(false), cols).unwrap();

        let rows = read_future_contract_parquet(&path).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].contract_id, cid);
        assert_eq!(rows[0].underlying_index, Some(idx));
    }
}
