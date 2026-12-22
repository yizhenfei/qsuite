use std::{collections::HashMap, path::Path, sync::Arc};

use arrow_array::{ArrayRef, Decimal64Array};
use qsuite_core::{
    DECIMAL_PRECISION, Decimal, SecurityId, SecurityInfo, SecurityType, TradeDate, TradingCalendar,
    from_scaled_i64, to_scaled_i64,
};

use crate::{StoreError, security_info::optional};

pub(crate) fn validate_rows<'a, T, K: Ord>(
    table: &str,
    rows: &'a [T],
    key: impl Fn(&'a T) -> K,
    validate: impl Fn(&T) -> Result<(), StoreError>,
) -> Result<(), StoreError> {
    if !rows.iter().map(key).is_sorted_by(|a, b| a < b) {
        return Err(StoreError::InvariantViolation(format!(
            "unordered or duplicate {table} key"
        )));
    }
    rows.iter().try_for_each(validate)
}

pub(crate) fn non_negative<T: PartialOrd>(
    fields: impl IntoIterator<Item = (&'static str, Option<T>)>,
    zero: T,
) -> Result<(), StoreError> {
    for (name, value) in fields {
        if value.is_some_and(|value| value < zero) {
            return Err(StoreError::InvariantViolation(format!(
                "{name} must be non-negative"
            )));
        }
    }
    Ok(())
}

pub(crate) trait PartitionedDataset: Sized {
    const NAME: &'static str;
    const DIR: &'static str;
    const DATE_COLUMN: &'static str = "trade_date";
    const START_DATE: Option<(i32, u8, u8)> = None;
    const MAX_LAG_TRADE_DAYS: usize = 0;
    const SECURITY_TYPES: &'static [SecurityType] = &[SecurityType::Stock];

    fn key(&self) -> (SecurityId, TradeDate);
    fn read(path: &Path) -> Result<Vec<Self>, StoreError>;
    fn write(path: &Path, rows: &[Self]) -> Result<(), StoreError>;

    fn validate_date(
        id: SecurityId,
        date: TradeDate,
        calendar: &TradingCalendar,
        _: TradeDate,
    ) -> Result<(), StoreError> {
        check_trade_date(Self::NAME, id, date, calendar)
    }
}

pub(crate) struct SecurityReferences(HashMap<SecurityId, SecurityType>);

impl SecurityReferences {
    pub(crate) fn new(securities: &[SecurityInfo]) -> Self {
        Self(
            securities
                .iter()
                .map(|s| (s.security_id, s.security_type))
                .collect(),
        )
    }

    pub(crate) fn check(
        &self,
        table: &str,
        id: SecurityId,
        allow_etf: bool,
    ) -> Result<(), StoreError> {
        self.check_types(
            table,
            id,
            if allow_etf {
                &[SecurityType::Stock, SecurityType::Etf]
            } else {
                &[SecurityType::Stock]
            },
        )
    }

    fn check_types(
        &self,
        table: &str,
        id: SecurityId,
        allowed: &[SecurityType],
    ) -> Result<(), StoreError> {
        match self.0.get(&id) {
            Some(kind) if allowed.contains(kind) => Ok(()),
            _ => Err(StoreError::InvariantViolation(format!(
                "{table} references missing or ineligible security {id}"
            ))),
        }
    }
}

pub(crate) fn validate_year<T: PartitionedDataset>(
    year: i32,
    rows: &[T],
) -> Result<(), StoreError> {
    if !rows.iter().all(|row| row.key().1.year() == year) {
        return Err(StoreError::InvariantViolation(format!(
            "{} contains a {} outside partition year {year}",
            T::NAME,
            T::DATE_COLUMN,
        )));
    }
    Ok(())
}

pub(crate) fn validate_partitioned_refs<T: PartitionedDataset>(
    rows: &[T],
    calendar: &TradingCalendar,
    securities: &SecurityReferences,
    latest: TradeDate,
) -> Result<(), StoreError> {
    for row in rows {
        let (id, date) = row.key();
        securities.check_types(T::NAME, id, T::SECURITY_TYPES)?;
        T::validate_date(id, date, calendar, latest)?;
    }
    Ok(())
}

pub(crate) fn check_trade_date(
    table: &str,
    id: SecurityId,
    date: TradeDate,
    calendar: &TradingCalendar,
) -> Result<(), StoreError> {
    if !calendar.contains(date) {
        return Err(StoreError::InvariantViolation(format!(
            "{table} {id} trade_date {date} is outside the trading calendar"
        )));
    }
    Ok(())
}

pub(crate) fn check_latest_date(
    table: &str,
    id: SecurityId,
    column: &str,
    date: TradeDate,
    latest: TradeDate,
) -> Result<(), StoreError> {
    if date > latest {
        return Err(StoreError::InvariantViolation(format!(
            "{table} {id} {column} {date} exceeds latest_trade_date {latest}"
        )));
    }
    Ok(())
}

pub(crate) fn decimal_column(
    values: impl Iterator<Item = Option<Decimal>>,
    scale: u32,
) -> Result<ArrayRef, StoreError> {
    let raw = values
        .map(|value| value.map(|value| to_scaled_i64(value, scale)).transpose())
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Arc::new(
        Decimal64Array::from(raw).with_precision_and_scale(DECIMAL_PRECISION as u8, scale as i8)?,
    ))
}

pub(crate) fn optional_decimal(
    array: &Decimal64Array,
    index: usize,
    scale: u32,
) -> Result<Option<Decimal>, StoreError> {
    Ok(optional(array, index)
        .map(|value| from_scaled_i64(value, scale))
        .transpose()?)
}

macro_rules! dataset_codec {
    ($row:ident, $read:ident, $write:ident, $validate:ident, { $($field:ident: $kind:ident),+ $(,)? }) => {
        pub fn $write(
            path: &std::path::Path,
            rows: &[$row],
        ) -> Result<(), crate::StoreError> {
            use crate::dataset_codec::dataset_column;
            $validate(rows)?;
            crate::security_info::write_columns(path, schema(), vec![
                $(dataset_column!(write_field $kind, rows, $field)?,)+
            ])
        }

        pub fn $read(path: &std::path::Path) -> Result<Vec<$row>, crate::StoreError> {
            use crate::dataset_codec::dataset_column;
            crate::security_info::read_rows(path, schema(), |batch, rows| {
                $(let $field = dataset_column!(column $kind, batch, stringify!($field))?;)+
                for index in 0..batch.num_rows() {
                    rows.push($row {
                        $($field: dataset_column!(value $kind, $field, index)?,)+
                    });
                }
                Ok(())
            }, $validate)
        }

        fn schema() -> arrow_schema::Schema {
            use crate::dataset_codec::dataset_column;
            arrow_schema::Schema::new(vec![$(dataset_column!(field $kind, stringify!($field)),)+])
        }
    };
}

macro_rules! dataset_column {
    (write_field string, $rows:ident, $field:ident) => {
        Ok::<arrow_array::ArrayRef, crate::StoreError>(std::sync::Arc::new(
            arrow_array::StringArray::from_iter_values($rows.iter().map(|row| row.$field.as_str())),
        ))
    };
    (write_field $kind:ident, $rows:ident, $field:ident) => {
        dataset_column!(write $kind, $rows.iter().map(|row| row.$field))
    };
    (field string, $name:expr) => {
        dataset_column!(field id, $name)
    };
    (column string, $batch:expr, $name:expr) => {
        dataset_column!(column id, $batch, $name)
    };
    (value string, $array:expr, $index:expr) => {
        Ok::<_, crate::StoreError>($array.value($index).to_owned())
    };
    (field id, $name:expr) => {
        arrow_schema::Field::new($name, arrow_schema::DataType::Utf8, false)
    };
    (column id, $batch:expr, $name:expr) => {
        crate::security_info::column::<arrow_array::StringArray>($batch, $name)
    };
    (write id, $values:expr) => {
        Ok::<arrow_array::ArrayRef, crate::StoreError>(std::sync::Arc::new(
            arrow_array::StringArray::from_iter_values($values.map(|value| value.to_string())),
        ))
    };
    (value id, $array:expr, $index:expr) => {
        $array
            .value($index)
            .parse()
            .map_err(crate::StoreError::from)
    };
    (field date, $name:expr) => {
        arrow_schema::Field::new($name, arrow_schema::DataType::Date32, false)
    };
    (column date, $batch:expr, $name:expr) => {
        crate::security_info::column::<arrow_array::Date32Array>($batch, $name)
    };
    (write date, $values:expr) => {
        Ok::<arrow_array::ArrayRef, crate::StoreError>(std::sync::Arc::new(
            arrow_array::Date32Array::from_iter_values(
                $values.map(qsuite_core::TradeDate::days_since_epoch),
            ),
        ))
    };
    (value date, $array:expr, $index:expr) => {
        qsuite_core::TradeDate::from_days_since_epoch($array.value($index))
            .map_err(crate::StoreError::from)
    };
    (field opt_date, $name:expr) => {
        arrow_schema::Field::new($name, arrow_schema::DataType::Date32, true)
    };
    (column opt_date, $batch:expr, $name:expr) => {
        dataset_column!(column date, $batch, $name)
    };
    (write opt_date, $values:expr) => {
        Ok::<arrow_array::ArrayRef, crate::StoreError>(std::sync::Arc::new(
            arrow_array::Date32Array::from_iter(
                $values.map(|date| date.map(qsuite_core::TradeDate::days_since_epoch)),
            ),
        ))
    };
    (value opt_date, $array:expr, $index:expr) => {
        crate::security_info::optional($array, $index)
            .map(qsuite_core::TradeDate::from_days_since_epoch)
            .transpose()
            .map_err(crate::StoreError::from)
    };
    (field int, $name:expr) => {
        arrow_schema::Field::new($name, arrow_schema::DataType::Int64, false)
    };
    (column int, $batch:expr, $name:expr) => {
        crate::security_info::column::<arrow_array::Int64Array>($batch, $name)
    };
    (write int, $values:expr) => {
        Ok::<arrow_array::ArrayRef, crate::StoreError>(std::sync::Arc::new(
            arrow_array::Int64Array::from_iter_values($values),
        ))
    };
    (value int, $array:expr, $index:expr) => {
        Ok::<_, crate::StoreError>($array.value($index))
    };
    (field opt_int, $name:expr) => {
        arrow_schema::Field::new($name, arrow_schema::DataType::Int64, true)
    };
    (column opt_int, $batch:expr, $name:expr) => {
        crate::security_info::column::<arrow_array::Int64Array>($batch, $name)
    };
    (write opt_int, $values:expr) => {
        Ok::<arrow_array::ArrayRef, crate::StoreError>(std::sync::Arc::new(
            arrow_array::Int64Array::from_iter($values),
        ))
    };
    (value opt_int, $array:expr, $index:expr) => {
        Ok::<_, crate::StoreError>(crate::security_info::optional($array, $index))
    };
    (field flag, $name:expr) => {
        arrow_schema::Field::new($name, arrow_schema::DataType::Int32, false)
    };
    (column flag, $batch:expr, $name:expr) => {
        crate::security_info::column::<arrow_array::Int32Array>($batch, $name)
    };
    (write flag, $values:expr) => {
        Ok::<arrow_array::ArrayRef, crate::StoreError>(std::sync::Arc::new(
            arrow_array::Int32Array::from_iter_values($values),
        ))
    };
    (value flag, $array:expr, $index:expr) => {
        Ok::<_, crate::StoreError>($array.value($index))
    };
    (field money, $name:expr) => {
        arrow_schema::Field::new(
            $name,
            arrow_schema::DataType::Decimal64(
                qsuite_core::DECIMAL_PRECISION as u8,
                qsuite_core::PRICE_SCALE as i8,
            ),
            false,
        )
    };
    (column money, $batch:expr, $name:expr) => {
        crate::security_info::column::<arrow_array::Decimal64Array>($batch, $name)
    };
    (write money, $values:expr) => {
        crate::dataset_codec::decimal_column($values.map(Some), qsuite_core::PRICE_SCALE)
    };
    (value money, $array:expr, $index:expr) => {
        qsuite_core::from_scaled_i64($array.value($index), qsuite_core::PRICE_SCALE)
            .map_err(crate::StoreError::from)
    };
    (field opt_money, $name:expr) => {
        arrow_schema::Field::new(
            $name,
            arrow_schema::DataType::Decimal64(
                qsuite_core::DECIMAL_PRECISION as u8,
                qsuite_core::PRICE_SCALE as i8,
            ),
            true,
        )
    };
    (column opt_money, $batch:expr, $name:expr) => {
        crate::security_info::column::<arrow_array::Decimal64Array>($batch, $name)
    };
    (write opt_money, $values:expr) => {
        crate::dataset_codec::decimal_column($values, qsuite_core::PRICE_SCALE)
    };
    (value opt_money, $array:expr, $index:expr) => {
        crate::dataset_codec::optional_decimal($array, $index, qsuite_core::PRICE_SCALE)
    };
    (field ratio, $name:expr) => {
        arrow_schema::Field::new(
            $name,
            arrow_schema::DataType::Decimal64(
                qsuite_core::DECIMAL_PRECISION as u8,
                qsuite_core::RATIO_SCALE as i8,
            ),
            true,
        )
    };
    (column ratio, $batch:expr, $name:expr) => {
        crate::security_info::column::<arrow_array::Decimal64Array>($batch, $name)
    };
    (write ratio, $values:expr) => {
        crate::dataset_codec::decimal_column($values, qsuite_core::RATIO_SCALE)
    };
    (value ratio, $array:expr, $index:expr) => {
        crate::dataset_codec::optional_decimal($array, $index, qsuite_core::RATIO_SCALE)
    };
    (field required_ratio, $name:expr) => {
        arrow_schema::Field::new(
            $name,
            arrow_schema::DataType::Decimal64(
                qsuite_core::DECIMAL_PRECISION as u8,
                qsuite_core::RATIO_SCALE as i8,
            ),
            false,
        )
    };
    (column required_ratio, $batch:expr, $name:expr) => {
        dataset_column!(column ratio, $batch, $name)
    };
    (write required_ratio, $values:expr) => {
        crate::dataset_codec::decimal_column($values.map(Some), qsuite_core::RATIO_SCALE)
    };
    (value required_ratio, $array:expr, $index:expr) => {
        qsuite_core::from_scaled_i64($array.value($index), qsuite_core::RATIO_SCALE)
            .map_err(crate::StoreError::from)
    };
    (field opt_float, $name:expr) => {
        arrow_schema::Field::new($name, arrow_schema::DataType::Float64, true)
    };
    (column opt_float, $batch:expr, $name:expr) => {
        crate::security_info::column::<arrow_array::Float64Array>($batch, $name)
    };
    (write opt_float, $values:expr) => {
        Ok::<arrow_array::ArrayRef, crate::StoreError>(std::sync::Arc::new(
            arrow_array::Float64Array::from_iter($values),
        ))
    };
    (value opt_float, $array:expr, $index:expr) => {
        Ok::<_, crate::StoreError>(crate::security_info::optional($array, $index))
    };
}

pub(crate) use {dataset_codec, dataset_column};
