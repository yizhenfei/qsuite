use std::{path::Path, sync::Arc};

use arrow_array::{
    Array, ArrayRef, BooleanArray, Date32Array, Float32Array, Float64Array, Int32Array,
    RecordBatch, StringArray,
};
use arrow_schema::{DataType, Field, Schema};
use qsuite_core::{
    TradeDate,
    cne5::{Cne5ExposureRow, Cne5FactorReturnRow, SECTOR_CODES, SPEC_VERSION, STYLE_NAMES},
};

use crate::{
    StoreError::{self, InvariantViolation},
    dataset_codec::validate_rows,
    security_info::{column, optional, read_rows, write_columns},
};

fn exposure_schema() -> Schema {
    use DataType::{Boolean, Date32, Float32, Float64, Utf8};
    let mut fields = vec![
        Field::new("security_id", Utf8, false),
        Field::new("trade_date", Date32, false),
    ];
    fields.extend(STYLE_NAMES.map(|name| Field::new(name, Float32, false)));
    fields.extend([
        Field::new("sector_code", Utf8, false),
        Field::new("in_est_universe", Boolean, false),
        Field::new("est_weight", Float64, false),
        Field::new("specific_ret_c2c", Float64, true),
        Field::new("specific_ret_o2o", Float64, true),
    ]);
    Schema::new(fields)
}

fn industry_names() -> [String; SECTOR_CODES.len()] {
    SECTOR_CODES.map(|code| format!("ind_{code}"))
}

fn factor_return_schema() -> Schema {
    use DataType::{Date32, Float64, Int32, Utf8};
    let mut fields = vec![
        Field::new("trade_date", Date32, false),
        Field::new("ret_kind", Utf8, false),
        Field::new("cne5_spec_version", Utf8, false),
        Field::new("country", Float64, false),
    ];
    fields.extend(STYLE_NAMES.map(|name| Field::new(name, Float64, false)));
    fields.extend(industry_names().map(|name| Field::new(name, Float64, false)));
    fields.extend([
        Field::new("r2", Float64, false),
        Field::new("adj_r2", Float64, false),
        Field::new("sample_count", Int32, false),
    ]);
    Schema::new(fields)
}

fn validate_exposures(rows: &[Cne5ExposureRow]) -> Result<(), StoreError> {
    validate_rows(
        "cne5_exposure",
        rows,
        |r| (r.security_id, r.trade_date),
        |r| {
            let valid_sector = match r.sector_code {
                0 => !r.in_est_universe,
                code => SECTOR_CODES.contains(&code),
            };
            if !valid_sector {
                return Err(InvariantViolation(format!(
                    "invalid CNE5 sector_code {}",
                    r.sector_code
                )));
            }
            if !(0.0..=1.0).contains(&r.est_weight) || r.in_est_universe != (0.0 < r.est_weight) {
                return Err(InvariantViolation(format!(
                    "invalid CNE5 est_weight {}",
                    r.est_weight
                )));
            }
            if !r.styles.iter().all(|x| (-5.0..=5.0).contains(x)) {
                return Err(InvariantViolation("CNE5 exposure outside [-5, 5]".into()));
            }
            if !r.specific_ret_c2c.is_none_or(f64::is_finite)
                || !r.specific_ret_o2o.is_none_or(f64::is_finite)
            {
                return Err(InvariantViolation("non-finite CNE5 specific return".into()));
            }
            Ok(())
        },
    )
}

fn validate_factor_returns(rows: &[Cne5FactorReturnRow]) -> Result<(), StoreError> {
    validate_rows(
        "cne5_factor_return",
        rows,
        |r| (r.trade_date, r.ret_kind),
        |r| {
            if r.sample_count < 100 {
                return Err(InvariantViolation(format!(
                    "invalid CNE5 sample_count {}",
                    r.sample_count
                )));
            }
            if ![r.country, r.r2, r.adj_r2].into_iter().all(f64::is_finite)
                || !r.styles.iter().chain(&r.industries).all(|x| x.is_finite())
            {
                return Err(InvariantViolation(
                    "non-finite CNE5 factor return or statistic".into(),
                ));
            }
            Ok(())
        },
    )
}

pub fn write_cne5_exposure_parquet(
    path: &Path,
    rows: &[Cne5ExposureRow],
) -> Result<(), StoreError> {
    validate_exposures(rows)?;
    let mut columns: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.security_id.to_string()),
        )),
        Arc::new(Date32Array::from_iter_values(
            rows.iter().map(|r| r.trade_date.days_since_epoch()),
        )),
    ];
    for i in 0..STYLE_NAMES.len() {
        columns.push(Arc::new(Float32Array::from_iter_values(
            rows.iter().map(|r| r.styles[i]),
        )));
    }
    columns.push(Arc::new(StringArray::from_iter_values(
        rows.iter().map(|r| r.sector_code.to_string()),
    )));
    columns.push(Arc::new(BooleanArray::from_iter(
        rows.iter().map(|r| Some(r.in_est_universe)),
    )));
    columns.push(Arc::new(Float64Array::from_iter_values(
        rows.iter().map(|r| r.est_weight),
    )));
    columns.push(Arc::new(Float64Array::from_iter(
        rows.iter().map(|r| r.specific_ret_c2c),
    )));
    columns.push(Arc::new(Float64Array::from_iter(
        rows.iter().map(|r| r.specific_ret_o2o),
    )));
    write_columns(path, exposure_schema(), columns)
}

pub fn write_cne5_factor_return_parquet(
    path: &Path,
    rows: &[Cne5FactorReturnRow],
) -> Result<(), StoreError> {
    validate_factor_returns(rows)?;
    let mut columns: Vec<ArrayRef> = vec![
        Arc::new(Date32Array::from_iter_values(
            rows.iter().map(|r| r.trade_date.days_since_epoch()),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|r| r.ret_kind.as_str()),
        )),
        Arc::new(StringArray::from_iter_values(std::iter::repeat_n(
            SPEC_VERSION,
            rows.len(),
        ))),
        Arc::new(Float64Array::from_iter_values(
            rows.iter().map(|r| r.country),
        )),
    ];
    for i in 0..STYLE_NAMES.len() {
        columns.push(Arc::new(Float64Array::from_iter_values(
            rows.iter().map(|r| r.styles[i]),
        )));
    }
    for i in 0..SECTOR_CODES.len() {
        columns.push(Arc::new(Float64Array::from_iter_values(
            rows.iter().map(|r| r.industries[i]),
        )));
    }
    columns.push(Arc::new(Float64Array::from_iter_values(
        rows.iter().map(|r| r.r2),
    )));
    columns.push(Arc::new(Float64Array::from_iter_values(
        rows.iter().map(|r| r.adj_r2),
    )));
    columns.push(Arc::new(Int32Array::from_iter_values(
        rows.iter().map(|r| r.sample_count),
    )));
    write_columns(path, factor_return_schema(), columns)
}

fn named_columns<T: Array + 'static>(
    batch: &RecordBatch,
    names: impl IntoIterator<Item = impl AsRef<str>>,
) -> Result<Vec<&T>, StoreError> {
    names
        .into_iter()
        .map(|name| column(batch, name.as_ref()))
        .collect()
}

fn decode_exposures(
    batch: &RecordBatch,
    rows: &mut Vec<Cne5ExposureRow>,
) -> Result<(), StoreError> {
    let ids = column::<StringArray>(batch, "security_id")?;
    let dates = column::<Date32Array>(batch, "trade_date")?;
    let styles = named_columns::<Float32Array>(batch, STYLE_NAMES)?;
    let sectors = column::<StringArray>(batch, "sector_code")?;
    let members = column::<BooleanArray>(batch, "in_est_universe")?;
    let weights = column::<Float64Array>(batch, "est_weight")?;
    let c2c = column::<Float64Array>(batch, "specific_ret_c2c")?;
    let o2o = column::<Float64Array>(batch, "specific_ret_o2o")?;
    rows.reserve(batch.num_rows());
    for i in 0..batch.num_rows() {
        let raw = sectors.value(i);
        // Membership is checked by validate_exposures. Reject alternate spellings here.
        let sector_code = raw
            .parse::<u32>()
            .ok()
            .filter(|code| raw == "0" || *code >= 100_000 && raw.len() == 6)
            .ok_or_else(|| InvariantViolation(format!("invalid CNE5 sector_code {raw}")))?;
        rows.push(Cne5ExposureRow {
            security_id: ids.value(i).parse()?,
            trade_date: TradeDate::from_days_since_epoch(dates.value(i))?,
            styles: std::array::from_fn(|j| styles[j].value(i)),
            sector_code,
            in_est_universe: members.value(i),
            est_weight: weights.value(i),
            specific_ret_c2c: optional(c2c, i),
            specific_ret_o2o: optional(o2o, i),
        });
    }
    Ok(())
}

fn decode_factor_returns(
    batch: &RecordBatch,
    rows: &mut Vec<Cne5FactorReturnRow>,
) -> Result<(), StoreError> {
    let dates = column::<Date32Array>(batch, "trade_date")?;
    let kinds = column::<StringArray>(batch, "ret_kind")?;
    let versions = column::<StringArray>(batch, "cne5_spec_version")?;
    let country = column::<Float64Array>(batch, "country")?;
    let styles = named_columns::<Float64Array>(batch, STYLE_NAMES)?;
    let industries = named_columns::<Float64Array>(batch, industry_names())?;
    let r2 = column::<Float64Array>(batch, "r2")?;
    let adj_r2 = column::<Float64Array>(batch, "adj_r2")?;
    let counts = column::<Int32Array>(batch, "sample_count")?;
    rows.reserve(batch.num_rows());
    for i in 0..batch.num_rows() {
        if versions.value(i) != SPEC_VERSION {
            return Err(InvariantViolation(format!(
                "unexpected cne5_spec_version {}",
                versions.value(i)
            )));
        }
        rows.push(Cne5FactorReturnRow {
            trade_date: TradeDate::from_days_since_epoch(dates.value(i))?,
            ret_kind: kinds.value(i).parse().map_err(InvariantViolation)?,
            country: country.value(i),
            styles: std::array::from_fn(|j| styles[j].value(i)),
            industries: std::array::from_fn(|j| industries[j].value(i)),
            r2: r2.value(i),
            adj_r2: adj_r2.value(i),
            sample_count: counts.value(i),
        });
    }
    Ok(())
}

pub fn read_cne5_exposure_parquet(path: &Path) -> Result<Vec<Cne5ExposureRow>, StoreError> {
    read_rows(
        path,
        exposure_schema(),
        decode_exposures,
        validate_exposures,
    )
}

pub fn read_cne5_factor_return_parquet(
    path: &Path,
) -> Result<Vec<Cne5FactorReturnRow>, StoreError> {
    read_rows(
        path,
        factor_return_schema(),
        decode_factor_returns,
        validate_factor_returns,
    )
}

#[cfg(test)]
mod tests;
