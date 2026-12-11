use crate::{
    COL_IN_DATE, COL_OUT_DATE, COL_SECURITY_ID, StoreError,
    security_info::{column, optional, read_rows_with_schemas, write_columns},
};
use arrow_array::{Date32Array, StringArray};
use arrow_schema::{DataType, Field, Schema};
use qsuite_core::{SecurityIndustry, SecurityInfo, SecurityType, TradeDate};
use std::{collections::HashSet, path::Path, sync::Arc};

pub const SECURITY_INDUSTRY_TABLE_STEM: &str = "security_industry";
pub const COL_SECTOR: &str = "sector";
pub const COL_INDUSTRY: &str = "industry";
pub const COL_SUBINDUSTRY: &str = "subindustry";

fn schema(include_subindustry: bool) -> Schema {
    use DataType::{Date32, Utf8};
    let mut fields = vec![
        Field::new(COL_SECURITY_ID, Utf8, false),
        Field::new(COL_IN_DATE, Date32, false),
        Field::new(COL_OUT_DATE, Date32, true),
        Field::new(COL_SECTOR, Utf8, false),
        Field::new(COL_INDUSTRY, Utf8, false),
    ];
    if include_subindustry {
        fields.push(Field::new(COL_SUBINDUSTRY, Utf8, false));
    }
    Schema::new(fields)
}

pub fn validate_security_industry_table(rows: &[SecurityIndustry]) -> Result<(), StoreError> {
    for row in rows {
        row.validate()?;
    }
    for pair in rows.windows(2) {
        let (a, b) = (&pair[0], &pair[1]);
        if a.security_id > b.security_id
            || (a.security_id == b.security_id && a.out_date.is_none_or(|end| end > b.in_date))
        {
            return Err(StoreError::InvariantViolation(format!(
                "unordered or overlapping industry intervals at {}",
                b.security_id
            )));
        }
    }
    Ok(())
}
pub fn validate_security_industry_against_refs(
    rows: &[SecurityIndustry],
    securities: &[SecurityInfo],
) -> Result<(), StoreError> {
    validate_security_industry_table(rows)?;
    let stocks: HashSet<_> = securities
        .iter()
        .filter(|s| s.security_type == SecurityType::Stock)
        .map(|s| s.security_id)
        .collect();
    for row in rows {
        if !stocks.contains(&row.security_id) {
            return Err(StoreError::InvariantViolation(format!(
                "industry references missing stock {}",
                row.security_id
            )));
        }
    }
    Ok(())
}
pub fn write_security_industry_parquet(
    path: &Path,
    rows: &[SecurityIndustry],
) -> Result<(), StoreError> {
    validate_security_industry_table(rows)?;
    write_columns(
        path,
        schema(true),
        vec![
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|r| r.security_id.to_string()),
            )),
            Arc::new(Date32Array::from_iter_values(
                rows.iter().map(|r| r.in_date.days_since_epoch()),
            )),
            Arc::new(Date32Array::from_iter(
                rows.iter()
                    .map(|r| r.out_date.map(TradeDate::days_since_epoch)),
            )),
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|r| &r.sector),
            )),
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|r| &r.industry),
            )),
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|r| &r.subindustry),
            )),
        ],
    )
}
pub fn read_security_industry_parquet(path: &Path) -> Result<Vec<SecurityIndustry>, StoreError> {
    read_rows_with_schemas(
        path,
        &[schema(true), schema(false)],
        |batch, rows| {
            let ids = column::<StringArray>(batch, COL_SECURITY_ID)?;
            let starts = column::<Date32Array>(batch, COL_IN_DATE)?;
            let ends = column::<Date32Array>(batch, COL_OUT_DATE)?;
            let sectors = column::<StringArray>(batch, COL_SECTOR)?;
            let industries = column::<StringArray>(batch, COL_INDUSTRY)?;
            let subindustries = if batch.column_by_name(COL_SUBINDUSTRY).is_some() {
                column::<StringArray>(batch, COL_SUBINDUSTRY)?
            } else {
                industries
            };
            for i in 0..batch.num_rows() {
                rows.push(SecurityIndustry {
                    security_id: ids.value(i).parse()?,
                    in_date: TradeDate::from_days_since_epoch(starts.value(i))?,
                    out_date: optional(ends, i)
                        .map(TradeDate::from_days_since_epoch)
                        .transpose()?,
                    sector: sectors.value(i).into(),
                    industry: industries.value(i).into(),
                    subindustry: subindustries.value(i).into(),
                });
            }
            Ok(())
        },
        validate_security_industry_table,
    )
}
