use crate::{
    COL_IN_DATE, COL_OUT_DATE, COL_SECURITY_ID, Manifest, PublishSession, StoreError,
    security_info::{column, optional, read_rows_with_schemas, write_columns},
};
use arrow_array::{Date32Array, StringArray};
use arrow_schema::{DataType, Field, Schema};
use chrono::{Days, NaiveDate};
use qsuite_core::{
    CALENDAR_START_DATE, SecurityId, SecurityIndustry, SecurityInfo, SecurityType, TradeDate,
};
use std::{collections::HashSet, path::Path, sync::Arc};

pub const SECURITY_INDUSTRY_TABLE_STEM: &str = "security_industry";
pub const COL_SECTOR: &str = "sector";
pub const COL_INDUSTRY: &str = "industry";
pub const COL_SUBINDUSTRY: &str = "subindustry";

struct Coverage {
    id: SecurityId,
    start: NaiveDate,
    end: NaiveDate,
}

impl PublishSession<'_> {
    fn industry_coverage(
        &self,
        manifest: &Manifest,
        end: NaiveDate,
    ) -> Result<Vec<Coverage>, StoreError> {
        let Some(entry) = &manifest.tables.security_industry else {
            return Ok(Vec::new());
        };
        let path =
            self.resolve_staged_or_stored_path(&entry.path, entry.byte_size, &entry.sha256)?;
        let rows = read_security_industry_parquet(&path)?;
        if rows.len() as u64 != entry.row_count {
            return Err(StoreError::InvariantViolation(format!(
                "security_industry row_count {} != manifest {}",
                rows.len(),
                entry.row_count
            )));
        }
        let stocks = self.read_securities(manifest)?;
        let mut coverage = Vec::with_capacity(rows.len());
        for row in rows {
            let id = row.security_id;
            let stock = stocks
                .binary_search_by_key(&id, |s| s.security_id)
                .ok()
                .map(|i| &stocks[i])
                .filter(|s| s.security_type == SecurityType::Stock)
                .ok_or_else(|| {
                    StoreError::InvariantViolation(format!(
                        "industry references missing stock {id}"
                    ))
                })?;
            let start = row
                .in_date
                .max(stock.list_date)
                .max(CALENDAR_START_DATE)
                .as_naive_date();
            // An open end in a legacy table does not extend a delisted stock's coverage.
            let end = [row.out_date, stock.delist_date]
                .into_iter()
                .flatten()
                .fold(end, |end, d| end.min(d.as_naive_date()));
            if start < end {
                coverage.push(Coverage { id, start, end });
            }
        }
        Ok(coverage)
    }

    pub(crate) fn check_industry_coverage(
        &self,
        current: &Manifest,
        candidate: &Manifest,
    ) -> Result<(), StoreError> {
        if current.tables.security_industry.is_none()
            || (current.tables.security_industry == candidate.tables.security_industry
                && current.tables.security_info == candidate.tables.security_info)
        {
            return Ok(());
        }
        // Validate both watermarks even when a restored manifest drops the table.
        let through = self
            .checked_calendar(current)?
            .last()
            .min(self.checked_calendar(candidate)?.last());
        // TradeDate ends at year 9999. NaiveDate can also represent the exclusive next day.
        let end = through.as_naive_date() + Days::new(1);
        let previous = self.industry_coverage(current, end)?;
        let replacement = self.industry_coverage(candidate, end)?;
        let mut remaining = replacement.iter().peekable();
        let mut missing = Vec::new();
        // Both tables are sorted and non-overlapping. A merged candidate
        // interval can cover several old rows, so keep it until its end.
        for Coverage { id, mut start, end } in previous {
            while let Some(row) = remaining.peek() {
                if row.id < id || (row.id == id && row.end <= start) {
                    remaining.next();
                    continue;
                }
                if row.id != id || row.start >= end {
                    break;
                }
                if start < row.start {
                    missing.push(format!("{id} [{start}, {})", row.start));
                }
                start = row.end;
                if start >= end {
                    break;
                }
                remaining.next();
            }
            if start < end {
                missing.push(format!("{id} [{start}, {end})"));
            }
        }
        if !missing.is_empty() {
            return Err(StoreError::InvariantViolation(format!(
                "security_industry coverage loss through {through}. Publication blocked, current manifest unchanged. \
                 Please review the missing intervals and source membership dates before rebuilding. \
                 --force cannot bypass this check. Missing [start, end) intervals:\n{}",
                missing.join("\n")
            )));
        }
        Ok(())
    }
}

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
