//! Only observation columns can reach a feature. Forward returns are in the
//! same Parquet file and are deliberately excluded from the reader's schema.
use super::{DataStore, Manifest, SPEC_VERSION, StoreError, TradeDate, invalid};
use crate::security_info::column;
use arrow_array::{Array, BooleanArray, Date32Array, Float32Array, RecordBatch, StringArray};
use arrow_schema::ArrowError;
use parquet::arrow::{
    ProjectionMask,
    arrow_reader::{ArrowPredicateFn, ParquetRecordBatchReaderBuilder, RowFilter},
};
use qsuite_core::{
    SecurityId,
    cne5::{SECTOR_CODES, STYLE_NAMES},
};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

impl Manifest {
    /// Hash only observations of the requested sessions. Neither a settlement
    /// nor an append outside this window should change the input revision.
    pub fn cne5_observation_digest(&self, dates: &[TradeDate]) -> Result<String, String> {
        let (table, _) = self.cne5_pair().map_err(|e| e.to_string())?;
        let mut hash = Sha256::new();
        hash.update(SPEC_VERSION);
        let mut year = None;
        for &date in dates {
            if year != Some(date.year()) {
                year = Some(date.year());
                if !table.partitions.iter().any(|p| p.year == date.year()) {
                    return Err(format!("missing cne5_exposure partition for {date}"));
                }
            }
            let digest = self
                .tables
                .cne5_digests
                .get(&date)
                .filter(|d| !d[0].is_empty())
                .ok_or_else(|| format!("missing cne5_exposure observation for {date}"))?;
            hash.update(date.days_since_epoch().to_le_bytes());
            hash.update(digest[0].as_bytes());
        }
        Ok(format!("{:x}", hash.finalize()))
    }
}

impl DataStore {
    pub fn cne5_observation_digest(&self, dates: &[TradeDate]) -> Result<String, StoreError> {
        self.manifest_view()?
            .cne5_observation_digest(dates)
            .map_err(|s| invalid(&s))
    }

    /// A single, caller-bounded year. The callback receives the index into
    /// `dates` and a packed slice in canonical style order. No row buffering.
    pub fn visit_cne5_observations(
        &self,
        dates: &[TradeDate],
        indices: &[usize],
        sector: bool,
        mut visit: impl FnMut(usize, SecurityId, u32, &[f32]),
    ) -> Result<u64, StoreError> {
        let Some(&first) = dates.first() else {
            return Ok(0);
        };
        if !dates.windows(2).all(|p| p[0] < p[1])
            || dates.last().unwrap().year() != first.year()
            || indices.is_empty()
            || !indices.windows(2).all(|p| p[0] < p[1])
            || indices.last().is_some_and(|&i| i >= STYLE_NAMES.len())
        {
            return Err(invalid("invalid observation window or style order"));
        }
        let manifest = self.manifest_view()?;
        manifest
            .cne5_observation_digest(dates)
            .map_err(|s| invalid(&s))?;
        let part = manifest
            .tables
            .cne5_exposure
            .as_ref()
            .and_then(|table| {
                table
                    .partitions
                    .iter()
                    .find(|part| part.year == first.year())
            })
            .ok_or_else(|| invalid("missing exposure partition"))?;
        let opened = self.open_verified_file(&part.path, part.byte_size, &part.sha256)?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(opened.file)?;
        if builder.metadata().file_metadata().num_rows() as u64 != part.row_count {
            return Err(invalid("exposure row count mismatch"));
        }
        let mut names = vec!["security_id", "trade_date"];
        if sector {
            names.push("sector_code");
        }
        names.extend(indices.iter().map(|&i| STYLE_NAMES[i]));
        let cols = names
            .iter()
            .map(|name| builder.schema().index_of(name))
            .collect::<Result<Vec<_>, _>>()?;
        let bytes = builder
            .metadata()
            .row_groups()
            .iter()
            .map(|g| {
                cols.iter()
                    .map(|&i| g.column(i).compressed_size() as u64)
                    .sum::<u64>()
            })
            .sum();
        let date_mask = ProjectionMask::roots(builder.parquet_schema(), [cols[1]]);
        let mask = ProjectionMask::roots(builder.parquet_schema(), cols);
        let by_day = dates
            .iter()
            .enumerate()
            .map(|(i, date)| (date.days_since_epoch(), i))
            .collect::<BTreeMap<_, _>>();
        let required = by_day.clone();
        let predicate = ArrowPredicateFn::new(date_mask, move |batch: RecordBatch| {
            let col = batch
                .column(0)
                .as_any()
                .downcast_ref::<Date32Array>()
                .ok_or_else(|| ArrowError::InvalidArgumentError("CNE5 expected Date32".into()))?;
            if col.null_count() != 0 {
                return Err(ArrowError::InvalidArgumentError(
                    "null CNE5 observation date".into(),
                ));
            }
            Ok(BooleanArray::from_iter(
                col.values().iter().map(|d| Some(required.contains_key(d))),
            ))
        });
        let reader = builder
            .with_projection(mask)
            .with_row_filter(RowFilter::new(vec![Box::new(predicate)]))
            .with_batch_size(8192)
            .build()?;
        let mut last = None;
        let mut seen = vec![false; dates.len()];
        let mut values = [0.0; 10];
        for batch in reader {
            let batch = batch?;
            if batch.columns().iter().any(|col| col.null_count() != 0) {
                return Err(invalid("null observation"));
            }
            let ids = column::<StringArray>(&batch, "security_id")?;
            let days = column::<Date32Array>(&batch, "trade_date")?;
            let sectors = sector
                .then(|| column::<StringArray>(&batch, "sector_code"))
                .transpose()?;
            let styles = indices
                .iter()
                .map(|&i| column::<Float32Array>(&batch, STYLE_NAMES[i]))
                .collect::<Result<Vec<_>, _>>()?;
            for i in 0..batch.num_rows() {
                let id = ids.value(i).parse::<SecurityId>()?;
                let day = by_day[&days.value(i)];
                if last.is_some_and(|key| key >= (id, day)) {
                    return Err(invalid(&format!(
                        "duplicate or unordered observation {id} {}",
                        dates[day]
                    )));
                }
                last = Some((id, day));
                seen[day] = true;
                let group = if let Some(col) = sectors {
                    let raw = col.value(i);
                    raw.parse::<u32>()
                        .ok()
                        .filter(|code| raw == "0" || raw.len() == 6 && SECTOR_CODES.contains(code))
                        .ok_or_else(|| invalid(&format!("invalid sector_code {raw}")))?
                } else {
                    1
                };
                for (dst, col) in values.iter_mut().zip(&styles) {
                    *dst = col.value(i);
                    if !(-5.0..=5.0).contains(dst) {
                        return Err(invalid(&format!("invalid exposure {id} {}", dates[day])));
                    }
                }
                visit(day, id, group, &values[..indices.len()]);
            }
        }
        if let Some(i) = seen.iter().position(|v| !*v) {
            return Err(invalid(&format!(
                "no exposure observations for {}",
                dates[i]
            )));
        }
        Ok(bytes)
    }
}
