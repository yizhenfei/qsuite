use super::{FactorService, FactorServiceError, Result, params};
use qsuite_factor_types::eval::CachedRankCorrelation;
use rusqlite::{params_from_iter, types::ValueRef};
use std::collections::HashMap;

#[cfg(test)]
mod tests;

const BATCH_SIZE: usize = 512;
const CACHE_CAPACITY: i64 = 1_048_576;

fn valid(value: CachedRankCorrelation) -> bool {
    match value.mean_rank_corr {
        None => value.overlap_days == 0,
        Some(mean) => {
            value.overlap_days > 0
                && i64::try_from(value.overlap_days).is_ok()
                && (-1.0..=1.0).contains(&mean)
        }
    }
}

impl FactorService {
    /// Each chunk uses a short read snapshot. Zero-overlap hits remain in the map.
    pub fn load_rolling_rank_correlations(
        &self,
        keys: &[[u8; 32]],
    ) -> Result<HashMap<[u8; 32], CachedRankCorrelation>> {
        let mut hits = HashMap::new();
        for chunk in keys.chunks(BATCH_SIZE) {
            let placeholders = vec!["?"; chunk.len()].join(",");
            let reader = self.pool.read();
            let mut stmt = reader.prepare_cached(&format!(
                "SELECT pair_key, mean_rank_corr, overlap_days FROM rolling_rank_corr_cache
                 WHERE pair_key IN ({placeholders})"
            ))?;
            let mut rows = stmt.query(params_from_iter(chunk))?;
            while let Some(row) = rows.next()? {
                let mean_rank_corr = match row.get_ref(1)? {
                    ValueRef::Real(mean) => Some(mean),
                    ValueRef::Null => None,
                    _ => {
                        return Err(FactorServiceError::Storage(
                            "invalid rolling rank correlation storage type".into(),
                        ));
                    }
                };
                let value = CachedRankCorrelation {
                    mean_rank_corr,
                    overlap_days: row.get(2)?,
                };
                if !valid(value) {
                    return Err(FactorServiceError::Storage(format!(
                        "invalid cached rolling rank correlation: {value:?}"
                    )));
                }
                hits.insert(row.get(0)?, value);
            }
        }
        Ok(hits)
    }

    /// First insert wins. Validate the full input before committing independently fenced batches.
    pub fn upsert_rolling_rank_correlations(
        &self,
        rows: &[([u8; 32], CachedRankCorrelation)],
    ) -> Result<()> {
        self.insert_rolling_rank_correlations(rows, CACHE_CAPACITY)
    }

    fn insert_rolling_rank_correlations(
        &self,
        rows: &[([u8; 32], CachedRankCorrelation)],
        capacity: i64,
    ) -> Result<()> {
        for &(_, value) in rows {
            // Reject NaN before SQLite can convert it to NULL.
            if !valid(value) {
                return Err(FactorServiceError::InvalidInput(format!(
                    "invalid rolling rank correlation: {value:?}"
                )));
            }
        }
        for chunk in rows.chunks(BATCH_SIZE) {
            self.write_tx(|tx| {
                let mut insert = tx.prepare_cached(
                    "INSERT INTO rolling_rank_corr_cache (pair_key, mean_rank_corr, overlap_days)
                     VALUES (?1, ?2, ?3) ON CONFLICT(pair_key) DO NOTHING",
                )?;
                let mut inserted = 0;
                for (key, value) in chunk {
                    inserted +=
                        insert.execute(params![key, value.mean_rank_corr, value.overlap_days])?;
                }
                if inserted > 0 {
                    // Only append and remove a prefix. Without AUTOINCREMENT, conflicts
                    // consume no rowids, so a single end lookup bounds the live suffix.
                    tx.prepare_cached(
                        "DELETE FROM rolling_rank_corr_cache
                         WHERE rowid <= (SELECT max(rowid) FROM rolling_rank_corr_cache) - ?1",
                    )?
                    .execute([capacity])?;
                }
                Ok(())
            })?;
        }
        Ok(())
    }
}
