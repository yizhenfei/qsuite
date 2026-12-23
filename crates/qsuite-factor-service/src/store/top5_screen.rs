use super::{FactorService, FactorServiceError::InvalidInput, Result, params};
use qsuite_factor_types::eval::Top5Screen;
use std::collections::{HashMap, HashSet};

const READ_BATCH_SIZE: usize = 500;

fn validate_key(eval_config_hash: &str, horizon: usize) -> Result<()> {
    if eval_config_hash.trim().is_empty() || !matches!(horizon, 1 | 5 | 10 | 20) {
        return Err(InvalidInput(format!(
            "Top 5% screening requires a nonempty eval_config_hash and horizon 1, 5, 10 or 20 (got {horizon})"
        )));
    }
    Ok(())
}

impl FactorService {
    /// A hit with missing metrics retains its entry. Each chunk has its own read snapshot.
    pub fn load_top5_screens(
        &self,
        eval_config_hash: &str,
        horizon: usize,
        factor_ids: &[i64],
    ) -> Result<HashMap<i64, Top5Screen>> {
        validate_key(eval_config_hash, horizon)?;
        let mut screens = HashMap::new();
        for chunk in factor_ids.chunks(READ_BATCH_SIZE) {
            let reader = self.pool.read();
            let placeholders = vec!["?"; chunk.len()].join(",");
            // SQLite preserves CROSS JOIN order, so misses never probe the wider factors table.
            let mut stmt = reader.prepare_cached(&format!(
                "SELECT s.factor_id, f.expr_hash, s.ann_excess, s.ir, s.one_sided_turnover
                 FROM factor_top5_screens s CROSS JOIN factors f ON f.id = s.factor_id
                 WHERE s.eval_config_hash = ?1 AND s.horizon = ?2
                   AND s.factor_id IN ({placeholders})"
            ))?;
            stmt.raw_bind_parameter(1, eval_config_hash)?;
            stmt.raw_bind_parameter(2, horizon)?;
            for (i, id) in chunk.iter().enumerate() {
                stmt.raw_bind_parameter(i + 3, id)?;
            }
            let mut rows = stmt.raw_query();
            while let Some(row) = rows.next()? {
                let screen = Top5Screen {
                    factor_id: row.get(0)?,
                    expr_hash: row.get(1)?,
                    ann_excess: row.get(2)?,
                    ir: row.get(3)?,
                    one_sided_turnover: row.get(4)?,
                };
                screens.insert(screen.factor_id, screen);
            }
        }
        Ok(screens)
    }

    /// Pass one bounded result batch per call. A stale expression rolls back the entire batch.
    pub fn upsert_top5_screens(
        &self,
        eval_config_hash: &str,
        horizon: usize,
        items: &[Top5Screen],
    ) -> Result<()> {
        validate_key(eval_config_hash, horizon)?;
        if items.is_empty() {
            return Ok(());
        }
        let mut seen = HashSet::with_capacity(items.len());
        for item in items {
            if !seen.insert(item.factor_id) {
                return Err(InvalidInput(format!(
                    "duplicate Top 5% screen for factor #{}",
                    item.factor_id
                )));
            }
            // SQLite would silently turn a NaN into a missing metric.
            if [item.ann_excess, item.ir, item.one_sided_turnover]
                .into_iter()
                .flatten()
                .any(|value| !value.is_finite())
            {
                return Err(InvalidInput(format!(
                    "non-finite Top 5% metric for factor #{}",
                    item.factor_id
                )));
            }
        }
        self.write_tx(|tx| {
            let mut stmt = tx.prepare_cached(
                "INSERT INTO factor_top5_screens
                    (factor_id, eval_config_hash, horizon, ann_excess, ir, one_sided_turnover)
                 SELECT id, ?1, ?2, ?3, ?4, ?5 FROM factors WHERE id = ?6 AND expr_hash = ?7
                 ON CONFLICT(factor_id, eval_config_hash, horizon) DO UPDATE SET
                    ann_excess = excluded.ann_excess,
                    ir = excluded.ir,
                    one_sided_turnover = excluded.one_sided_turnover",
            )?;
            for item in items {
                if stmt.execute(params![
                    eval_config_hash,
                    horizon,
                    item.ann_excess,
                    item.ir,
                    item.one_sided_turnover,
                    item.factor_id,
                    item.expr_hash,
                ])? != 1
                {
                    return Err(InvalidInput(format!(
                        "Top 5% factor #{} missing or expr_hash changed",
                        item.factor_id
                    )));
                }
            }
            Ok(())
        })
    }
}
