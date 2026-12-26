use crate::store::Result;
use qsuite_core::MarketDomain;
use rusqlite::{Transaction, params};

/// Backfills `factors.field_groups_json` for all existing `kind = 'expr'` rows whose column is NULL.
/// Legacy uncompilable expressions log a warning and remain NULL so migration stays lossless.
pub(crate) fn apply(tx: &Transaction<'_>) -> Result<()> {
    let rows: Vec<(i64, String, String)> = {
        let mut stmt = tx.prepare(
            "SELECT id, market, expr_toml
               FROM factors
              WHERE kind = 'expr' AND field_groups_json IS NULL
              ORDER BY id ASC",
        )?;
        stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
            .collect::<rusqlite::Result<_>>()?
    };
    let mut update = tx.prepare_cached(
        "UPDATE factors
            SET field_groups_json = ?1
          WHERE id = ?2",
    )?;
    for (id, market_raw, expr_toml) in rows {
        let Ok(market) = market_raw.parse::<MarketDomain>() else {
            continue;
        };
        match qsuite_factor::compile_expr(market, &expr_toml) {
            Ok(checked) => {
                let json = serde_json::to_string(&checked.field_groups)?;
                update.execute(params![json, id])?;
            }
            Err(err) => tracing::warn!(
                factor_id = id,
                market = %market_raw,
                error = %err,
                "skipping legacy uncompilable expression during v36 field_groups backfill"
            ),
        }
    }
    Ok(())
}
