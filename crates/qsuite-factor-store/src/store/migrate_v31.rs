use crate::store::{EXPR_ANALYSIS_VERSION, Result};
use qsuite_core::MarketDomain;
use rusqlite::{Transaction, params};

/// Backfills exact `canonical_hash`, `oriented_canonical_hash`, and missing `factor_expr_analysis`
/// rows for all existing `kind = 'expr'` factors after `schema_v31.sql` rebuilds `factors`.
/// Legacy uncompilable expressions keep their SQL placeholder hash so migration remains lossless.
pub(crate) fn apply(tx: &Transaction<'_>) -> Result<()> {
    let rows: Vec<(i64, String, String, String)> = {
        let mut stmt = tx.prepare(
            "SELECT id, market, expr_toml, expr_hash
             FROM factors
             WHERE kind = 'expr'
             ORDER BY id ASC",
        )?;
        stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
            .collect::<rusqlite::Result<_>>()?
    };
    let mut update_factor = tx.prepare_cached(
        "UPDATE factors
            SET canonical_hash = ?1,
                oriented_canonical_hash = ?2
          WHERE id = ?3",
    )?;
    let mut upsert_analysis = tx.prepare_cached(
        "INSERT INTO factor_expr_analysis(expr_hash, analysis_version, warmup_days)
         VALUES (?1, ?2, ?3)
         ON CONFLICT(expr_hash, analysis_version)
         DO UPDATE SET warmup_days = excluded.warmup_days",
    )?;
    for (id, market_raw, expr_toml, expr_hash) in rows {
        let Ok(market) = market_raw.parse::<MarketDomain>() else {
            continue;
        };
        if let Ok(checked) = qsuite_factor::compile_expr(market, &expr_toml) {
            update_factor.execute(params![
                checked.canonical_hash,
                checked.oriented_canonical_hash,
                id
            ])?;
            upsert_analysis.execute(params![
                expr_hash,
                EXPR_ANALYSIS_VERSION,
                checked.warmup_days as i64
            ])?;
        }
    }
    tx.execute(
        "UPDATE factor_curations
            SET oriented_canonical_hash = COALESCE(
                (SELECT f.oriented_canonical_hash FROM factors f WHERE f.id = factor_curations.factor_id),
                oriented_canonical_hash
            )",
        [],
    )?;
    Ok(())
}
