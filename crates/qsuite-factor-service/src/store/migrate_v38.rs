use crate::store::{Result, mining_arenas::has_table};
use rusqlite::Transaction;

#[cfg(test)]
mod tests;

// Run-first indexes otherwise revisit every attempt in the arena for each target.
// Keep just one covering index live, in the same IMMEDIATE transaction as the UPDATE
// and version record. A failure rolls back the CREATE along with the backfill.
fn backfill(tx: &Transaction<'_>, source: &'static str, update: &'static str) -> Result<()> {
    // Never adopt or drop a pre-existing object, even with a case variant or TEMP shadow.
    let mut name = String::from("qsuite_v38_lookup");
    let mut taken =
        tx.prepare("SELECT 1 FROM main.sqlite_schema WHERE name = ?1 COLLATE NOCASE")?;
    while taken.exists([&name])? {
        name.push('_');
    }
    tx.execute_batch(&format!("CREATE INDEX main.{name} ON {source};"))?;
    tx.execute_batch(update)?;
    tx.execute_batch(&format!("DROP INDEX main.{name};"))?;
    Ok(())
}

/// Best-effort historical backfill of `job_id` on `mining_arena_factors` and
/// `mining_arena_rejections` when upgrading pre-v38 databases.
///
/// Attribution strictly matches originating outcomes (never `hash_dup` or syntax failures)
/// and computes `COUNT(DISTINCT candidate_job_id) = 1` over the full union of all matching
/// `(run_id, job_id)` sources with zero `LIMIT 1` or insertion-order dependence.
/// Ambiguous or insufficient evidence leaves `job_id = NULL`.
/// Sibling-table checks ensure standalone factor-service databases migrate cleanly.
pub(crate) fn apply(tx: &Transaction<'_>) -> Result<()> {
    if has_table(tx, "gp_mining_elites")? && has_table(tx, "gp_mining_runs")? {
        backfill(
            tx,
            "gp_mining_elites(factor_id, run_id) WHERE outcome = 'accepted' AND factor_id IS NOT NULL",
            "UPDATE mining_arena_factors
                SET job_id = (
                    SELECT CASE WHEN COUNT(DISTINCT ge.run_id) = 1 THEN MIN(ge.run_id) ELSE NULL END
                      FROM gp_mining_elites ge
                      JOIN gp_mining_runs gr ON gr.task_id = ge.run_id
                     WHERE gr.mining_arena_id = mining_arena_factors.arena_id
                       AND ge.factor_id = mining_arena_factors.factor_id
                       AND ge.outcome = 'accepted'
                )
              WHERE origin = 'gp' AND job_id IS NULL;",
        )?;
        backfill(
            tx,
            "gp_mining_elites(expr_hash, outcome, run_id)",
            "UPDATE mining_arena_rejections
                SET job_id = (
                    SELECT CASE WHEN COUNT(DISTINCT ge.run_id) = 1 THEN MIN(ge.run_id) ELSE NULL END
                      FROM expr_candidates ec
                      JOIN gp_mining_elites ge ON ge.expr_hash = ec.expr_hash
                      JOIN gp_mining_runs gr ON gr.task_id = ge.run_id
                     WHERE ec.id = mining_arena_rejections.candidate_id
                       AND gr.mining_arena_id = mining_arena_rejections.arena_id
                       AND (
                           (mining_arena_rejections.reason = 'quality_failed'
                            AND ge.outcome IN ('gate1_failed', 'window_probe_failed'))
                           OR (mining_arena_rejections.reason = 'too_correlated'
                               AND ge.outcome = 'gate2_dup')
                       )
                )
              WHERE origin = 'gp' AND job_id IS NULL;",
        )?;
    }
    if has_table(tx, "gru_mining_attempts")? && has_table(tx, "gru_mining_runs")? {
        backfill(
            tx,
            "gru_mining_attempts(factor_id, run_id) WHERE outcome = 'accepted' AND factor_id IS NOT NULL",
            "UPDATE mining_arena_factors
                SET job_id = (
                    SELECT CASE WHEN COUNT(DISTINCT ga.run_id) = 1 THEN MIN(ga.run_id) ELSE NULL END
                      FROM gru_mining_attempts ga
                      JOIN gru_mining_runs gr ON gr.task_id = ga.run_id
                     WHERE gr.mining_arena_id = mining_arena_factors.arena_id
                       AND ga.factor_id = mining_arena_factors.factor_id
                       AND ga.outcome = 'accepted'
                )
              WHERE origin = 'gru' AND job_id IS NULL;",
        )?;
    }
    if has_table(tx, "mining_round_metrics")? && has_table(tx, "jobs")? {
        backfill(
            tx,
            "mining_attempts(factor_id, run_id, outcome) WHERE factor_id IS NOT NULL",
            "UPDATE mining_arena_factors
                SET job_id = (
                    SELECT CASE
                             WHEN COUNT(DISTINCT rj.job_id) = 1 THEN MIN(rj.job_id)
                             ELSE NULL
                           END
                      FROM mining_attempts a
                      JOIN mining_runs mr ON mr.id = a.run_id
                      JOIN (
                          SELECT m.run_id AS run_id, m.job_id AS job_id
                            FROM mining_round_metrics m
                          UNION
                          SELECT j.current_run_id AS run_id, j.task_id AS job_id
                            FROM jobs j
                           WHERE j.current_run_id IS NOT NULL
                      ) rj ON rj.run_id = a.run_id
                     WHERE mr.mining_arena_id = mining_arena_factors.arena_id
                       AND a.factor_id = mining_arena_factors.factor_id
                       AND (
                           (mining_arena_factors.status = 'accepted' AND a.outcome = 'accepted')
                           OR (mining_arena_factors.status = 'rejected'
                               AND a.outcome IN ('accepted', 'quality_failed', 'too_correlated'))
                       )
                )
              WHERE origin = 'llm' AND job_id IS NULL;",
        )?;
        backfill(
            tx,
            "mining_attempts(expr_hash, outcome, run_id) WHERE expr_hash IS NOT NULL",
            "UPDATE mining_arena_rejections
                SET job_id = (
                    SELECT CASE
                             WHEN COUNT(DISTINCT rj.job_id) = 1 THEN MIN(rj.job_id)
                             ELSE NULL
                           END
                      FROM expr_candidates ec
                      JOIN mining_attempts a ON a.expr_hash = ec.expr_hash
                      JOIN mining_runs mr ON mr.id = a.run_id
                      JOIN (
                          SELECT m.run_id AS run_id, m.job_id AS job_id
                            FROM mining_round_metrics m
                          UNION
                          SELECT j.current_run_id AS run_id, j.task_id AS job_id
                            FROM jobs j
                           WHERE j.current_run_id IS NOT NULL
                      ) rj ON rj.run_id = a.run_id
                     WHERE ec.id = mining_arena_rejections.candidate_id
                       AND mr.mining_arena_id = mining_arena_rejections.arena_id
                       AND a.outcome = mining_arena_rejections.reason
                )
              WHERE origin = 'llm' AND job_id IS NULL;",
        )?;
    }
    Ok(())
}
