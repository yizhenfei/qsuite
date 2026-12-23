use crate::FactorServiceError;
use qsuite_storage::tasks::{has_column_in, table_exists_in};
use rusqlite::{Transaction, params};
use serde_json::Value;

type Result<T> = std::result::Result<T, FactorServiceError>;

fn err(msg: impl Into<String>) -> FactorServiceError {
    FactorServiceError::Storage(msg.into())
}

fn strip_compute_threads(raw: &str) -> String {
    let Ok(mut val) = serde_json::from_str::<Value>(raw) else {
        return raw.to_owned();
    };
    if let Some(obj) = val.as_object_mut() {
        obj.remove("compute_threads");
    }
    serde_json::to_string(&val).unwrap_or_else(|_| raw.to_owned())
}

pub(crate) fn upgrade_factor_v21_in(tx: &Transaction<'_>) -> Result<()> {
    if !table_exists_in(tx, "study_seed_runs")? {
        return Ok(());
    }
    // Skip if already converged (idempotency guard).
    if !has_column_in(tx, "study_seed_runs", "signal_passed_count")?
        && has_column_in(tx, "study_seed_runs", "synced_count")?
    {
        return Ok(());
    }

    // Preflight: active runs stuck in removed phases must have a valid checkpoint.
    let mut preflight = tx.prepare(
        "SELECT r.task_id, t.stage, cp.cursor_json
         FROM study_seed_runs r
         JOIN tasks t ON t.task_id = r.task_id
         LEFT JOIN task_checkpoints cp ON cp.task_id = r.task_id
         WHERE t.status IN ('queued', 'running', 'pausing', 'paused')
           AND t.stage IN ('deduping', 'admitting')",
    )?;
    let mut rows = preflight.query([])?;
    while let Some(row) = rows.next()? {
        let task_id: i64 = row.get(0)?;
        let stage: String = row.get(1)?;
        let cursor: Option<String> = row.get(2)?;
        let valid_cp = cursor
            .as_deref()
            .and_then(|s| serde_json::from_str::<Value>(s).ok())
            .is_some_and(|v| v.is_object());
        if !valid_cp {
            return Err(err(format!(
                "study_seed_runs.task_id={task_id} is active in removed phase '{stage}' without a recoverable checkpoint"
            )));
        }
    }
    drop(rows);
    drop(preflight);

    let orig_runs: i64 = tx.query_row("SELECT count(*) FROM study_seed_runs", [], |r| r.get(0))?;
    let orig_items: i64 = if table_exists_in(tx, "study_seed_run_items")? {
        tx.query_row("SELECT count(*) FROM study_seed_run_items", [], |r| {
            r.get(0)
        })?
    } else {
        0
    };

    // Archive every existing run's legacy columns and options/report into read-only table.
    let has_seed_legacy = table_exists_in(tx, "study_seed_run_legacy_reports")?;
    if !has_seed_legacy {
        return Err(err("study_seed_run_legacy_reports table missing"));
    }

    let mut run_rows = Vec::new();
    {
        let mut stmt = tx.prepare(
            "SELECT r.task_id, r.study_id, r.segment_seq, r.options_json,
                    r.eval_cache_hits, r.signal_passed_count, r.quality_passed_count,
                    r.deduped_count, r.corr_rejected_count, r.accepted_count, r.flipped_count,
                    r.already_in_study_count, r.consecutive_failures, r.resume_count,
                    r.report_json, t.stage
             FROM study_seed_runs r
             LEFT JOIN tasks t ON t.task_id = r.task_id
             ORDER BY r.task_id ASC",
        )?;
        let mut q = stmt.query([])?;
        while let Some(r) = q.next()? {
            run_rows.push((
                r.get::<_, i64>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, i32>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, i64>(4)?,
                r.get::<_, Option<i64>>(5)?,
                r.get::<_, Option<i64>>(6)?,
                r.get::<_, Option<i64>>(7)?,
                r.get::<_, Option<i64>>(8)?,
                r.get::<_, Option<i64>>(9)?,
                r.get::<_, Option<i64>>(10)?,
                r.get::<_, i64>(11)?,
                r.get::<_, i64>(12)?,
                r.get::<_, i64>(13)?,
                r.get::<_, Option<String>>(14)?,
                r.get::<_, Option<String>>(15)?,
            ));
        }
    }

    // Archive legacy items carrying non-default verdicts row-by-row.
    if table_exists_in(tx, "study_seed_run_items")? {
        let has_sig = has_column_in(tx, "study_seed_run_items", "signal_passed")?;
        let has_qual = has_column_in(tx, "study_seed_run_items", "quality_passed")?;
        let has_flip = has_column_in(tx, "study_seed_run_items", "flipped")?;
        let has_eval_json = has_column_in(tx, "study_seed_run_items", "eval_report_json")?;
        let sig_expr = if has_sig { "signal_passed" } else { "NULL" };
        let qual_expr = if has_qual { "quality_passed" } else { "NULL" };
        let flip_expr = if has_flip { "flipped" } else { "NULL" };
        let json_expr = if has_eval_json {
            "eval_report_json"
        } else {
            "NULL"
        };
        let mut conds = Vec::new();
        if has_sig {
            conds.push("signal_passed = 0");
        }
        if has_qual {
            conds.push("quality_passed = 0");
        }
        if has_flip {
            conds.push("flipped = 1");
        }
        if has_eval_json {
            conds.push("eval_report_json IS NOT NULL");
        }
        if !conds.is_empty() {
            tx.execute_batch(&format!(
                "INSERT OR IGNORE INTO study_seed_run_legacy_items(
                     run_id, factor_id, signal_passed, quality_passed, flipped,
                     eval_cache_hit, cached_eval_id, eval_report_json, updated_at
                 )
                 SELECT run_id, factor_id, {sig_expr}, {qual_expr}, {flip_expr},
                        eval_cache_hit, cached_eval_id, {json_expr}, updated_at
                 FROM study_seed_run_items
                 WHERE {}",
                conds.join(" OR ")
            ))?;
        }
    }

    // Rebuild study_seed_runs without fake verdict columns.
    tx.execute_batch(
        "DROP TABLE IF EXISTS study_seed_runs_v21;
         CREATE TABLE study_seed_runs_v21 (
             task_id                      INTEGER PRIMARY KEY REFERENCES tasks(task_id),
             study_id                     INTEGER NOT NULL REFERENCES studies(id),
             segment_seq                  INTEGER NOT NULL,
             options_json                 TEXT    NOT NULL,
             eval_cache_hits              INTEGER NOT NULL DEFAULT 0,
             synced_count                 INTEGER NOT NULL DEFAULT 0,
             already_in_study_count       INTEGER NOT NULL DEFAULT 0,
             consecutive_failures         INTEGER NOT NULL DEFAULT 0,
             resume_count                 INTEGER NOT NULL DEFAULT 0,
             curation_task_id             INTEGER REFERENCES tasks(task_id) ON DELETE SET NULL,
             curation_target_max_factor_id INTEGER,
             has_legacy_report            INTEGER NOT NULL DEFAULT 0,
             report_json                  TEXT
         );",
    )?;

    for (
        task_id,
        study_id,
        segment_seq,
        options_json,
        eval_cache_hits,
        sig,
        qual,
        deduped,
        corr_rej,
        accepted,
        flipped,
        already,
        failures,
        resumes,
        report_json,
        stage,
    ) in run_rows
    {
        let clean_opts = strip_compute_threads(&options_json);
        let has_legacy = sig.unwrap_or(0) > 0
            || qual.unwrap_or(0) > 0
            || deduped.unwrap_or(0) > 0
            || corr_rej.unwrap_or(0) > 0
            || accepted.unwrap_or(0) > 0
            || flipped.unwrap_or(0) > 0
            || report_json.is_some();
        tx.execute(
            "INSERT INTO study_seed_runs_v21(
                 task_id, study_id, segment_seq, options_json, eval_cache_hits,
                 synced_count, already_in_study_count, consecutive_failures,
                 resume_count, curation_task_id, curation_target_max_factor_id,
                 has_legacy_report, report_json
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, NULL, NULL, ?10, NULL)",
            params![
                task_id,
                study_id,
                segment_seq,
                clean_opts,
                eval_cache_hits,
                accepted.unwrap_or(0),
                already,
                failures,
                resumes,
                if has_legacy { 1i64 } else { 0i64 },
            ],
        )?;
        if has_legacy {
            tx.execute(
                "INSERT INTO study_seed_run_legacy_reports(
                     task_id, schema_version, legacy_phase, legacy_options_json,
                     signal_passed_count, quality_passed_count, deduped_count,
                     corr_rejected_count, accepted_count, flipped_count, legacy_report_json
                 ) VALUES (?1, 20, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
                params![
                    task_id,
                    stage,
                    options_json,
                    sig,
                    qual,
                    deduped,
                    corr_rej,
                    accepted,
                    flipped,
                    report_json,
                ],
            )?;
        }
    }

    let new_runs: i64 =
        tx.query_row("SELECT count(*) FROM study_seed_runs_v21", [], |r| r.get(0))?;
    if new_runs != orig_runs {
        return Err(err(format!(
            "study_seed_runs row count mismatch during v21 rebuild: {orig_runs} != {new_runs}"
        )));
    }

    // Preserve study_seed_inputs rows before dropping study_seed_runs (avoid FK cascade).
    let mut seed_inputs = Vec::new();
    let has_inputs = table_exists_in(tx, "study_seed_inputs")?;
    if has_inputs {
        let mut stmt =
            tx.prepare("SELECT task_id, candidate_ids_json, end_date FROM study_seed_inputs")?;
        let mut q = stmt.query([])?;
        while let Some(r) = q.next()? {
            seed_inputs.push((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ));
        }
    }

    // Preserve study_seed_run_items rows before dropping study_seed_runs (avoid FK cascade).
    let mut item_rows = Vec::new();
    let has_items = table_exists_in(tx, "study_seed_run_items")?;
    if has_items {
        let mut stmt = tx.prepare(
            "SELECT run_id, factor_id, eval_cache_hit, cached_eval_id, updated_at
             FROM study_seed_run_items ORDER BY run_id ASC, factor_id ASC",
        )?;
        let mut q = stmt.query([])?;
        while let Some(r) = q.next()? {
            item_rows.push((
                r.get::<_, i64>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, Option<i64>>(3)?,
                r.get::<_, String>(4)?,
            ));
        }
    }

    // Also preserve legacy reports & items rows across study_seed_runs table swap.
    let mut legacy_reports = Vec::new();
    {
        let mut stmt = tx.prepare(
            "SELECT task_id, schema_version, legacy_phase, legacy_options_json,
                    signal_passed_count, quality_passed_count, deduped_count,
                    corr_rejected_count, accepted_count, flipped_count, legacy_report_json
             FROM study_seed_run_legacy_reports",
        )?;
        let mut q = stmt.query([])?;
        while let Some(r) = q.next()? {
            legacy_reports.push((
                r.get::<_, i64>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, Option<String>>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, Option<i64>>(4)?,
                r.get::<_, Option<i64>>(5)?,
                r.get::<_, Option<i64>>(6)?,
                r.get::<_, Option<i64>>(7)?,
                r.get::<_, Option<i64>>(8)?,
                r.get::<_, Option<i64>>(9)?,
                r.get::<_, Option<String>>(10)?,
            ));
        }
    }
    let mut legacy_items = Vec::new();
    {
        let mut stmt = tx.prepare(
            "SELECT run_id, factor_id, signal_passed, quality_passed, flipped,
                    eval_cache_hit, cached_eval_id, eval_report_json, updated_at
             FROM study_seed_run_legacy_items",
        )?;
        let mut q = stmt.query([])?;
        while let Some(r) = q.next()? {
            legacy_items.push((
                r.get::<_, i64>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, Option<i64>>(2)?,
                r.get::<_, Option<i64>>(3)?,
                r.get::<_, Option<i64>>(4)?,
                r.get::<_, i64>(5)?,
                r.get::<_, Option<i64>>(6)?,
                r.get::<_, Option<String>>(7)?,
                r.get::<_, String>(8)?,
            ));
        }
    }

    tx.execute_batch(
        "DROP TABLE IF EXISTS study_seed_run_items;
         DROP INDEX IF EXISTS idx_study_seed_runs_study;
         DROP TABLE study_seed_runs;
         ALTER TABLE study_seed_runs_v21 RENAME TO study_seed_runs;
         CREATE INDEX idx_study_seed_runs_study ON study_seed_runs(study_id, task_id DESC);
         CREATE INDEX idx_study_seed_runs_curation ON study_seed_runs(curation_task_id) WHERE curation_task_id IS NOT NULL;
         CREATE TABLE study_seed_run_items (
             run_id         INTEGER NOT NULL REFERENCES study_seed_runs(task_id) ON DELETE CASCADE,
             factor_id      INTEGER NOT NULL,
             eval_cache_hit INTEGER NOT NULL DEFAULT 0,
             cached_eval_id INTEGER,
             updated_at     TEXT    NOT NULL,
             PRIMARY KEY (run_id, factor_id)
         );",
    )?;

    for (run_id, factor_id, cache_hit, cached_eval_id, updated_at) in item_rows {
        tx.execute(
            "INSERT OR IGNORE INTO study_seed_run_items(run_id, factor_id, eval_cache_hit, cached_eval_id, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![run_id, factor_id, cache_hit, cached_eval_id, updated_at],
        )?;
    }

    let new_items: i64 = tx.query_row("SELECT count(*) FROM study_seed_run_items", [], |r| {
        r.get(0)
    })?;
    if new_items > orig_items {
        return Err(err(format!(
            "study_seed_run_items row count grew during v21 rebuild: {orig_items} -> {new_items}"
        )));
    }

    if has_inputs {
        for (task_id, ids_json, end_date) in seed_inputs {
            tx.execute(
                "INSERT OR IGNORE INTO study_seed_inputs(task_id, candidate_ids_json, end_date)
                 VALUES (?1, ?2, ?3)",
                params![task_id, ids_json, end_date],
            )?;
        }
    }

    for (task_id, ver, phase, opts, sig, qual, dedup, corr, acc, flip, rep) in legacy_reports {
        tx.execute(
            "INSERT OR IGNORE INTO study_seed_run_legacy_reports(
                 task_id, schema_version, legacy_phase, legacy_options_json,
                 signal_passed_count, quality_passed_count, deduped_count,
                 corr_rejected_count, accepted_count, flipped_count, legacy_report_json
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
            params![
                task_id, ver, phase, opts, sig, qual, dedup, corr, acc, flip, rep
            ],
        )?;
    }
    for (run_id, fid, sig, qual, flip, hit, eid, json, updated_at) in legacy_items {
        tx.execute(
            "INSERT OR IGNORE INTO study_seed_run_legacy_items(
                 run_id, factor_id, signal_passed, quality_passed, flipped,
                 eval_cache_hit, cached_eval_id, eval_report_json, updated_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            params![run_id, fid, sig, qual, flip, hit, eid, json, updated_at],
        )?;
    }

    // Recompute tasks.progress_done from deduplicated item counts where verifiable.
    tx.execute_batch(
        "UPDATE tasks SET progress_done = (
             SELECT count(*) FROM study_seed_run_items i WHERE i.run_id = tasks.task_id
         )
         WHERE kind = 'seed'
           AND EXISTS (SELECT 1 FROM study_seed_run_items i WHERE i.run_id = tasks.task_id);",
    )?;

    // Normalize any active removed stage to 'evaluating' when checkpoint existed.
    tx.execute_batch(
        "UPDATE tasks SET stage = 'evaluating'
         WHERE kind = 'seed'
           AND status IN ('queued', 'running', 'pausing', 'paused')
           AND stage IN ('deduping', 'admitting');",
    )?;

    Ok(())
}
