use crate::FactorServiceError;
use qsuite_storage::tasks::{
    drop_legacy_task_triggers_in, ensure_global_task_ids_in, has_column_in, table_exists_in,
    verify_bidirectional_except_in,
};
use rusqlite::{OptionalExtension, Transaction, params};

type Result<T> = std::result::Result<T, FactorServiceError>;

/// Explicitly converges all factor-domain task extension tables onto `tasks` as the single
/// lifecycle source of truth, without splitting `sqlite_schema` DDL text.
pub fn converge_factor_tasks_in(
    tx: &Transaction<'_>,
    migrate_background_tasks: bool,
) -> Result<()> {
    drop_legacy_task_triggers_in(tx)?;
    if table_exists_in(tx, "factor_eval_tasks")? {
        converge_curation_tables(tx, migrate_background_tasks)?;
        return Ok(());
    }
    tx.execute_batch(include_str!("../schema_v18.sql"))?;
    converge_seed_runs(tx)?;
    rebuild_seed_child_fks(tx)?;
    converge_combine_runs(tx)?;
    converge_gru_runs(tx)?;
    rebuild_gru_attempts_fk(tx)?;
    converge_curation_tables(tx, migrate_background_tasks)?;
    backfill_missing_segment_evals(tx)?;
    Ok(())
}

fn fk_targets_legacy_id(tx: &Transaction<'_>, table: &str, col: &str) -> Result<bool> {
    if !table_exists_in(tx, table)? {
        return Ok(false);
    }
    Ok(tx
        .prepare(&format!(
            "SELECT 1 FROM pragma_foreign_key_list('{table}') WHERE \"from\"=?1 AND \"to\"='id'"
        ))?
        .exists([col])?)
}

fn preserve_sqlite_sequence_begin(tx: &Transaction<'_>, table: &str) -> Result<bool> {
    let has_seq: bool = tx
        .prepare("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='sqlite_sequence'")?
        .exists([])?;
    if has_seq {
        tx.execute_batch(&format!(
            "DROP TABLE IF EXISTS temp._saved_seq;
             CREATE TEMP TABLE _saved_seq AS SELECT seq FROM sqlite_sequence WHERE name='{table}';"
        ))?;
    }
    Ok(has_seq)
}

fn preserve_sqlite_sequence_end(tx: &Transaction<'_>, table: &str, has_seq: bool) -> Result<()> {
    if has_seq {
        tx.execute_batch(&format!(
            "UPDATE sqlite_sequence
             SET seq = max(seq, coalesce((SELECT seq FROM temp._saved_seq), 0))
             WHERE name = '{table}';
             DROP TABLE IF EXISTS temp._saved_seq;"
        ))?;
    }
    Ok(())
}

fn rebuild_seed_child_fks(tx: &Transaction<'_>) -> Result<()> {
    if fk_targets_legacy_id(tx, "study_seed_run_items", "run_id")? {
        tx.execute_batch(
            "DROP TABLE IF EXISTS study_seed_run_items_new;
             CREATE TABLE study_seed_run_items_new (
                 run_id           INTEGER NOT NULL REFERENCES study_seed_runs(task_id) ON DELETE CASCADE,
                 factor_id        INTEGER NOT NULL,
                 signal_passed    INTEGER NOT NULL DEFAULT 0,
                 quality_passed   INTEGER NOT NULL DEFAULT 0,
                 flipped          INTEGER NOT NULL DEFAULT 0,
                 eval_cache_hit   INTEGER NOT NULL DEFAULT 0,
                 score_fitness    REAL,
                 score_ir         REAL,
                 cached_eval_id   INTEGER,
                 eval_report_json TEXT,
                 updated_at       TEXT NOT NULL,
                 PRIMARY KEY (run_id, factor_id)
             );
             INSERT INTO study_seed_run_items_new(
                 run_id, factor_id, signal_passed, quality_passed, flipped,
                 eval_cache_hit, score_fitness, score_ir, cached_eval_id, eval_report_json, updated_at
             )
             SELECT run_id, factor_id, signal_passed, quality_passed, flipped,
                    eval_cache_hit, score_fitness, score_ir, cached_eval_id, eval_report_json, updated_at
             FROM study_seed_run_items;
             DROP TABLE study_seed_run_items;
             ALTER TABLE study_seed_run_items_new RENAME TO study_seed_run_items;",
        )?;
    }
    if fk_targets_legacy_id(tx, "study_factor_sets", "source_seed_run_id")? {
        let has_seq = preserve_sqlite_sequence_begin(tx, "study_factor_sets")?;
        tx.execute_batch(
            "DROP TABLE IF EXISTS study_factor_sets_new;
             CREATE TABLE study_factor_sets_new (
                 id                 INTEGER PRIMARY KEY AUTOINCREMENT,
                 study_id           INTEGER NOT NULL REFERENCES studies(id) ON DELETE CASCADE,
                 name               TEXT NOT NULL,
                 description        TEXT,
                 source_kind        TEXT NOT NULL CHECK (source_kind IN ('seed_import','derived','model_prune','manual')),
                 parent_set_id      INTEGER REFERENCES study_factor_sets(id) ON DELETE SET NULL,
                 secondary_set_id   INTEGER REFERENCES study_factor_sets(id) ON DELETE SET NULL,
                 source_seed_run_id INTEGER REFERENCES study_seed_runs(task_id) ON DELETE SET NULL,
                 source_model_id    INTEGER REFERENCES factors(id) ON DELETE SET NULL,
                 spec_json          TEXT NOT NULL DEFAULT '{}',
                 factor_count       INTEGER NOT NULL DEFAULT 0,
                 created_at         TEXT NOT NULL,
                 updated_at         TEXT NOT NULL,
                 UNIQUE (study_id, name)
             );
             INSERT INTO study_factor_sets_new(
                 id, study_id, name, description, source_kind, parent_set_id, secondary_set_id,
                 source_seed_run_id, source_model_id, spec_json, factor_count, created_at, updated_at
             )
             SELECT id, study_id, name, description, source_kind, parent_set_id, secondary_set_id,
                    source_seed_run_id, source_model_id, spec_json, factor_count, created_at, updated_at
             FROM study_factor_sets;
             DROP INDEX IF EXISTS idx_study_factor_sets_study;
             DROP TABLE study_factor_sets;
             ALTER TABLE study_factor_sets_new RENAME TO study_factor_sets;
             CREATE INDEX idx_study_factor_sets_study ON study_factor_sets(study_id, id DESC);",
        )?;
        preserve_sqlite_sequence_end(tx, "study_factor_sets", has_seq)?;
    }
    Ok(())
}

fn rebuild_gru_attempts_fk(tx: &Transaction<'_>) -> Result<()> {
    if fk_targets_legacy_id(tx, "gru_mining_attempts", "run_id")? {
        let has_seq = preserve_sqlite_sequence_begin(tx, "gru_mining_attempts")?;
        tx.execute_batch(
            "DROP TABLE IF EXISTS gru_mining_attempts_new;
             CREATE TABLE gru_mining_attempts_new (
                 id              INTEGER PRIMARY KEY AUTOINCREMENT,
                 run_id          INTEGER NOT NULL REFERENCES gru_mining_runs(task_id) ON DELETE CASCADE,
                 trial_index     INTEGER NOT NULL,
                 factor_id       INTEGER REFERENCES factors(id) ON DELETE SET NULL,
                 spec_hash       TEXT NOT NULL,
                 candidate_json  TEXT NOT NULL,
                 outcome         TEXT NOT NULL CHECK (outcome IN ('hash_dup', 'train_failed', 'gate1_failed', 'gate2_dup', 'accepted')),
                 diagnostic_json TEXT NOT NULL,
                 elapsed_ms      INTEGER NOT NULL DEFAULT 0,
                 created_at      TEXT NOT NULL
             );
             INSERT INTO gru_mining_attempts_new(
                 id, run_id, trial_index, factor_id, spec_hash, candidate_json,
                 outcome, diagnostic_json, elapsed_ms, created_at
             )
             SELECT id, run_id, trial_index, factor_id, spec_hash, candidate_json,
                    outcome, diagnostic_json, elapsed_ms, created_at
             FROM gru_mining_attempts;
             DROP INDEX IF EXISTS idx_gru_mining_attempts_run;
             DROP TABLE gru_mining_attempts;
             ALTER TABLE gru_mining_attempts_new RENAME TO gru_mining_attempts;
             CREATE INDEX idx_gru_mining_attempts_run ON gru_mining_attempts(run_id, trial_index);",
        )?;
        preserve_sqlite_sequence_end(tx, "gru_mining_attempts", has_seq)?;
    }
    Ok(())
}

fn remap_fk_if_changed(tx: &Transaction<'_>, table: &str, col: &str) -> Result<()> {
    if !table_exists_in(tx, table)? || !has_column_in(tx, table, col)? {
        return Ok(());
    }
    let orphan: Option<i64> = tx
        .query_row(
            &format!(
                "SELECT {col} FROM {table}
                 WHERE {col} IS NOT NULL AND {col} NOT IN (SELECT old_id FROM _conv_id_map)
                 LIMIT 1"
            ),
            [],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(id) = orphan {
        return Err(FactorServiceError::Storage(format!(
            "task migration orphan FK: {table}.{col}={id}"
        )));
    }
    if tx
        .prepare("SELECT 1 FROM _conv_id_map WHERE old_id <> task_id")?
        .exists([])?
    {
        tx.execute_batch(&format!(
            "UPDATE {table} SET {col} = -{col} WHERE {col} IS NOT NULL;
             UPDATE {table} SET {col} = (SELECT task_id FROM _conv_id_map WHERE old_id = -{table}.{col})
             WHERE {col} IS NOT NULL;"
        ))?;
    }
    Ok(())
}

fn converge_seed_runs(tx: &Transaction<'_>) -> Result<()> {
    if !table_exists_in(tx, "study_seed_runs")? {
        return Ok(());
    }
    let legacy = has_column_in(tx, "study_seed_runs", "id")?
        || has_column_in(tx, "study_seed_runs", "status")?;
    if !legacy {
        return Ok(());
    }
    let allocated = ensure_global_task_ids_in(
        tx,
        "study_seed_runs",
        "seed",
        "'因子同步'",
        "b.study_id",
        "b.status",
        "b.phase",
        "b.evaluated_count",
        "b.candidates_total",
        "'因子'",
        "NULL",
        "b.error_message",
        "b.created_at",
        "b.started_at",
        "b.finished_at",
        "b.updated_at",
    )?;
    if allocated {
        remap_fk_if_changed(tx, "study_seed_run_items", "run_id")?;
        remap_fk_if_changed(tx, "factor_curation_runs", "seed_run_id")?;
        remap_fk_if_changed(tx, "study_factor_sets", "source_seed_run_id")?;
        remap_fk_if_changed(tx, "study_seed_inputs", "task_id")?;
    }
    tx.execute_batch(
        "DROP TABLE IF EXISTS study_seed_runs_new;
         CREATE TABLE study_seed_runs_new (
             task_id                INTEGER PRIMARY KEY REFERENCES tasks(task_id),
             study_id               INTEGER NOT NULL REFERENCES studies(id),
             segment_seq            INTEGER NOT NULL,
             options_json           TEXT NOT NULL,
             eval_cache_hits        INTEGER NOT NULL DEFAULT 0,
             signal_passed_count    INTEGER NOT NULL DEFAULT 0,
             quality_passed_count   INTEGER NOT NULL DEFAULT 0,
             deduped_count          INTEGER NOT NULL DEFAULT 0,
             corr_rejected_count    INTEGER NOT NULL DEFAULT 0,
             accepted_count         INTEGER NOT NULL DEFAULT 0,
             flipped_count          INTEGER NOT NULL DEFAULT 0,
             already_in_study_count INTEGER NOT NULL DEFAULT 0,
             consecutive_failures   INTEGER NOT NULL DEFAULT 0,
             resume_count           INTEGER NOT NULL DEFAULT 0,
             report_json            TEXT
         );",
    )?;
    let key_col = if allocated { "id" } else { "task_id" };
    tx.execute_batch(&format!(
        "INSERT INTO study_seed_runs_new(
             task_id, study_id, segment_seq, options_json, eval_cache_hits,
             signal_passed_count, quality_passed_count, deduped_count, corr_rejected_count,
             accepted_count, flipped_count, already_in_study_count, consecutive_failures,
             resume_count, report_json
         )
         SELECT
             m.task_id, b.study_id, b.segment_seq, b.options_json, b.eval_cache_hits,
             b.signal_passed_count, b.quality_passed_count, b.deduped_count, b.corr_rejected_count,
             b.accepted_count, b.flipped_count, b.already_in_study_count, b.consecutive_failures,
             b.resume_count, b.report_json
         FROM study_seed_runs b
         JOIN _conv_id_map m ON m.old_id = b.{key_col};"
    ))?;
    verify_bidirectional_except_in(
        tx,
        "study_seed_runs",
        &format!(
            "SELECT m.task_id, b.study_id, b.segment_seq, b.options_json, b.eval_cache_hits,
                    b.signal_passed_count, b.quality_passed_count, b.deduped_count, b.corr_rejected_count,
                    b.accepted_count, b.flipped_count, b.already_in_study_count, b.consecutive_failures,
                    b.resume_count, b.report_json
             FROM study_seed_runs b JOIN _conv_id_map m ON m.old_id = b.{key_col}"
        ),
        "SELECT task_id, study_id, segment_seq, options_json, eval_cache_hits,
                signal_passed_count, quality_passed_count, deduped_count, corr_rejected_count,
                accepted_count, flipped_count, already_in_study_count, consecutive_failures,
                resume_count, report_json
         FROM study_seed_runs_new",
    )?;
    tx.execute_batch(
        "DROP INDEX IF EXISTS idx_study_seed_runs_study;
         DROP INDEX IF EXISTS idx_study_seed_runs_active;
         DROP INDEX IF EXISTS idx_study_seed_runs_one_active;
         DROP TABLE study_seed_runs;
         ALTER TABLE study_seed_runs_new RENAME TO study_seed_runs;
         CREATE INDEX idx_study_seed_runs_study ON study_seed_runs(study_id, task_id DESC);
         DROP TABLE IF EXISTS temp._conv_id_map;",
    )?;
    Ok(())
}

fn converge_combine_runs(tx: &Transaction<'_>) -> Result<()> {
    if !table_exists_in(tx, "study_combine_runs")? {
        return Ok(());
    }
    let legacy = has_column_in(tx, "study_combine_runs", "id")?
        || has_column_in(tx, "study_combine_runs", "status")?;
    if !legacy {
        return Ok(());
    }
    let has_factor_set_id = has_column_in(tx, "study_combine_runs", "factor_set_id")?;
    let fs_expr = if has_factor_set_id {
        "b.factor_set_id"
    } else {
        "NULL"
    };
    let allocated = ensure_global_task_ids_in(
        tx,
        "study_combine_runs",
        "combine",
        "coalesce(b.target_name, '因子组合')",
        "b.study_id",
        "b.status",
        "NULL",
        "b.done_folds",
        "b.total_folds",
        "'折'",
        "NULL",
        "b.error_message",
        "b.created_at",
        "b.started_at",
        "b.finished_at",
        "b.updated_at",
    )?;
    let key_col = if allocated { "id" } else { "task_id" };
    tx.execute_batch(&format!(
        "DROP TABLE IF EXISTS study_combine_runs_new;
         CREATE TABLE study_combine_runs_new (
             task_id               INTEGER PRIMARY KEY REFERENCES tasks(task_id),
             study_id              INTEGER NOT NULL REFERENCES studies(id) ON DELETE CASCADE,
             segment_seq           INTEGER NOT NULL,
             target_name           TEXT,
             description           TEXT,
             base_factor_id        INTEGER REFERENCES factors(id),
             input_factor_ids_json TEXT NOT NULL,
             combine_config_json   TEXT NOT NULL,
             factor_set_id         INTEGER REFERENCES study_factor_sets(id) ON DELETE SET NULL,
             result_factor_id      INTEGER REFERENCES factors(id),
             log_text              TEXT NOT NULL DEFAULT '',
             consecutive_failures  INTEGER NOT NULL DEFAULT 0
         );
         INSERT INTO study_combine_runs_new(
             task_id, study_id, segment_seq, target_name, description, base_factor_id,
             input_factor_ids_json, combine_config_json, factor_set_id, result_factor_id,
             log_text, consecutive_failures
         )
         SELECT
             m.task_id, b.study_id, b.segment_seq, b.target_name, b.description, b.base_factor_id,
             b.input_factor_ids_json, b.combine_config_json, {fs_expr}, b.result_factor_id,
             b.log_text, b.consecutive_failures
         FROM study_combine_runs b
         JOIN _conv_id_map m ON m.old_id = b.{key_col};"
    ))?;
    verify_bidirectional_except_in(
        tx,
        "study_combine_runs",
        &format!(
            "SELECT m.task_id, b.study_id, b.segment_seq, b.target_name, b.description, b.base_factor_id,
                    b.input_factor_ids_json, b.combine_config_json, {fs_expr}, b.result_factor_id,
                    b.log_text, b.consecutive_failures
             FROM study_combine_runs b JOIN _conv_id_map m ON m.old_id = b.{key_col}"
        ),
        "SELECT task_id, study_id, segment_seq, target_name, description, base_factor_id,
                input_factor_ids_json, combine_config_json, factor_set_id, result_factor_id,
                log_text, consecutive_failures
         FROM study_combine_runs_new",
    )?;
    tx.execute_batch(
        "DROP INDEX IF EXISTS idx_study_combine_runs_study;
         DROP INDEX IF EXISTS idx_study_combine_runs_queue;
         DROP TABLE study_combine_runs;
         ALTER TABLE study_combine_runs_new RENAME TO study_combine_runs;
         CREATE INDEX idx_study_combine_runs_study ON study_combine_runs(study_id, task_id DESC);
         DROP TABLE IF EXISTS temp._conv_id_map;",
    )?;
    Ok(())
}

fn converge_gru_runs(tx: &Transaction<'_>) -> Result<()> {
    if !table_exists_in(tx, "gru_mining_runs")? {
        return Ok(());
    }
    let legacy = has_column_in(tx, "gru_mining_runs", "id")?
        || has_column_in(tx, "gru_mining_runs", "status")?;
    if !legacy {
        return Ok(());
    }
    let allocated = ensure_global_task_ids_in(
        tx,
        "gru_mining_runs",
        "gru",
        "'GRU #'||b.id",
        "b.study_id",
        "CASE WHEN b.status='stopped' THEN 'cancelled' ELSE b.status END",
        "NULL",
        "b.trials_completed",
        "b.trials_total",
        "'试验'",
        "NULL",
        "b.error_message",
        "b.started_at",
        "b.started_at",
        "b.finished_at",
        "b.updated_at",
    )?;
    if allocated {
        remap_fk_if_changed(tx, "gru_mining_attempts", "run_id")?;
    }
    let key_col = if allocated { "id" } else { "task_id" };
    tx.execute_batch(&format!(
        "DROP TABLE IF EXISTS gru_mining_runs_new;
         CREATE TABLE gru_mining_runs_new (
             task_id        INTEGER PRIMARY KEY REFERENCES tasks(task_id),
             study_id       INTEGER REFERENCES studies(id) ON DELETE CASCADE,
             segment_seq    INTEGER,
             config_hash    TEXT NOT NULL,
             config_toml    TEXT NOT NULL,
             trials_total   INTEGER NOT NULL DEFAULT 0,
             total_accepted INTEGER NOT NULL DEFAULT 0
         );
         INSERT INTO gru_mining_runs_new(
             task_id, study_id, segment_seq, config_hash, config_toml, trials_total, total_accepted
         )
         SELECT
             m.task_id, b.study_id, b.segment_seq, b.config_hash, b.config_toml, b.trials_total, b.total_accepted
         FROM gru_mining_runs b
         JOIN _conv_id_map m ON m.old_id = b.{key_col};"
    ))?;
    verify_bidirectional_except_in(
        tx,
        "gru_mining_runs",
        &format!(
            "SELECT m.task_id, b.study_id, b.segment_seq, b.config_hash, b.config_toml, b.trials_total, b.total_accepted
             FROM gru_mining_runs b JOIN _conv_id_map m ON m.old_id = b.{key_col}"
        ),
        "SELECT task_id, study_id, segment_seq, config_hash, config_toml, trials_total, total_accepted
         FROM gru_mining_runs_new",
    )?;
    tx.execute_batch(
        "DROP INDEX IF EXISTS idx_gru_mining_runs_study;
         DROP TABLE gru_mining_runs;
         ALTER TABLE gru_mining_runs_new RENAME TO gru_mining_runs;
         CREATE INDEX idx_gru_mining_runs_study ON gru_mining_runs(study_id, task_id DESC);
         DROP TABLE IF EXISTS temp._conv_id_map;",
    )?;
    Ok(())
}

fn converge_curation_tables(tx: &Transaction<'_>, migrate_background_tasks: bool) -> Result<()> {
    let has_bg = migrate_background_tasks && table_exists_in(tx, "background_tasks")?;
    if has_bg {
        let allocated = ensure_global_task_ids_in(
            tx,
            "background_tasks",
            "curation",
            "b.title",
            "NULL",
            "b.status",
            "b.stage",
            "b.progress_done",
            "b.progress_total",
            "'因子'",
            "NULL",
            "b.error_message",
            "b.created_at",
            "b.started_at",
            "b.finished_at",
            "b.updated_at",
        )?;
        let key_col = if allocated { "id" } else { "task_id" };
        tx.execute_batch(&format!(
            "INSERT OR REPLACE INTO curation_tasks(task_id, params_json, summary_json, active_ms)
             SELECT m.task_id, b.params_json, b.summary_json, b.active_ms
             FROM background_tasks b
             JOIN _conv_id_map m ON m.old_id = b.{key_col};
             INSERT INTO task_checkpoints(task_id, schema_version, commit_seq, cursor_json, updated_at)
             SELECT m.task_id, 1, 1,
                    CASE WHEN json_valid(b.checkpoint_json) AND json_type(b.checkpoint_json)='object'
                         THEN b.checkpoint_json ELSE '{{}}' END,
                    b.updated_at
             FROM background_tasks b
             JOIN _conv_id_map m ON m.old_id = b.{key_col}
             WHERE NOT EXISTS (SELECT 1 FROM task_checkpoints tc WHERE tc.task_id = m.task_id);
             UPDATE task_checkpoints
             SET cursor_json = (
                 SELECT b.checkpoint_json FROM background_tasks b
                 JOIN _conv_id_map m ON m.old_id = b.{key_col}
                 WHERE m.task_id = task_checkpoints.task_id
             )
             WHERE task_id IN (SELECT task_id FROM _conv_id_map)
               AND (cursor_json = '{{}}' OR cursor_json = '')
               AND EXISTS (
                   SELECT 1 FROM background_tasks b
                   JOIN _conv_id_map m ON m.old_id = b.{key_col}
                   WHERE m.task_id = task_checkpoints.task_id
                     AND json_valid(b.checkpoint_json)
                     AND json_type(b.checkpoint_json) = 'object'
                     AND b.checkpoint_json <> '{{}}'
               );"
        ))?;
        verify_bidirectional_except_in(
            tx,
            "curation_tasks",
            &format!(
                "SELECT m.task_id, b.params_json, b.summary_json, b.active_ms
                 FROM background_tasks b JOIN _conv_id_map m ON m.old_id = b.{key_col}"
            ),
            "SELECT task_id, params_json, summary_json, active_ms FROM curation_tasks",
        )?;
    }

    if table_exists_in(tx, "factor_curation_runs")?
        && !has_column_in(tx, "factor_curation_runs", "curation_task_id")?
    {
        let has_seq_table: bool = tx
            .prepare("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='sqlite_sequence'")?
            .exists([])?;
        if has_seq_table {
            tx.execute_batch(
                "DROP TABLE IF EXISTS temp._curation_run_seq;
                 CREATE TEMP TABLE _curation_run_seq AS
                 SELECT seq FROM sqlite_sequence WHERE name='factor_curation_runs';",
            )?;
        }
        tx.execute_batch(
            "DROP TABLE IF EXISTS factor_curation_runs_new;
             CREATE TABLE factor_curation_runs_new (
                 id                 INTEGER PRIMARY KEY AUTOINCREMENT,
                 mode               TEXT NOT NULL CHECK (mode IN ('incremental','full_rebuild')),
                 status             TEXT NOT NULL DEFAULT 'completed' CHECK (status IN ('running','completed','failed')),
                 curation_version   INTEGER NOT NULL,
                 stock_anchor_range TEXT NOT NULL,
                 etf_anchor_range   TEXT,
                 stock_fp_hash      TEXT NOT NULL,
                 etf_fp_hash        TEXT,
                 scanned_from_id    INTEGER NOT NULL,
                 scanned_to_id      INTEGER NOT NULL,
                 scanned_count      INTEGER NOT NULL,
                 kept_count         INTEGER NOT NULL,
                 dup_count          INTEGER NOT NULL,
                 low_quality_count  INTEGER NOT NULL,
                 elapsed_ms         INTEGER NOT NULL,
                 detail_json        TEXT NOT NULL,
                 error_message      TEXT,
                 started_at         TEXT NOT NULL,
                 finished_at        TEXT,
                 seed_run_id        INTEGER REFERENCES study_seed_runs(task_id),
                 curation_task_id   INTEGER REFERENCES curation_tasks(task_id),
                 CHECK (seed_run_id IS NULL OR curation_task_id IS NULL)
             );
             INSERT INTO factor_curation_runs_new(
                 id, mode, status, curation_version, stock_anchor_range, etf_anchor_range,
                 stock_fp_hash, etf_fp_hash, scanned_from_id, scanned_to_id, scanned_count,
                 kept_count, dup_count, low_quality_count, elapsed_ms, detail_json,
                 error_message, started_at, finished_at, seed_run_id, curation_task_id
             )
             SELECT
                 id, mode, status, curation_version, stock_anchor_range, etf_anchor_range,
                 stock_fp_hash, etf_fp_hash, scanned_from_id, scanned_to_id, scanned_count,
                 kept_count, dup_count, low_quality_count, elapsed_ms, detail_json,
                 error_message, started_at, finished_at, seed_run_id, NULL
             FROM factor_curation_runs;
             DROP TABLE factor_curation_runs;
             ALTER TABLE factor_curation_runs_new RENAME TO factor_curation_runs;",
        )?;
        if has_seq_table {
            tx.execute_batch(
                "UPDATE sqlite_sequence
                 SET seq = max(seq, coalesce((SELECT seq FROM temp._curation_run_seq), 0))
                 WHERE name = 'factor_curation_runs';
                 DROP TABLE IF EXISTS temp._curation_run_seq;",
            )?;
        }
        // Backfill curation_task_id ONLY from verifiable checkpoint wave/last_run_id evidence.
        tx.execute_batch(
            "UPDATE factor_curation_runs
             SET curation_task_id = (
                 SELECT tc.task_id
                 FROM task_checkpoints tc
                 JOIN curation_tasks ct ON ct.task_id = tc.task_id
                 WHERE json_valid(tc.cursor_json)
                   AND (
                       json_extract(tc.cursor_json, '$.wave.run_id') = factor_curation_runs.id
                       OR json_extract(tc.cursor_json, '$.last_run_id') = factor_curation_runs.id
                   )
                 ORDER BY tc.task_id DESC
                 LIMIT 1
             )
             WHERE seed_run_id IS NULL
               AND curation_task_id IS NULL
               AND EXISTS (
                   SELECT 1
                   FROM task_checkpoints tc
                   JOIN curation_tasks ct ON ct.task_id = tc.task_id
                   WHERE json_valid(tc.cursor_json)
                     AND (
                         json_extract(tc.cursor_json, '$.wave.run_id') = factor_curation_runs.id
                         OR json_extract(tc.cursor_json, '$.last_run_id') = factor_curation_runs.id
                     )
               );",
        )?;
    }

    if has_bg {
        tx.execute_batch(
            "DROP INDEX IF EXISTS idx_background_tasks_status_id;
             DROP INDEX IF EXISTS idx_background_tasks_kind_status;
             DROP TABLE background_tasks;
             DROP TABLE IF EXISTS temp._conv_id_map;",
        )?;
    }
    Ok(())
}

fn backfill_missing_segment_evals(tx: &Transaction<'_>) -> Result<()> {
    if !table_exists_in(tx, "studies")?
        || !table_exists_in(tx, "study_segments")?
        || !table_exists_in(tx, "study_factors")?
        || !table_exists_in(tx, "factors")?
        || !table_exists_in(tx, "study_segment_evals")?
    {
        return Ok(());
    }
    let missing: Vec<(i64, i32, i64)> = tx
        .prepare(
            "SELECT DISTINCT s.id, seg.seq,
                    coalesce((SELECT max(r.task_id) FROM study_combine_runs r WHERE r.study_id = s.id), 0)
             FROM studies s
             JOIN study_segments seg ON seg.study_id = s.id AND seg.seq <= s.current_segment_seq
             JOIN study_factors sf ON sf.study_id = s.id AND sf.status = 'accepted'
             JOIN factors f ON f.id = sf.factor_id AND f.kind IN ('lgbm', 'linear')
             WHERE s.status = 'active'
               AND seg.seq > coalesce(
                   (SELECT min(sse0.segment_seq) FROM study_segment_evals sse0
                    WHERE sse0.study_id = s.id AND sse0.factor_id = f.id),
                   (SELECT min(sp.segment_seq) FROM study_phases sp
                    WHERE sp.study_id = s.id AND sp.phase_kind = 'factor_combine'),
                   1
               )
               AND NOT EXISTS (
                   SELECT 1 FROM study_segment_evals sse
                   WHERE sse.study_id = s.id
                     AND sse.factor_id = f.id
                     AND sse.segment_seq = seg.seq
               )
               AND NOT EXISTS (
                   SELECT 1 FROM study_segment_eval_tasks se
                   JOIN tasks t ON t.task_id = se.task_id
                   WHERE se.study_id = s.id
                     AND se.segment_seq = seg.seq
                     AND t.status IN ('queued','running','pausing','paused','cancelling')
               )
             ORDER BY s.id, seg.seq",
        )?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if missing.is_empty() {
        return Ok(());
    }
    let stamp = crate::store::now();
    for (study_id, segment_seq, after_combine) in missing {
        let factor_ids: Vec<i64> = tx
            .prepare(
                "SELECT f.id
                 FROM study_factors sf
                 JOIN factors f ON f.id = sf.factor_id
                 WHERE sf.study_id = ?1 AND sf.status = 'accepted' AND f.kind IN ('lgbm', 'linear')
                   AND NOT EXISTS (
                       SELECT 1 FROM study_segment_evals sse
                       WHERE sse.study_id = ?1 AND sse.factor_id = f.id AND sse.segment_seq = ?2
                   )
                 ORDER BY f.id",
            )?
            .query_map(params![study_id, segment_seq], |r| r.get(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        if factor_ids.is_empty() {
            continue;
        }
        let task_id = qsuite_storage::tasks::TaskStore::create_task_in(
            tx,
            qsuite_storage::tasks::TaskKind::SegmentEval,
            &format!("样本段 #{segment_seq} 组合模型补评"),
            Some(study_id),
            qsuite_storage::tasks::TaskPriority::Normal,
            None,
            &stamp,
        )?;
        tx.execute(
            "UPDATE tasks SET stage='样本段补评', progress_total=?1, progress_unit='模型' WHERE task_id=?2",
            params![factor_ids.len() as i64, task_id],
        )?;
        tx.execute(
            "INSERT INTO study_segment_eval_tasks(task_id, study_id, segment_seq, after_combine_task_id, factor_ids_json, consecutive_failures)
             VALUES(?1, ?2, ?3, ?4, ?5, 0)",
            params![
                task_id,
                study_id,
                segment_seq,
                after_combine,
                serde_json::to_string(&factor_ids)?
            ],
        )?;
    }
    Ok(())
}
