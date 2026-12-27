use crate::{
    Result, StorageError,
    sqlite::{self, Migration},
};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use std::path::Path;

const NAMESPACE: &str = "tasks";
pub const TASK_MIGRATIONS: &[Migration] = &[
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 1,
        name: "init_tasks",
        sql: include_str!("schema.sql"),
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 2,
        name: "task_submitted_by",
        sql: "ALTER TABLE tasks ADD COLUMN submitted_by TEXT;",
    },
    Migration {
        disable_foreign_keys: false,
        namespace: NAMESPACE,
        version: 3,
        name: "normalize_wait_reason_and_curation_stage",
        sql: "UPDATE tasks SET wait_reason='worker' WHERE wait_reason IN ('waiting_for_workers','capacity','data_fetch');
UPDATE tasks SET wait_reason='memory' WHERE wait_reason='memory_pressure';
UPDATE tasks SET wait_reason='provider' WHERE wait_reason='等待模型请求额度';
UPDATE tasks SET wait_reason=NULL, wait_started_at=NULL WHERE status != 'running' AND (wait_reason IS NOT NULL OR wait_started_at IS NOT NULL);
UPDATE tasks SET stage = (SELECT te.stage FROM task_events te WHERE te.task_id = tasks.task_id AND te.stage IS NOT NULL AND te.stage NOT IN ('', '等待算力节点接入') ORDER BY te.event_id DESC LIMIT 1) WHERE stage = '等待算力节点接入';",
    },
];

const LEGACY_TABLES: [&str; 6] = [
    "jobs",
    "background_tasks",
    "study_seed_runs",
    "study_combine_runs",
    "backtest_tasks",
    "gru_mining_runs",
];

pub fn migrate_task_schema(db: &mut Connection) -> Result<()> {
    sqlite::migrate(db, NAMESPACE, TASK_MIGRATIONS)
}

/// Opens a SQLite database at `path` and migrates the `tasks` namespace up to `version`.
pub fn open_tasks_at_version(path: impl AsRef<Path>, version: i64) -> Result<Connection> {
    sqlite::open_at_version(path, NAMESPACE, TASK_MIGRATIONS, version)
}

pub fn table_exists_in(tx: &Transaction<'_>, name: &str) -> Result<bool> {
    Ok(tx
        .prepare("SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?")?
        .exists([name])?)
}

pub fn has_column_in(tx: &Transaction<'_>, table: &str, column: &str) -> Result<bool> {
    Ok(tx
        .prepare("SELECT 1 FROM pragma_table_info(?) WHERE name=?")?
        .exists(params![table, column])?)
}

/// Drops all 18 legacy bidirectional sync triggers, 5 fake checkpoint triggers, and the 3
/// old task->child pause/cancel triggers prior to single-source-of-truth convergence.
pub fn drop_legacy_task_triggers_in(tx: &Transaction<'_>) -> Result<()> {
    let mut sql = String::new();
    for table in LEGACY_TABLES {
        sql.push_str(&format!(
            "DROP TRIGGER IF EXISTS init_{table}_task;
             DROP TRIGGER IF EXISTS sync_{table}_task;
             DROP TRIGGER IF EXISTS sync_task_{table};"
        ));
    }
    for trigger in [
        "checkpoint_background_tasks",
        "checkpoint_jobs",
        "checkpoint_study_seed_runs",
        "checkpoint_gru_mining_runs",
        "checkpoint_study_combine_runs",
        "task_pause_curation",
        "task_cancel_curation",
        "task_cancel_seed",
    ] {
        sql.push_str(&format!("DROP TRIGGER IF EXISTS {trigger};"));
    }
    tx.execute_batch(&sql)?;
    Ok(())
}

/// Ensures every row in `table` maps to a row in `tasks` and populates `TEMP TABLE _conv_id_map`.
///
/// Returns `true` when legacy `id` keys were newly allocated into `tasks`, or `false` when
/// `table` already used `task_id` (and parent rows were reconciled in place).
#[allow(clippy::too_many_arguments)]
pub fn ensure_global_task_ids_in(
    tx: &Transaction<'_>,
    table: &str,
    kind: &str,
    title_expr: &str,
    study_expr: &str,
    status_expr: &str,
    stage_expr: &str,
    done_expr: &str,
    total_expr: &str,
    unit_expr: &str,
    stop_reason_expr: &str,
    error_expr: &str,
    created_expr: &str,
    started_expr: &str,
    finished_expr: &str,
    updated_expr: &str,
) -> Result<bool> {
    tx.execute_batch(
        "DROP TABLE IF EXISTS temp._conv_id_map;
         CREATE TEMP TABLE _conv_id_map(
             old_id  INTEGER PRIMARY KEY,
             task_id INTEGER UNIQUE NOT NULL
         );",
    )?;
    let has_id = has_column_in(tx, table, "id")?;
    let has_task_id = has_column_in(tx, table, "task_id")?;
    if has_id && !has_task_id {
        let key_expr = if table == "jobs" && !tx.prepare("SELECT 1 FROM tasks")?.exists([])? {
            "b.id"
        } else {
            "(SELECT coalesce(max(task_id),0) FROM tasks)+row_number() OVER(ORDER BY b.id)"
        };
        tx.execute_batch(&format!(
            "INSERT INTO _conv_id_map(old_id, task_id)
             SELECT b.id, {key_expr} FROM {table} b;
             INSERT INTO tasks(
                 task_id, kind, title, study_id, priority, status, stage,
                 progress_done, progress_total, progress_unit, run_epoch,
                 stop_reason, error_message, created_at, enqueued_at,
                 started_at, finished_at, updated_at
             )
             SELECT
                 m.task_id, '{kind}', coalesce({title_expr}, '{kind} #'||b.id), {study_expr},
                 2, ({status_expr}), {stage_expr},
                 coalesce({done_expr}, 0), {total_expr}, {unit_expr},
                 CASE WHEN ({status_expr})='running' THEN 1 ELSE 0 END,
                 {stop_reason_expr}, {error_expr},
                 coalesce({created_expr}, CURRENT_TIMESTAMP),
                 coalesce({created_expr}, CURRENT_TIMESTAMP),
                 {started_expr}, {finished_expr},
                 coalesce({updated_expr}, {created_expr}, CURRENT_TIMESTAMP)
             FROM {table} b
             JOIN _conv_id_map m ON m.old_id = b.id
             ORDER BY m.task_id;"
        ))?;
        return Ok(true);
    }
    if !has_task_id {
        return Err(StorageError::TaskMigration(format!(
            "table {table} has neither id nor task_id primary key"
        )));
    }
    let orphan: Option<i64> = tx
        .query_row(
            &format!(
                "SELECT b.task_id FROM {table} b
                 LEFT JOIN tasks t ON t.task_id = b.task_id
                 WHERE t.task_id IS NULL LIMIT 1"
            ),
            [],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(id) = orphan {
        return Err(StorageError::TaskMigration(format!(
            "{table}.task_id={id} missing parent row in tasks"
        )));
    }
    if has_column_in(tx, table, "status")? {
        // Record non-transitional child/parent status conflicts before dropping child status columns.
        tx.execute_batch(&format!(
            "INSERT INTO task_events(task_id, run_epoch, event_kind, from_status, to_status, detail_json, created_at)
             SELECT t.task_id, t.run_epoch, 'migration_reconcile', ({status_expr}), t.status,
                    json_object('table', '{table}', 'reason', 'parent_status_authoritative'),
                    t.updated_at
             FROM {table} b
             JOIN tasks t ON t.task_id = b.task_id
             WHERE ({status_expr}) <> t.status
               AND NOT (
                   t.status IN ('pausing', 'paused', 'cancelling')
                   AND ({status_expr}) IN ('queued', 'running')
               );"
        ))?;
    }
    // Backfill only NULL parent metadata from child rows; never overwrite existing parent state.
    tx.execute_batch(&format!(
        "UPDATE tasks
         SET started_at = coalesce(tasks.started_at, (SELECT {started_expr} FROM {table} b WHERE b.task_id = tasks.task_id)),
             finished_at = coalesce(tasks.finished_at, (SELECT {finished_expr} FROM {table} b WHERE b.task_id = tasks.task_id)),
             stop_reason = coalesce(tasks.stop_reason, (SELECT {stop_reason_expr} FROM {table} b WHERE b.task_id = tasks.task_id)),
             error_message = coalesce(tasks.error_message, (SELECT {error_expr} FROM {table} b WHERE b.task_id = tasks.task_id)),
             stage = coalesce(tasks.stage, (SELECT {stage_expr} FROM {table} b WHERE b.task_id = tasks.task_id)),
             progress_unit = coalesce(tasks.progress_unit, (SELECT {unit_expr} FROM {table} b WHERE b.task_id = tasks.task_id)),
             progress_total = coalesce(tasks.progress_total, (SELECT {total_expr} FROM {table} b WHERE b.task_id = tasks.task_id)),
             progress_done = CASE WHEN tasks.progress_done = 0 THEN coalesce((SELECT {done_expr} FROM {table} b WHERE b.task_id = tasks.task_id), 0) ELSE tasks.progress_done END
         WHERE task_id IN (SELECT task_id FROM {table});
         INSERT INTO _conv_id_map(old_id, task_id)
         SELECT task_id, task_id FROM {table};"
    ))?;
    Ok(false)
}

pub fn verify_foreign_keys_in(tx: &Transaction<'_>) -> Result<()> {
    let mut stmt = tx.prepare("PRAGMA foreign_key_check")?;
    let issues = stmt
        .query_map([], |r| {
            Ok(format!(
                "{} row {:?} -> {}",
                r.get::<_, String>(0)?,
                r.get::<_, Option<i64>>(1)?,
                r.get::<_, String>(2)?
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if !issues.is_empty() {
        return Err(StorageError::TaskMigration(issues.join(", ")));
    }
    Ok(())
}

pub fn verify_bidirectional_except_in(
    tx: &Transaction<'_>,
    label: &str,
    query_a: &str,
    query_b: &str,
) -> Result<()> {
    let a_minus_b: bool = tx.query_row(
        &format!("SELECT EXISTS({query_a} EXCEPT {query_b})"),
        [],
        |r| r.get(0),
    )?;
    let b_minus_a: bool = tx.query_row(
        &format!("SELECT EXISTS({query_b} EXCEPT {query_a})"),
        [],
        |r| r.get(0),
    )?;
    if a_minus_b || b_minus_a {
        return Err(StorageError::TaskMigration(format!(
            "bidirectional EXCEPT mismatch for {label} (a_minus_b={a_minus_b}, b_minus_a={b_minus_a})"
        )));
    }
    Ok(())
}
