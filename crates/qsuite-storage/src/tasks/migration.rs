use crate::{Result, StorageError};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior};

const TABLES: [(&str, &str); 6] = [
    ("jobs", "mining"),
    ("background_tasks", "curation"),
    ("study_seed_runs", "seed"),
    ("study_combine_runs", "combine"),
    ("backtest_tasks", "backtest"),
    ("gru_mining_runs", "gru"),
];

pub fn migrate_task_schema(db: &mut Connection) -> Result<()> {
    let enabled: bool = db.pragma_query_value(None, "foreign_keys", |r| r.get(0))?;
    db.pragma_update(None, "foreign_keys", false)?;
    let result = (|| {
        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let exists = tx
            .prepare("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='tasks'")?
            .exists([])?;
        if !exists {
            tx.execute_batch(include_str!("schema.sql"))?;
        }
        let mut changed = !exists;
        let tracked = tx
            .prepare("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='schema_migrations'")?
            .exists([])?;
        if tracked && tx.prepare("SELECT namespace FROM schema_migrations WHERE namespace IN ('jobs','factor') GROUP BY namespace HAVING max(version)<13 AND (namespace='jobs' OR max(version)>=11)")?.exists([])? {
            return Err(StorageError::TaskMigration("open with qsuited to finish legacy jobs and factor migrations before assigning global task IDs".into()));
        }
        for (table, kind) in TABLES {
            if !tx
                .prepare("SELECT 1 FROM pragma_table_info(?) WHERE name='id' AND pk=1")?
                .exists([table])?
            {
                continue;
            }
            if !changed {
                validate(&tx)?;
            }
            changed = true;
            rebuild(&tx, table, kind)?;
        }
        if tx
            .prepare("SELECT 1 FROM pragma_table_info('study_seed_runs') WHERE name='task_id'")?
            .exists([])?
        {
            tx.execute_batch("DROP INDEX IF EXISTS idx_study_seed_runs_one_active;
                CREATE TABLE IF NOT EXISTS study_seed_inputs(
                    task_id INTEGER PRIMARY KEY REFERENCES study_seed_runs(task_id) ON DELETE CASCADE,
                    candidate_ids_json TEXT NOT NULL,
                    end_date TEXT NOT NULL
                );")?;
        }
        if tx
            .prepare("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='study_factor_sets'")?
            .exists([])?
        {
            tx.execute_batch(
                "CREATE TABLE IF NOT EXISTS study_factor_set_tasks (
                task_id INTEGER PRIMARY KEY REFERENCES tasks(task_id) ON DELETE CASCADE,
                study_id INTEGER NOT NULL REFERENCES studies(id) ON DELETE CASCADE,
                set_id INTEGER NOT NULL REFERENCES study_factor_sets(id) ON DELETE CASCADE,
                segment_seq INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_study_factor_set_tasks_set
                ON study_factor_set_tasks(set_id, task_id DESC);
            CREATE TABLE IF NOT EXISTS study_factor_set_inputs (
                task_id INTEGER NOT NULL REFERENCES study_factor_set_tasks(task_id) ON DELETE CASCADE,
                seq INTEGER NOT NULL,
                factor_id INTEGER NOT NULL,
                PRIMARY KEY (task_id, seq)
            );
            CREATE UNIQUE INDEX IF NOT EXISTS idx_study_factor_set_inputs_factor
                ON study_factor_set_inputs(task_id, factor_id);",
            )?;
        }
        if tx
            .prepare("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='studies'")?
            .exists([])?
            && tx
                .prepare("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='factors'")?
                .exists([])?
        {
            tx.execute_batch(
                "CREATE TABLE IF NOT EXISTS study_factor_eval_tasks (
                task_id             INTEGER PRIMARY KEY REFERENCES tasks(task_id) ON DELETE CASCADE,
                study_id            INTEGER NOT NULL REFERENCES studies(id) ON DELETE CASCADE,
                segment_seq         INTEGER NOT NULL,
                factor_id           INTEGER REFERENCES factors(id) ON DELETE SET NULL,
                target_kind         TEXT    NOT NULL CHECK (target_kind IN ('expr', 'lgbm', 'gru')),
                request_json        TEXT    NOT NULL,
                result_summary_json TEXT,
                created_at          TEXT    NOT NULL,
                updated_at          TEXT    NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_study_factor_eval_tasks_study
                ON study_factor_eval_tasks(study_id, segment_seq, task_id DESC);",
            )?;
        }
        tx.execute_batch(
            "CREATE UNIQUE INDEX IF NOT EXISTS idx_tasks_one_active_seed_per_study
                ON tasks(study_id)
                WHERE kind = 'seed'
                  AND study_id IS NOT NULL
                  AND status IN ('queued', 'running', 'pausing', 'cancelling');
            CREATE INDEX IF NOT EXISTS idx_tasks_study_active_kind
                ON tasks(study_id, kind)
                WHERE study_id IS NOT NULL
                  AND status IN ('queued', 'running', 'pausing', 'cancelling');",
        )?;
        if upgrade_background_tasks_statuses(&tx)? {
            changed = true;
        }
        if changed {
            validate(&tx)?;
        }
        tx.commit()?;
        Ok(())
    })();
    db.pragma_update(None, "foreign_keys", enabled)?;
    result
}

fn validate(tx: &Transaction<'_>) -> Result<()> {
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

fn quoted(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}
fn rebuild(tx: &Transaction<'_>, table: &str, kind: &str) -> Result<()> {
    let columns = tx
        .prepare("SELECT name FROM pragma_table_info(?) ORDER BY cid")?
        .query_map([table], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let has = |name: &str| columns.iter().any(|c| c == name);
    let mut fields = Vec::new();
    for (target, source) in [
        ("study_id", "study_id"),
        ("started_at", "started_at"),
        ("finished_at", "finished_at"),
        ("error_message", "error_message"),
        ("stop_reason", "stop_reason"),
        ("stage", "stage"),
        ("stage", "phase"),
        ("progress_done", "progress_done"),
        ("progress_total", "progress_total"),
        ("progress_done", "done_folds"),
        ("progress_total", "total_folds"),
        ("progress_done", "evaluated_count"),
        ("progress_total", "candidates_total"),
        ("progress_done", "trials_completed"),
        ("progress_total", "trials_total"),
    ] {
        if has(source) {
            fields.push((target, source));
        }
    }
    let title = ["title", "target_name", "name"]
        .into_iter()
        .find(|s| has(s))
        .unwrap_or("NULL");
    let status = if has("status") {
        "CASE WHEN b.status='stopped' THEN 'cancelled' ELSE b.status END"
    } else {
        "'queued'"
    };
    let unit = if kind == "gru" { "'试验'" } else { "NULL" };
    let created = if has("created_at") {
        "created_at"
    } else if has("started_at") {
        "started_at"
    } else {
        "CURRENT_TIMESTAMP"
    };
    let updated = if has("updated_at") {
        "updated_at"
    } else {
        created
    };
    let targets = fields
        .iter()
        .map(|(t, _)| format!(",{t}"))
        .collect::<String>();
    let sources = fields
        .iter()
        .map(|(_, s)| format!(",b.{s}"))
        .collect::<String>();
    let key = if table == "jobs" && !tx.prepare("SELECT 1 FROM tasks")?.exists([])? {
        "id"
    } else {
        "(SELECT coalesce(max(task_id),0) FROM tasks)+row_number() OVER(ORDER BY id)"
    };
    tx.execute_batch(&format!("CREATE TEMP TABLE task_map(old_id INTEGER PRIMARY KEY,task_id INTEGER UNIQUE NOT NULL);
 INSERT INTO task_map SELECT id,{key} FROM {table};
 INSERT INTO tasks(task_id,kind,title,priority,status,created_at,enqueued_at,updated_at,run_epoch,progress_unit{targets})
 SELECT m.task_id,'{kind}',coalesce({title},'{kind} #'||b.id),2,{status},{created},{created},{updated},({status}='running'),{unit}{sources}
 FROM {table} b JOIN task_map m ON m.old_id=b.id ORDER BY m.task_id;
 ALTER TABLE {table} RENAME COLUMN id TO task_id;"))?;
    let children=tx.prepare("SELECT s.name,f.\"from\" FROM sqlite_schema s JOIN pragma_foreign_key_list(s.name) f WHERE s.type='table' AND f.\"table\"=? AND coalesce(f.\"to\",'task_id')='task_id'")?.query_map([table],|r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?)))?.collect::<rusqlite::Result<Vec<_>>>()?;
    for (child, col) in children {
        let child = quoted(&child);
        let col = quoted(&col);
        let orphan=tx.query_row(&format!("SELECT {col} FROM {child} WHERE {col} IS NOT NULL AND {col} NOT IN (SELECT old_id FROM task_map) LIMIT 1"),[],|r|r.get::<_,i64>(0)).optional()?;
        if let Some(id) = orphan {
            return Err(StorageError::TaskMigration(format!(
                "{child}.{col} -> {table} missing {id}"
            )));
        }
        if tx
            .prepare("SELECT 1 FROM task_map WHERE old_id<>task_id")?
            .exists([])?
        {
            tx.execute_batch(&format!("UPDATE {child} SET {col}=-{col} WHERE {col} IS NOT NULL;
 UPDATE {child} SET {col}=(SELECT task_id FROM task_map WHERE old_id=-{child}.{col}) WHERE {col} IS NOT NULL;"))?;
        }
    }
    let ddl: String = tx.query_row(
        "SELECT sql FROM sqlite_schema WHERE type='table' AND name=?",
        [table],
        |r| r.get(0),
    )?;
    let objects=tx.prepare("SELECT sql FROM sqlite_schema WHERE tbl_name=? AND type IN ('index','trigger') AND sql IS NOT NULL")?.query_map([table],|r|r.get::<_,String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
    let (prefix, rest) = ddl
        .split_once('(')
        .ok_or_else(|| StorageError::TaskMigration(ddl.clone()))?;
    let (_, tail) = rest
        .split_once(',')
        .ok_or_else(|| StorageError::TaskMigration(ddl.clone()))?;
    if columns[0] != "id" {
        return Err(StorageError::TaskMigration(ddl));
    }
    let cols = columns[1..]
        .iter()
        .map(|c| quoted(c))
        .collect::<Vec<_>>()
        .join(",");
    tx.execute_batch(&format!("CREATE TEMP TABLE task_copy AS SELECT {cols},task_id AS old_id FROM {table};
 DROP TABLE {table};
 {prefix}(task_id INTEGER PRIMARY KEY REFERENCES tasks(task_id),{tail};
 INSERT INTO {table}(task_id,{cols}) SELECT m.task_id,{cols} FROM task_copy b JOIN task_map m USING(old_id);
 DROP TABLE task_copy; DROP TABLE task_map;"))?;
    for sql in objects {
        tx.execute_batch(&sql)?;
    }
    if has("status") && has("updated_at") {
        let sync = fields
            .iter()
            .map(|(t, s)| format!(",{t}=NEW.{s}"))
            .collect::<String>();
        tx.execute_batch(&format!("CREATE TRIGGER init_{table}_task AFTER INSERT ON {table} BEGIN
 UPDATE tasks SET updated_at=NEW.updated_at{sync} WHERE task_id=NEW.task_id;
 END;
 CREATE TRIGGER sync_{table}_task AFTER UPDATE ON {table} BEGIN
 UPDATE tasks SET status=CASE WHEN NEW.status='stopped' THEN 'cancelled' ELSE NEW.status END,updated_at=NEW.updated_at,
 state_version=state_version+(NEW.status<>OLD.status),
 run_epoch=run_epoch+(NEW.status='running' AND OLD.status<>'running'),
 enqueued_at=CASE WHEN NEW.status='queued' AND OLD.status<>'queued' THEN NEW.updated_at ELSE enqueued_at END{sync}
 WHERE task_id=NEW.task_id AND status=CASE WHEN OLD.status='stopped' THEN 'cancelled' ELSE OLD.status END; END;"))?;
        let timestamps = ["started_at", "finished_at", "stop_reason", "error_message"]
            .into_iter()
            .filter(|name| has(name))
            .map(|name| format!(",{name}=NEW.{name}"))
            .collect::<String>();
        let sync_statuses = if table == "background_tasks" {
            "'queued','running','pausing','paused','cancelling','cancelled','completed','failed'"
        } else {
            "'queued','running','completed','failed','cancelled'"
        };
        tx.execute_batch(&format!(
            "CREATE TRIGGER sync_task_{table} AFTER UPDATE OF status ON tasks
            WHEN NEW.kind='{kind}' AND NEW.status IN ({sync_statuses})
            BEGIN
              UPDATE {table} SET status=NEW.status, updated_at=NEW.updated_at{timestamps}
              WHERE task_id=NEW.task_id AND status<>NEW.status;
            END;"
        ))?;
    }
    Ok(())
}

fn upgrade_background_tasks_statuses(tx: &Transaction<'_>) -> Result<bool> {
    let Some(ddl): Option<String> = tx
        .query_row(
            "SELECT sql FROM sqlite_schema WHERE type='table' AND name='background_tasks'",
            [],
            |r| r.get(0),
        )
        .optional()?
    else {
        return Ok(false);
    };
    if !tx
        .prepare("SELECT 1 FROM pragma_table_info('background_tasks') WHERE name='task_id'")?
        .exists([])?
    {
        return Ok(false);
    }
    let needs_table_upgrade = ddl.contains("CHECK")
        && ddl.contains("active_ms")
        && (!ddl.contains("'pausing'") || !ddl.contains("'cancelling'"));
    if needs_table_upgrade {
        let objects = tx
            .prepare(
                "SELECT sql FROM sqlite_schema
                 WHERE tbl_name='background_tasks' AND type IN ('index','trigger')
                   AND name <> 'sync_task_background_tasks' AND sql IS NOT NULL",
            )?
            .query_map([], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        tx.execute_batch(
            "CREATE TEMP TABLE bg_copy AS SELECT * FROM background_tasks;
             DROP TABLE background_tasks;
             CREATE TABLE background_tasks (
                 task_id         INTEGER PRIMARY KEY REFERENCES tasks(task_id),
                 kind            TEXT NOT NULL,
                 title           TEXT NOT NULL,
                 status          TEXT NOT NULL CHECK (status IN ('queued', 'running', 'pausing', 'paused', 'cancelling', 'completed', 'failed', 'cancelled')),
                 stage           TEXT NOT NULL DEFAULT '',
                 progress_done   INTEGER NOT NULL DEFAULT 0,
                 progress_total  INTEGER NOT NULL DEFAULT 0,
                 params_json     TEXT NOT NULL DEFAULT '{}',
                 checkpoint_json TEXT NOT NULL DEFAULT '{}',
                 summary_json    TEXT NOT NULL DEFAULT '{}',
                 error_message   TEXT,
                 active_ms       INTEGER NOT NULL DEFAULT 0,
                 created_at      TEXT NOT NULL,
                 started_at      TEXT,
                 finished_at     TEXT,
                 updated_at      TEXT NOT NULL
             );
             INSERT INTO background_tasks SELECT * FROM bg_copy;
             DROP TABLE bg_copy;",
        )?;
        for sql in objects {
            tx.execute_batch(&sql)?;
        }
    }
    let trigger_sql: Option<String> = tx
        .query_row(
            "SELECT sql FROM sqlite_schema WHERE type='trigger' AND name='sync_task_background_tasks'",
            [],
            |r| r.get(0),
        )
        .optional()?;
    if needs_table_upgrade
        || trigger_sql
            .as_deref()
            .is_some_and(|sql| !sql.contains("'pausing'") || !sql.contains("'cancelling'"))
    {
        tx.execute_batch(
            "DROP TRIGGER IF EXISTS sync_task_background_tasks;
             CREATE TRIGGER sync_task_background_tasks AFTER UPDATE OF status ON tasks
             WHEN NEW.kind='curation' AND NEW.status IN ('queued','running','pausing','paused','cancelling','completed','failed','cancelled')
             BEGIN
               UPDATE background_tasks
               SET status=NEW.status, updated_at=NEW.updated_at, started_at=NEW.started_at, finished_at=NEW.finished_at, error_message=NEW.error_message
               WHERE task_id=NEW.task_id AND status<>NEW.status;
             END;",
        )?;
        return Ok(true);
    }
    Ok(false)
}
