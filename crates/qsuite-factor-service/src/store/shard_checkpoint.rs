use super::*;
use qsuite_storage::blobs::validate_sha256;
use qsuite_storage::tasks::{TaskCheckpoint, TaskKind, TaskStore};
use serde_json::Value;

pub const SHARD_CHECKPOINT_KEY: &str = "shard_checkpoint";

#[derive(Debug, Clone)]
pub struct ShardCheckpointState {
    pub run_epoch: i64,
    pub snapshot_ref: Option<String>,
    pub payload: Option<Value>,
}

fn base_cursor_json(tx: &Transaction<'_>, task_id: i64, kind: TaskKind) -> Result<String> {
    let raw: String = match kind {
        TaskKind::Gru => tx.query_row(
            "SELECT json_object('mining_arena_id',mining_arena_id,'segment',segment_seq,'config_hash',config_hash,'trials_total',trials_total)
             FROM gru_mining_runs WHERE task_id=?1",
            [task_id],
            |r| r.get(0),
        )?,
        TaskKind::Combine => tx.query_row(
            "SELECT json_object('segment',segment_seq,'inputs',input_factor_ids_json,'config',combine_config_json)
             FROM study_combine_runs WHERE task_id=?1",
            [task_id],
            |r| r.get(0),
        )?,
        _ => {
            return Err(FactorServiceError::InvalidInput(format!(
                "shard checkpoint unsupported for task kind {kind:?}"
            )));
        }
    };
    Ok(raw)
}

fn table_exists(conn: &Connection, name: &str) -> Result<bool> {
    Ok(conn
        .prepare_cached("SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?1")?
        .exists([name])?)
}

impl FactorService {
    pub fn load_shard_checkpoint(&self, task_id: i64) -> Result<Option<ShardCheckpointState>> {
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(None);
        };
        if !table_exists(&conn, "tasks")? || !table_exists(&conn, "task_checkpoints")? {
            return Ok(None);
        }
        let row: Option<(i64, Option<String>, Option<String>)> = conn
            .query_row(
                "SELECT t.run_epoch, tc.snapshot_ref, tc.cursor_json
                 FROM tasks t
                 LEFT JOIN task_checkpoints tc ON tc.task_id = t.task_id
                 WHERE t.task_id = ?1",
                [task_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .optional()?;
        let Some((run_epoch, snapshot_ref, cursor_json)) = row else {
            return Ok(None);
        };
        let payload = cursor_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .and_then(|v| {
                v.as_object()
                    .and_then(|obj| obj.get(SHARD_CHECKPOINT_KEY).cloned())
            });
        Ok(Some(ShardCheckpointState {
            run_epoch,
            snapshot_ref,
            payload,
        }))
    }

    pub fn save_shard_checkpoint(
        &self,
        task_id: i64,
        run_epoch: i64,
        payload: Option<&Value>,
    ) -> Result<bool> {
        self.write_tx(|tx| {
            let Some(task) = TaskStore::get_task_in(tx, task_id)? else {
                return Ok(false);
            };
            if task.run_epoch != run_epoch
                || !matches!(
                    task.status,
                    qsuite_storage::tasks::TaskStatus::Running
                        | qsuite_storage::tasks::TaskStatus::Pausing
                )
                || !matches!(task.kind, TaskKind::Gru | TaskKind::Combine)
            {
                return Ok(false);
            }
            let base = base_cursor_json(tx, task_id, task.kind)?;
            let mut obj = match serde_json::from_str::<Value>(&base)? {
                Value::Object(map) => map,
                _ => {
                    return Err(FactorServiceError::Storage(
                        "shard checkpoint base cursor must be a JSON object".into(),
                    ));
                }
            };
            if let Some(p) = payload {
                obj.insert(SHARD_CHECKPOINT_KEY.to_owned(), p.clone());
            }
            let prev = TaskStore::get_checkpoint_in(tx, task_id)?;
            let next_seq = prev.as_ref().map_or(1, |p| p.commit_seq + 1);
            let cp = TaskCheckpoint {
                task_id,
                schema_version: 1,
                commit_seq: next_seq,
                snapshot_ref: None,
                cursor_json: serde_json::to_string(&Value::Object(obj))?,
                artifact_refs: None,
                updated_at: now(),
            };
            Ok(TaskStore::upsert_checkpoint_in(tx, run_epoch, &cp)?)
        })
    }
}

pub fn active_shard_checkpoint_blob_hashes_in(conn: &Connection) -> Result<BTreeSet<String>> {
    let mut hashes = BTreeSet::new();
    if !table_exists(conn, "tasks")? || !table_exists(conn, "task_checkpoints")? {
        return Ok(hashes);
    }
    let mut stmt = conn.prepare(
        "SELECT tc.cursor_json
         FROM task_checkpoints tc
         JOIN tasks t ON t.task_id = tc.task_id
         WHERE t.kind IN ('gru', 'combine')
           AND t.status IN ('queued', 'running', 'pausing', 'paused', 'cancelling')",
    )?;
    let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
    for row in rows {
        let raw = row?;
        let Ok(cursor) = serde_json::from_str::<Value>(&raw) else {
            continue;
        };
        let Some(completed) = cursor
            .get(SHARD_CHECKPOINT_KEY)
            .and_then(|sc| sc.get("completed"))
            .and_then(Value::as_object)
        else {
            continue;
        };
        for entry in completed.values() {
            for field in ["model_sha256", "signal_sha256"] {
                if let Some(sha) = entry.get(field).and_then(Value::as_str) {
                    let lower = sha.to_ascii_lowercase();
                    if validate_sha256(&lower).is_ok() {
                        hashes.insert(lower);
                    }
                }
            }
        }
    }
    Ok(hashes)
}
