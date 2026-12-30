mod migration;
mod types;
mod writes;
use crate::{Result, StorageError, sqlite::SqlitePool};
pub use migration::{
    TASK_MIGRATIONS, drop_legacy_task_triggers_in, ensure_global_task_ids_in, has_column_in,
    migrate_task_schema, open_tasks_at_version, table_exists_in, verify_bidirectional_except_in,
    verify_foreign_keys_in,
};
use rusqlite::{OptionalExtension, Transaction, params};
use std::collections::HashSet;
pub use types::*;

fn normalize_hex_manifest_id(raw: &str) -> Result<String> {
    if raw.len() == 64 && raw.bytes().all(|b| b.is_ascii_hexdigit()) {
        Ok(raw.to_ascii_lowercase())
    } else {
        Err(StorageError::InvalidSnapshotPin(format!(
            "expected 64-char hex manifest id, got {raw:?}"
        )))
    }
}

#[derive(Clone, Debug)]
pub struct TaskStore {
    pool: SqlitePool,
}

const UNBOUND_MARKET_TASK: &str = "tasks.kind IN ('backtest','factor_eval')
    AND NOT EXISTS (SELECT 1 FROM task_checkpoints c
                    WHERE c.task_id=tasks.task_id AND c.snapshot_ref IS NOT NULL)";

/// Stable task-event detail for a blocked first snapshot. The task can still be
/// queued (no running wait projection or execution slot at that point).
pub const MARKET_LOCK_WAIT: &str = r#"{"wake_on":"market_read_lock"}"#;

impl TaskStore {
    pub fn from_pool(pool: SqlitePool) -> Self {
        Self { pool }
    }
    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }
    pub fn create_task_in(
        tx: &Transaction<'_>,
        kind: TaskKind,
        title: &str,
        study: Option<i64>,
        priority: TaskPriority,
        source: Option<i64>,
        now: &str,
    ) -> rusqlite::Result<i64> {
        Self::create_task_with_submitter_in(tx, kind, title, study, priority, source, None, now)
    }
    #[allow(clippy::too_many_arguments)]
    pub fn create_task_with_submitter_in(
        tx: &Transaction<'_>,
        kind: TaskKind,
        title: &str,
        study: Option<i64>,
        priority: TaskPriority,
        source: Option<i64>,
        submitted_by: Option<&str>,
        now: &str,
    ) -> rusqlite::Result<i64> {
        tx.execute(
            "INSERT INTO tasks(kind,title,study_id,priority,source_task_id,submitted_by,status,created_at,enqueued_at,updated_at) VALUES(?1,?2,?3,?4,?5,?6,'queued',?7,?7,?7)",
            params![kind, title, study, priority, source, submitted_by, now],
        )?;
        Ok(tx.last_insert_rowid())
    }
    pub fn get_task_in(tx: &Transaction<'_>, id: i64) -> Result<Option<TaskRecord>> {
        Ok(tx
            .query_row(
                "SELECT * FROM tasks WHERE task_id=?",
                [id],
                TaskRecord::from_row,
            )
            .optional()?)
    }
    pub fn list_tasks_in(
        tx: &Transaction<'_>,
        study: Option<i64>,
        kind: Option<TaskKind>,
        status: Option<TaskStatus>,
        before: Option<i64>,
        limit: u32,
    ) -> Result<Vec<TaskRecord>> {
        Self::list_tasks_filtered_in(tx, study, kind, status, before, limit, true)
    }
    pub fn list_tasks_filtered_in(
        tx: &Transaction<'_>,
        study: Option<i64>,
        kind: Option<TaskKind>,
        status: Option<TaskStatus>,
        before: Option<i64>,
        limit: u32,
        include_completed_factor_evals: bool,
    ) -> Result<Vec<TaskRecord>> {
        Ok(tx
            .prepare(
                "SELECT * FROM tasks
                 WHERE (?1 IS NULL OR study_id=?1)
                   AND (?2 IS NULL OR kind=?2)
                   AND (?3 IS NULL OR status=?3)
                   AND (?4 IS NULL OR task_id<?4)
                   AND (?6 OR ?2='factor_eval' OR NOT (kind='factor_eval' AND status='completed'))
                 ORDER BY task_id DESC LIMIT ?5",
            )?
            .query_map(
                params![
                    study,
                    kind,
                    status,
                    before,
                    limit,
                    include_completed_factor_evals
                ],
                TaskRecord::from_row,
            )?
            .collect::<rusqlite::Result<_>>()?)
    }
    pub fn claim_next_task_in(
        tx: &Transaction<'_>,
        max_active_tasks: u32,
        now: &str,
    ) -> Result<Option<TaskRecord>> {
        Self::claim_ready_task_in(tx, max_active_tasks, now, None)
    }

    /// Record the first conflict once per task, including across a restart.
    /// A queued task has no running projection and must not claim an epoch.
    pub fn record_market_waits_in(tx: &Transaction<'_>, now: &str) -> Result<bool> {
        let pending = format!("FROM tasks WHERE status='queued' AND {UNBOUND_MARKET_TASK}");
        if !tx
            .prepare_cached(&format!("SELECT 1 {pending}"))?
            .exists([])?
        {
            return Ok(false);
        }
        tx.execute(
            &format!(
                "INSERT INTO task_events(task_id,run_epoch,event_kind,wait_reason,detail_json,created_at)
                 SELECT tasks.task_id,tasks.run_epoch,'wait','backoff',?1,?2 {pending}
                 AND NOT EXISTS (SELECT 1 FROM task_events e WHERE e.task_id=tasks.task_id
                                 AND e.event_kind='wait' AND e.detail_json=?1)"
            ),
            params![MARKET_LOCK_WAIT, now],
        )?;
        Ok(true)
    }

    /// While a publisher or GC holds the write lock, leave new backtests
    /// and evaluations queued. Expired waits must still reach finalization.
    pub fn claim_ready_task_in(
        tx: &Transaction<'_>,
        max_active_tasks: u32,
        now: &str,
        market_wait_cutoff: Option<&str>,
    ) -> Result<Option<TaskRecord>> {
        let max_factor_evals = (max_active_tasks / 2).clamp(1, 8);
        Self::claim_with_gate_in(
            tx,
            max_active_tasks,
            max_factor_evals,
            now,
            market_wait_cutoff,
        )
    }
    pub fn claim_next_task_with_quotas_in(
        tx: &Transaction<'_>,
        max_active_tasks: u32,
        max_active_factor_evals: u32,
        now: &str,
    ) -> Result<Option<TaskRecord>> {
        Self::claim_with_gate_in(tx, max_active_tasks, max_active_factor_evals, now, None)
    }
    fn claim_with_gate_in(
        tx: &Transaction<'_>,
        max_active_tasks: u32,
        max_active_factor_evals: u32,
        now: &str,
        market_wait_cutoff: Option<&str>,
    ) -> Result<Option<TaskRecord>> {
        let has_seg_eval: bool = tx
            .prepare_cached(
                "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='study_segment_eval_tasks'",
            )?
            .exists([])?;
        let seg_eval_gate = if has_seg_eval {
            "AND (
                kind <> 'segment_eval'
                OR NOT EXISTS (
                    SELECT 1
                    FROM study_segment_eval_tasks se
                    JOIN study_combine_runs r
                      ON r.study_id = se.study_id AND r.task_id <= se.after_combine_task_id
                    JOIN tasks rt ON rt.task_id = r.task_id
                    WHERE se.task_id = tasks.task_id
                      AND rt.status IN ('queued', 'running', 'pausing', 'paused', 'cancelling')
                )
            )"
        } else {
            ""
        };
        let has_seed_runs: bool = tx
            .prepare_cached(
                "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='study_seed_runs'",
            )?
            .exists([])?;
        let seed_curation_gate =
            if has_seed_runs && has_column_in(tx, "study_seed_runs", "curation_task_id")? {
                "AND (
                kind <> 'seed'
                OR NOT EXISTS (
                    SELECT 1 FROM study_seed_runs sr
                    WHERE sr.task_id = tasks.task_id
                      AND sr.curation_task_id IS NOT NULL
                )
            )"
            } else {
                ""
            };
        let sql = format!(
            "UPDATE tasks SET status='running',started_at=coalesce(started_at,?1),updated_at=?1,run_epoch=run_epoch+1,state_version=state_version+1
             WHERE task_id=(
                SELECT task_id FROM tasks
                WHERE status='queued'
                  AND (
                    kind <> 'factor_eval'
                    OR (SELECT count(*) FROM tasks WHERE kind='factor_eval' AND status IN ('running','pausing','cancelling')) < ?3
                  )
                  AND (?4 IS NULL OR NOT ({UNBOUND_MARKET_TASK})
                      OR EXISTS (SELECT 1 FROM task_events e WHERE e.task_id=tasks.task_id
                                 AND e.event_kind='wait' AND e.detail_json=?5 AND e.created_at<=?4))
                  {seg_eval_gate}
                  {seed_curation_gate}
                ORDER BY priority DESC,enqueued_at ASC,task_id ASC LIMIT 1
             )
             AND (SELECT count(*) FROM tasks WHERE status IN ('running','pausing','cancelling'))<?2 RETURNING *"
        );
        Ok(tx
            .query_row(
                &sql,
                params![
                    now,
                    max_active_tasks,
                    max_active_factor_evals,
                    market_wait_cutoff,
                    MARKET_LOCK_WAIT
                ],
                TaskRecord::from_row,
            )
            .optional()?)
    }

    /// Cancels a task following the unified state machine:
    /// `Queued | Paused -> Cancelled`, `Running | Pausing -> Cancelling`,
    /// idempotent on `Cancelling | Cancelled`, and conflicts on terminal `Completed | Failed`.
    pub fn cancel_task_in(
        tx: &Transaction<'_>,
        task_id: i64,
        expected_version: Option<i64>,
        reason: Option<&str>,
        stop_reason: Option<&str>,
        now: &str,
    ) -> Result<TaskRecord> {
        let task = Self::get_task_in(tx, task_id)?.ok_or(StorageError::TaskConflict(task_id))?;
        if expected_version.is_some_and(|v| v != task.state_version) {
            return Err(StorageError::TaskConflict(task_id));
        }
        let next = match task.status {
            TaskStatus::Queued | TaskStatus::Paused => TaskStatus::Cancelled,
            TaskStatus::Running | TaskStatus::Pausing => TaskStatus::Cancelling,
            TaskStatus::Cancelling | TaskStatus::Cancelled => return Ok(task),
            TaskStatus::Completed | TaskStatus::Failed => {
                return Err(StorageError::TaskConflict(task_id));
            }
        };
        let mut updated =
            Self::transition_task_state_in(tx, task_id, task.state_version, next, now)?;
        if reason.is_some() || stop_reason.is_some() {
            updated = tx.query_row(
                "UPDATE tasks
                 SET error_message = coalesce(?1, error_message),
                     stop_reason = coalesce(?2, stop_reason)
                 WHERE task_id = ?3
                 RETURNING *",
                params![reason, stop_reason, task_id],
                TaskRecord::from_row,
            )?;
        }
        Ok(updated)
    }
    pub fn transition_task_state_in(
        tx: &Transaction<'_>,
        id: i64,
        version: i64,
        next: TaskStatus,
        now: &str,
    ) -> Result<TaskRecord> {
        tx.query_row("UPDATE tasks SET status=?1,state_version=state_version+1,updated_at=?2,wait_reason=NULL,wait_started_at=NULL,
 enqueued_at=CASE WHEN ?1='queued' THEN ?2 ELSE enqueued_at END,
 finished_at=CASE WHEN ?1 IN ('completed','failed','cancelled') THEN ?2 ELSE NULL END
 WHERE task_id=?3 AND state_version=?4 AND (
 (status='running' AND ?1 IN ('completed','failed','pausing','cancelling')) OR
 (status='pausing' AND ?1 IN ('paused','cancelling','failed')) OR
 (status='paused' AND ?1 IN ('queued','cancelled')) OR
 (status='queued' AND ?1='cancelled') OR
 (status='cancelling' AND ?1 IN ('cancelled','failed'))) RETURNING *",params![next,now,id,version],TaskRecord::from_row).optional()?.ok_or(StorageError::TaskConflict(id))
    }
    pub fn get_checkpoint_in(tx: &Transaction<'_>, id: i64) -> Result<Option<TaskCheckpoint>> {
        Ok(tx
            .query_row(
                "SELECT * FROM task_checkpoints WHERE task_id=?",
                [id],
                TaskCheckpoint::from_row,
            )
            .optional()?)
    }
    pub fn upsert_checkpoint_in(
        tx: &Transaction<'_>,
        epoch: i64,
        value: &TaskCheckpoint,
    ) -> Result<bool> {
        let id = value.task_id;
        if !tx
            .prepare("SELECT 1 FROM tasks WHERE task_id=? AND run_epoch=? AND status IN ('running','pausing')")?
            .exists([id, epoch])?
        {
            return Err(StorageError::TaskConflict(id));
        }
        let next_snapshot = value
            .snapshot_ref
            .as_deref()
            .map(normalize_hex_manifest_id)
            .transpose()?;
        let prev = Self::get_checkpoint_in(tx, id)?;
        if let (Some(existing), Some(next)) = (
            prev.as_ref().and_then(|p| p.snapshot_ref.as_deref()),
            next_snapshot.as_deref(),
        ) {
            let existing_norm = normalize_hex_manifest_id(existing)?;
            if existing_norm != next {
                return Err(StorageError::TaskConflict(id));
            }
        }
        if prev
            .as_ref()
            .is_some_and(|p| p.commit_seq == value.commit_seq)
        {
            return Ok(false);
        }
        if prev.map_or(0, |p| p.commit_seq).checked_add(1) != Some(value.commit_seq) {
            return Err(StorageError::TaskConflict(id));
        }
        let normalized = TaskCheckpoint {
            snapshot_ref: next_snapshot,
            ..value.clone()
        };
        Self::write_checkpoint_in(tx, &normalized)?;
        Ok(true)
    }

    /// Atomically binds a task's immutable market `manifest_id` snapshot pin.
    ///
    /// Returns the existing pinned ID if already bound, without mutating `commit_seq`.
    pub fn bind_task_snapshot_in(
        tx: &Transaction<'_>,
        task_id: i64,
        run_epoch: i64,
        manifest_id: &str,
        initial_cursor_json: &str,
        now: &str,
    ) -> Result<String> {
        Self::bind_snapshot_in(
            tx,
            task_id,
            run_epoch,
            "running",
            manifest_id,
            initial_cursor_json,
            now,
        )
    }

    /// Protect an input selected at submission from GC while the new task is queued.
    pub fn bind_new_task_snapshot_in(
        tx: &Transaction<'_>,
        task_id: i64,
        manifest_id: &str,
        initial_cursor_json: &str,
        now: &str,
    ) -> Result<()> {
        let bound = Self::bind_snapshot_in(
            tx,
            task_id,
            0,
            "queued",
            manifest_id,
            initial_cursor_json,
            now,
        )?;
        if !bound.eq_ignore_ascii_case(manifest_id) {
            return Err(StorageError::TaskConflict(task_id));
        }
        Ok(())
    }

    fn bind_snapshot_in(
        tx: &Transaction<'_>,
        task_id: i64,
        run_epoch: i64,
        status: &str,
        manifest_id: &str,
        initial_cursor_json: &str,
        now: &str,
    ) -> Result<String> {
        let norm = normalize_hex_manifest_id(manifest_id)?;
        if !tx
            .prepare("SELECT 1 FROM tasks WHERE task_id=?1 AND run_epoch=?2 AND status=?3")?
            .exists(params![task_id, run_epoch, status])?
        {
            return Err(StorageError::TaskConflict(task_id));
        }
        let prev = Self::get_checkpoint_in(tx, task_id)?;
        match prev {
            Some(cp) => {
                if let Some(existing) = cp.snapshot_ref.as_deref() {
                    return normalize_hex_manifest_id(existing);
                }
                tx.execute(
                    "UPDATE task_checkpoints SET snapshot_ref=?1, updated_at=?2
                     WHERE task_id=?3 AND snapshot_ref IS NULL",
                    params![norm, now, task_id],
                )?;
            }
            None => {
                let valid = serde_json::from_str::<serde_json::Value>(initial_cursor_json)
                    .is_ok_and(|v| v.is_object());
                if !valid {
                    return Err(StorageError::InvalidInput(
                        "initial cursor must be a JSON object",
                    ));
                }
                tx.execute(
                    "INSERT INTO task_checkpoints(task_id,schema_version,commit_seq,snapshot_ref,cursor_json,artifact_refs,updated_at)
                     VALUES(?1,1,1,?2,?3,NULL,?4)",
                    params![task_id, norm, initial_cursor_json, now],
                )?;
            }
        }
        let detail = serde_json::json!({ "manifest_id": norm }).to_string();
        tx.execute(
            "INSERT INTO task_events(task_id,run_epoch,event_kind,detail_json,created_at)
             VALUES(?1,?2,'snapshot_bound',?3,?4)",
            params![task_id, run_epoch, detail, now],
        )?;
        Ok(norm)
    }

    /// Returns the set of all manifest IDs persistently pinned by non-terminal tasks.
    ///
    /// Fails closed on unknown task statuses or malformed `snapshot_ref` values.
    pub fn persistent_pinned_manifests_in(tx: &Transaction<'_>) -> Result<HashSet<String>> {
        let unknown: Option<String> = tx
            .query_row(
                "SELECT status FROM tasks
                 WHERE status NOT IN ('queued','running','pausing','paused','cancelling','completed','failed','cancelled')
                 LIMIT 1",
                [],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(status) = unknown {
            return Err(StorageError::InvalidSnapshotPin(format!(
                "unknown task status {status:?}"
            )));
        }
        let mut stmt = tx.prepare(
            "SELECT tc.task_id, tc.snapshot_ref
             FROM tasks t
             JOIN task_checkpoints tc ON tc.task_id = t.task_id
             WHERE t.status IN ('queued','running','pausing','paused','cancelling')
               AND tc.snapshot_ref IS NOT NULL",
        )?;
        let rows = stmt
            .query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let mut pins = HashSet::with_capacity(rows.len());
        for (task_id, raw) in rows {
            let norm = normalize_hex_manifest_id(&raw).map_err(|_| {
                StorageError::InvalidSnapshotPin(format!(
                    "task {task_id} has invalid snapshot_ref {raw:?}"
                ))
            })?;
            pins.insert(norm);
        }
        Ok(pins)
    }
    pub fn delete_checkpoint_in(tx: &Transaction<'_>, id: i64) -> Result<usize> {
        Ok(tx.execute("DELETE FROM task_checkpoints WHERE task_id=?", [id])?)
    }
    pub fn list_task_events_in(
        tx: &Transaction<'_>,
        id: i64,
        after: i64,
        limit: u32,
    ) -> Result<Vec<TaskEvent>> {
        Ok(tx.prepare("SELECT * FROM task_events WHERE task_id=? AND event_id>? ORDER BY event_id LIMIT ?")?.query_map(params![id,after,limit],TaskEvent::from_row)?.collect::<rusqlite::Result<_>>()?)
    }
    pub fn get_compute_cost_stats_in(tx: &Transaction<'_>) -> Result<Vec<ComputeCostStat>> {
        Ok(tx
            .prepare("SELECT * FROM compute_cost_stats ORDER BY compute_kind,cost_version")?
            .query_map([], ComputeCostStat::from_row)?
            .collect::<rusqlite::Result<_>>()?)
    }
    pub fn rollup_worker_metrics_1m_to_1h_in(tx: &Transaction<'_>, before: &str) -> Result<usize> {
        Ok(tx.execute(writes::ROLLUP, [before])?)
    }
    pub fn cleanup_worker_metrics_in(tx: &Transaction<'_>, now: &str) -> Result<usize> {
        let cutoff: String = tx.query_row(
            "SELECT strftime('%Y-%m-%dT%H:00:00Z',?,'-1 day')",
            [now],
            |r| r.get(0),
        )?;
        Self::rollup_worker_metrics_1m_to_1h_in(tx, &cutoff)?;
        Ok(tx.execute("DELETE FROM worker_metrics WHERE (granularity='1m' AND bucket_utc<?1) OR (granularity='1h' AND bucket_utc<strftime('%Y-%m-%dT%H:00:00Z',?2,'-7 days'))",params![cutoff,now])?)
    }
    pub fn upsert_or_resolve_alert_in(tx: &Transaction<'_>, v: &SystemAlert) -> Result<usize> {
        Ok(match v.status.as_str(){
 "resolved"=>tx.execute("UPDATE system_alerts SET status='resolved',resolved_at=coalesce(?4,?5),last_seen_at=?5 WHERE target_kind=?1 AND target_id=?2 AND alert_reason=?3 AND status='active'",params![v.target_kind,v.target_id,v.alert_reason,v.resolved_at,v.last_seen_at])?,
 "active"=>tx.execute("INSERT INTO system_alerts(target_kind,target_id,alert_reason,severity,status,first_seen_at,last_seen_at,detail_json)
 VALUES(?,?,?,?,'active',?,?,?) ON CONFLICT(target_kind,target_id,alert_reason) WHERE status='active' DO UPDATE SET occurrence_count=occurrence_count+1,last_seen_at=excluded.last_seen_at,severity=excluded.severity,detail_json=excluded.detail_json",params![v.target_kind,v.target_id,v.alert_reason,v.severity,v.first_seen_at,v.last_seen_at,v.detail_json])?,
 _=>return Err(rusqlite::Error::InvalidQuery.into())
 })
    }
}
