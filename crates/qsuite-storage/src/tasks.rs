mod migration;
mod types;
mod writes;
use crate::{Result, StorageError, sqlite::SqlitePool};
pub use migration::migrate_task_schema;
use rusqlite::{OptionalExtension, Transaction, params};
pub use types::*;

#[derive(Clone, Debug)]
pub struct TaskStore {
    pool: SqlitePool,
}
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
        tx.execute("INSERT INTO tasks(kind,title,study_id,priority,source_task_id,status,created_at,enqueued_at,updated_at) VALUES(?1,?2,?3,?4,?5,'queued',?6,?6,?6)",params![kind,title,study,priority,source,now])?;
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
        let max_factor_evals = (max_active_tasks / 2).clamp(1, 8);
        Self::claim_next_task_with_quotas_in(tx, max_active_tasks, max_factor_evals, now)
    }
    pub fn claim_next_task_with_quotas_in(
        tx: &Transaction<'_>,
        max_active_tasks: u32,
        max_active_factor_evals: u32,
        now: &str,
    ) -> Result<Option<TaskRecord>> {
        Ok(tx.query_row(
            "UPDATE tasks SET status='running',started_at=coalesce(started_at,?1),updated_at=?1,run_epoch=run_epoch+1,state_version=state_version+1
             WHERE task_id=(
                SELECT task_id FROM tasks
                WHERE status='queued'
                  AND (
                    kind <> 'factor_eval'
                    OR (SELECT count(*) FROM tasks WHERE kind='factor_eval' AND status IN ('running','pausing','cancelling')) < ?3
                  )
                ORDER BY priority DESC,enqueued_at ASC,task_id ASC LIMIT 1
             )
             AND (SELECT count(*) FROM tasks WHERE status IN ('running','pausing','cancelling'))<?2 RETURNING *",
            params![now, max_active_tasks, max_active_factor_evals],
            TaskRecord::from_row,
        ).optional()?)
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
        if !tx.prepare("SELECT 1 FROM tasks WHERE task_id=? AND run_epoch=? AND status IN ('running','pausing')")?.exists([id,epoch])?{return Err(StorageError::TaskConflict(id))}
        let prev = Self::get_checkpoint_in(tx, id)?;
        if prev
            .as_ref()
            .is_some_and(|p| p.commit_seq == value.commit_seq)
        {
            return Ok(false);
        }
        if prev.map_or(0, |p| p.commit_seq).checked_add(1) != Some(value.commit_seq) {
            return Err(StorageError::TaskConflict(id));
        }
        Self::write_checkpoint_in(tx, value)?;
        Ok(true)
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
