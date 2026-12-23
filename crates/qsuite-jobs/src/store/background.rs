use super::{Store, decode_error, json_field, now};
use crate::{BackgroundTask, Checkpoint, CurationParams, JobsError, Result, WaveBase};
use qsuite_factor_service::{CurationRunMode, FactorService};
use qsuite_storage::tasks::{TaskKind, TaskPriority, TaskStore};
use rusqlite::{Connection, OptionalExtension, Row, Transaction, params};
use serde_json::json;

const CURATION_SELECT: &str = "SELECT
    ct.task_id, 'factor_curation' AS kind, t.title,
    CASE t.status
        WHEN 'pausing' THEN 'pausing'
        WHEN 'paused' THEN 'paused'
        WHEN 'cancelling' THEN 'cancelling'
        ELSE t.status
    END AS status,
    coalesce(t.stage, '') AS stage,
    t.progress_done,
    coalesce(t.progress_total, 0) AS progress_total,
    ct.params_json, ct.summary_json, t.error_message, ct.active_ms,
    t.created_at, t.started_at, t.finished_at, t.updated_at,
    coalesce(tc.cursor_json, '{}') AS checkpoint_json
    FROM curation_tasks ct
    INNER JOIN tasks t ON t.task_id = ct.task_id
    LEFT JOIN task_checkpoints tc ON tc.task_id = ct.task_id";

fn task_row(row: &Row<'_>) -> rusqlite::Result<BackgroundTask> {
    Ok(BackgroundTask {
        id: row.get("task_id")?,
        kind: row
            .get::<_, String>("kind")?
            .parse()
            .map_err(decode_error)?,
        title: row.get("title")?,
        status: row
            .get::<_, String>("status")?
            .parse()
            .map_err(decode_error)?,
        stage: row.get("stage")?,
        progress_done: row.get("progress_done")?,
        progress_total: row.get("progress_total")?,
        params: json_field(row, "params_json")?,
        summary: json_field(row, "summary_json")?,
        error_message: row.get("error_message")?,
        active_ms: row.get("active_ms")?,
        created_at: row.get("created_at")?,
        started_at: row.get("started_at")?,
        finished_at: row.get("finished_at")?,
        updated_at: row.get("updated_at")?,
    })
}

fn get(db: &Connection, id: i64) -> Result<BackgroundTask> {
    db.query_row(
        &format!("{CURATION_SELECT} WHERE ct.task_id=?"),
        [id],
        task_row,
    )
    .optional()?
    .ok_or(JobsError::NotFound("background task"))
}

fn require_available(tx: &Transaction<'_>, include_paused: bool) -> Result<()> {
    if tx
        .prepare(
            "SELECT 1 FROM tasks WHERE kind='curation'
             AND (status IN ('queued','running','pausing','cancelling') OR (?1 AND status='paused'))",
        )?
        .exists([include_paused])?
        || tx
            .prepare("SELECT 1 FROM factor_curation_runs WHERE status='running'")?
            .exists([])?
    {
        return Err(JobsError::Conflict(
            "factor curation already scheduled".into(),
        ));
    }
    Ok(())
}

fn upsert_checkpoint(
    tx: &Transaction<'_>,
    id: i64,
    checkpoint: &Checkpoint,
    stamp: &str,
) -> Result<()> {
    let cursor_json = serde_json::to_string(checkpoint)?;
    tx.execute(
        "INSERT INTO task_checkpoints(task_id, schema_version, commit_seq, cursor_json, updated_at)
         VALUES(?1, 1, 1, ?2, ?3)
         ON CONFLICT(task_id) DO UPDATE SET
             commit_seq = commit_seq + 1,
             cursor_json = excluded.cursor_json,
             updated_at = excluded.updated_at",
        params![id, cursor_json, stamp],
    )?;
    Ok(())
}

impl Store {
    pub(crate) fn background_checkpoint(&self, id: i64) -> Result<Checkpoint> {
        let raw: Option<String> = self
            .pool
            .read()
            .query_row(
                "SELECT cursor_json FROM task_checkpoints WHERE task_id=?",
                [id],
                |row| row.get(0),
            )
            .optional()?;
        match raw.as_deref().map(str::trim) {
            Some(s) if !s.is_empty() && s != "{}" => Ok(serde_json::from_str(s)?),
            _ => Ok(Checkpoint::default()),
        }
    }

    pub(crate) fn curation_task(&self, id: i64) -> Result<crate::CurationTask> {
        // Read progress and its checkpoint from the same SQLite snapshot.
        let (task, run_id) = self
            .pool
            .read()
            .query_row(
                &format!("{CURATION_SELECT} WHERE ct.task_id=?"),
                [id],
                |row| {
                    let checkpoint: Checkpoint = json_field(row, "checkpoint_json")?;
                    Ok((
                        task_row(row)?,
                        checkpoint
                            .last_run_id
                            .or_else(|| checkpoint.wave.map(|w| w.run_id)),
                    ))
                },
            )
            .optional()?
            .ok_or(JobsError::NotFound("curation task"))?;
        crate::CurationTask::from_task(task, run_id)
    }

    pub(crate) fn get_background_task(&self, id: i64) -> Result<BackgroundTask> {
        get(&self.pool.read(), id)
    }

    pub(crate) fn insert_curation_task_in(
        tx: &Transaction<'_>,
        options: &CurationParams,
        total: i64,
        submitted_by: Option<&str>,
        stamp: &str,
    ) -> Result<i64> {
        let title = match options.mode {
            CurationRunMode::FullRebuild => "因子库全量重刷",
            CurationRunMode::Incremental => "因子库增量治理",
        };
        let summary = json!({"market":options.market.as_str(),"mode":options.mode,"kept_count":0,"dup_count":0,"low_quality_count":0,"detail":{},"anchor_config":{}});
        let task_id = TaskStore::create_task_with_submitter_in(
            tx,
            TaskKind::Curation,
            title,
            None,
            TaskPriority::Normal,
            None,
            submitted_by,
            stamp,
        )?;
        tx.execute(
            "UPDATE tasks SET stage='排队等待执行', progress_total=?1, progress_unit='因子', updated_at=?2
             WHERE task_id=?3",
            params![total, stamp, task_id],
        )?;
        tx.execute(
            "INSERT INTO curation_tasks(task_id, params_json, summary_json, active_ms)
             VALUES(?1, ?2, ?3, 0)",
            params![
                task_id,
                serde_json::to_string(options)?,
                summary.to_string()
            ],
        )?;
        upsert_checkpoint(tx, task_id, &Checkpoint::default(), stamp)?;
        Ok(task_id)
    }

    pub(crate) fn queue_curation_with_submitter(
        &self,
        options: CurationParams,
        total: usize,
        submitted_by: Option<&str>,
    ) -> Result<BackgroundTask> {
        self.pool.write_tx(move |tx| {
            require_available(tx, true)?;
            let stamp = now();
            let task_id =
                Self::insert_curation_task_in(tx, &options, total as i64, submitted_by, &stamp)?;
            get(tx, task_id)
        })
    }

    pub(crate) fn reset_background_curation(
        &self,
        id: i64,
        market: qsuite_core::MarketDomain,
    ) -> Result<()> {
        self.pool.write_tx(move |tx| {
            let active: bool = tx
                .prepare("SELECT 1 FROM tasks WHERE task_id=? AND status='running'")?
                .exists([id])?;
            if !active {
                return Err(JobsError::Conflict("inactive background task".into()));
            }
            FactorService::reset_curation_in(tx, Some(market))?;
            let initialized = Checkpoint {
                initialized: true,
                wave: None,
                last_run_id: None,
            };
            upsert_checkpoint(tx, id, &initialized, &now())?;
            Ok(())
        })
    }

    pub(crate) fn start_background_wave(
        &self,
        task: BackgroundTask,
        market: qsuite_core::MarketDomain,
    ) -> Result<i64> {
        self.pool.write_tx(move |tx| {
            let run = FactorService::start_curation_run_for_task_in(
                tx,
                task.id,
                market,
                CurationRunMode::Incremental,
            )?;
            let checkpoint = Checkpoint {
                initialized: true,
                wave: Some(WaveBase {
                    run_id: run.id,
                    done: task.progress_done,
                    active_ms: task.active_ms,
                    summary: serde_json::from_value(task.summary.clone())?,
                }),
                last_run_id: Some(run.id),
            };
            save_task(tx, task, Some(checkpoint), false)?;
            Ok(run.id)
        })
    }

    pub(crate) fn save_background_task(
        &self,
        task: BackgroundTask,
        checkpoint: Option<Checkpoint>,
    ) -> Result<()> {
        self.pool
            .write_tx(move |tx| save_task(tx, task, checkpoint, false))
    }

    pub(crate) fn finalize_background_task(
        &self,
        task: BackgroundTask,
        checkpoint: Option<Checkpoint>,
    ) -> Result<()> {
        self.pool
            .write_tx_finalizing(move |tx| save_task(tx, task, checkpoint, true))
    }
}

fn save_task(
    tx: &Transaction<'_>,
    task: BackgroundTask,
    checkpoint: Option<Checkpoint>,
    finalizing: bool,
) -> Result<()> {
    let time = now();
    let sql = if finalizing {
        "UPDATE tasks SET stage=?1, progress_done=?2, progress_total=?3, progress_unit='因子',
         error_message=?4, updated_at=?5
         WHERE task_id=?6 AND status IN ('running','pausing','cancelling')"
    } else {
        "UPDATE tasks SET stage=?1, progress_done=?2, progress_total=?3, progress_unit='因子',
         error_message=?4, updated_at=?5
         WHERE task_id=?6 AND status='running'"
    };
    let updated = tx.execute(
        sql,
        params![
            task.stage,
            task.progress_done as i64,
            task.progress_total as i64,
            task.error_message,
            &time,
            task.id
        ],
    )?;
    if updated != 1 {
        return Err(JobsError::Conflict("inactive background task".into()));
    }
    tx.execute(
        "UPDATE curation_tasks SET summary_json=?1, active_ms=?2 WHERE task_id=?3",
        params![task.summary.to_string(), task.active_ms, task.id],
    )?;
    if let Some(cp) = checkpoint {
        upsert_checkpoint(tx, task.id, &cp, &time)?;
    }
    Ok(())
}
