use super::{Store, decode_error, json_field, many, now};
use crate::{
    BackgroundTask, BackgroundTaskCounts, BackgroundTaskFilter, BackgroundTaskKind,
    BackgroundTaskPage, BackgroundTaskStatus, Checkpoint, CurationParams, JobsError, Result,
    WaveBase,
};
use qsuite_factor_store::{CurationRunMode, CurationRunRecord, FactorStore};
use rusqlite::{Connection, OptionalExtension, Row, Transaction, params};
use serde_json::json;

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
        "SELECT * FROM background_tasks WHERE task_id=?",
        [id],
        task_row,
    )
    .optional()?
    .ok_or(JobsError::NotFound("background task"))
}

fn require_available(tx: &Transaction<'_>, include_paused: bool) -> Result<()> {
    if tx
        .prepare(
            "SELECT 1 FROM background_tasks WHERE kind='factor_curation'
        AND (status IN ('queued','running') OR (?1 AND status='paused'))",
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

impl Store {
    pub(crate) fn has_running_curation(&self) -> Result<bool> {
        Ok(self
            .pool
            .read()
            .prepare("SELECT 1 FROM factor_curation_runs WHERE status='running'")?
            .exists([])?)
    }

    pub(crate) fn list_active_background_tasks(&self) -> Result<Vec<BackgroundTask>> {
        many(
            &self.pool.read(),
            "SELECT * FROM background_tasks WHERE status IN ('queued','running') ORDER BY task_id",
            [],
            task_row,
        )
    }

    pub(crate) fn active_background_tasks(&self) -> Result<u64> {
        Ok(self.pool.read().query_row(
            "SELECT count(*) FROM background_tasks WHERE status IN ('queued','running')",
            [],
            |r| r.get(0),
        )?)
    }

    pub(crate) fn background_checkpoint(&self, id: i64) -> Result<Checkpoint> {
        Ok(self.pool.read().query_row(
            "SELECT checkpoint_json FROM background_tasks WHERE task_id=?",
            [id],
            |row| json_field(row, "checkpoint_json"),
        )?)
    }

    pub(crate) fn get_background_task(&self, id: i64) -> Result<BackgroundTask> {
        get(&self.pool.read(), id)
    }

    pub(crate) fn list_background_tasks(
        &self,
        filter: Option<BackgroundTaskFilter>,
        kind: Option<BackgroundTaskKind>,
        limit: u32,
        offset: u64,
    ) -> Result<BackgroundTaskPage> {
        let reader = self.pool.read();
        let tx = reader.unchecked_transaction()?;
        let kind = kind.map(|k| k.to_string());
        let status = filter.map(|f| f.to_string());
        let counts = tx.query_row(
            "SELECT count(*), count(*) FILTER (WHERE status IN ('queued','running')),
            count(*) FILTER (WHERE status='paused'), count(*) FILTER (WHERE status='completed'),
            count(*) FILTER (WHERE status='failed'), count(*) FILTER (WHERE status='cancelled')
            FROM background_tasks WHERE ?1 IS NULL OR kind=?1",
            [&kind],
            |r| {
                Ok(BackgroundTaskCounts {
                    total: r.get(0)?,
                    active: r.get(1)?,
                    paused: r.get(2)?,
                    completed: r.get(3)?,
                    failed: r.get(4)?,
                    cancelled: r.get(5)?,
                })
            },
        )?;
        let predicate = "(?1 IS NULL OR kind=?1) AND (?2 IS NULL OR status=?2 OR (?2='active' AND status IN ('queued','running')))";
        let total = tx.query_row(
            &format!("SELECT count(*) FROM background_tasks WHERE {predicate}"),
            params![kind, status],
            |r| r.get(0),
        )?;
        let items = many(
            &tx,
            &format!(
                "SELECT * FROM background_tasks WHERE {predicate} ORDER BY task_id DESC LIMIT ?3 OFFSET ?4"
            ),
            params![
                kind,
                status,
                limit.min(1000),
                i64::try_from(offset).unwrap_or(i64::MAX)
            ],
            task_row,
        )?;
        Ok(BackgroundTaskPage {
            items,
            total,
            counts,
        })
    }

    pub(crate) fn start_direct_curation(&self, mode: CurationRunMode) -> Result<CurationRunRecord> {
        self.pool.write_tx(move |tx| {
            require_available(tx, false)?;
            Ok(FactorStore::start_curation_run_in(tx, mode)?)
        })
    }

    pub(crate) fn queue_curation(
        &self,
        options: CurationParams,
        total: usize,
    ) -> Result<BackgroundTask> {
        self.pool.write_tx(move |tx| {
            require_available(tx, true)?;
            let title = match options.mode {
                CurationRunMode::FullRebuild => "因子库全量重刷",
                CurationRunMode::Incremental => "因子库增量治理",
            };
            let summary = json!({"mode":options.mode,"kept_count":0,"dup_count":0,"low_quality_count":0,"detail":{}});
            use qsuite_storage::tasks::{TaskKind, TaskPriority, TaskStore};
            let task_id = TaskStore::create_task_in(
                tx, TaskKind::Curation,title,None, TaskPriority::Normal, None, &now(),
            )?;
            tx.execute("INSERT INTO background_tasks(task_id,kind,title,status,stage,progress_total,params_json,checkpoint_json,summary_json,created_at,updated_at)
                VALUES (?7,'factor_curation',?1,'queued','排队等待执行',?2,?3,?4,?5,?6,?6)",
                params![title, total, serde_json::to_string(&options)?, serde_json::to_string(&Checkpoint::default())?, summary.to_string(), now(),task_id])?;
            get(tx, tx.last_insert_rowid())
        })
    }

    pub(crate) fn transition_background_task(
        &self,
        id: i64,
        next: BackgroundTaskStatus,
    ) -> Result<BackgroundTask> {
        use BackgroundTaskStatus::*;
        self.pool.write_tx(move |tx| {
            let current = get(tx, id)?;
            let stage = match (current.status, next) {
                (Queued, Paused) => "已暂停",
                (Queued | Paused, Cancelled) => "已取消",
                (Paused | Failed, Queued) => {
                    require_available(tx, false)?;
                    "排队等待续跑"
                }
                _ => return Err(JobsError::Conflict(format!("cannot transition background task from {} to {next}", current.status))),
            };
            let time = now();
            tx.execute("UPDATE background_tasks SET status=?,stage=?,error_message=NULL,finished_at=?,updated_at=? WHERE task_id=?",
                params![next.to_string(), stage, (next == Cancelled).then_some(&time), time, id])?;
            get(tx, id)
        })
    }

    pub fn recover_running_background_tasks(&self) -> Result<usize> {
        self.pool.write_tx(|tx| Ok(tx.execute("UPDATE background_tasks SET status='queued', stage='服务重启待自动续跑',updated_at=? WHERE status='running'", [now()])?))
    }

    pub(crate) fn claim_background_task(&self) -> Result<Option<(BackgroundTask, Checkpoint)>> {
        self.pool.write_tx(|tx| Ok(tx.query_row("UPDATE background_tasks SET status='running',started_at=coalesce(started_at,?1),
            stage='准备锚定行情面板',updated_at=?1,error_message=NULL
            WHERE task_id=(SELECT task_id FROM background_tasks WHERE status='queued' ORDER BY task_id LIMIT 1) RETURNING *",
            [now()], |r| Ok((task_row(r)?, json_field(r,"checkpoint_json")?))).optional()?))
    }

    pub(crate) fn reset_background_curation(&self, id: i64) -> Result<()> {
        self.pool.write_tx(move |tx| {
            FactorStore::reset_curation_in(tx)?;
            let initialized = Checkpoint { initialized:true, wave:None };
            if tx.execute("UPDATE background_tasks SET checkpoint_json=?,updated_at=? WHERE task_id=? AND status='running'",
                params![serde_json::to_string(&initialized)?, now(), id])? != 1 {
                return Err(JobsError::Conflict("inactive background task".into()));
            }
            Ok(())
        })
    }

    pub(crate) fn start_background_wave(&self, task: BackgroundTask) -> Result<i64> {
        self.pool.write_tx(move |tx| {
            let run = FactorStore::start_curation_run_in(tx, CurationRunMode::Incremental)?;
            let checkpoint = Checkpoint {
                initialized: true,
                wave: Some(WaveBase {
                    run_id: run.id,
                    done: task.progress_done,
                    active_ms: task.active_ms,
                    summary: serde_json::from_value(task.summary.clone())?,
                }),
            };
            save_task(tx, task, Some(checkpoint))?;
            Ok(run.id)
        })
    }

    pub(crate) fn save_background_task(
        &self,
        task: BackgroundTask,
        checkpoint: Option<Checkpoint>,
    ) -> Result<()> {
        self.pool
            .write_tx(move |tx| save_task(tx, task, checkpoint))
    }
}

fn save_task(
    tx: &Transaction<'_>,
    task: BackgroundTask,
    checkpoint: Option<Checkpoint>,
) -> Result<()> {
    let time = now();
    let terminal = matches!(
        task.status,
        BackgroundTaskStatus::Completed
            | BackgroundTaskStatus::Failed
            | BackgroundTaskStatus::Cancelled
    );
    let updated = tx.execute("UPDATE background_tasks SET status=?, stage=?, progress_done=?, progress_total=?,
        summary_json=?, active_ms=?, error_message=?, finished_at=?, updated_at=?, checkpoint_json=coalesce(?, checkpoint_json)
        WHERE task_id=? AND status='running'",
        params![task.status.to_string(),task.stage,task.progress_done,task.progress_total,task.summary.to_string(),
            task.active_ms,task.error_message,terminal.then_some(&time),time,checkpoint.map(|c| serde_json::to_string(&c)).transpose()?,task.id])?;
    if updated != 1 {
        return Err(JobsError::Conflict("inactive background task".into()));
    }
    Ok(())
}
