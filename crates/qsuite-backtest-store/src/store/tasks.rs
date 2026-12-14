use super::{BacktestStore, Result, now};
use crate::{
    BacktestStoreError as Error,
    types::{json_column, text_column},
    workbench::*,
};
use rusqlite::{Connection, OptionalExtension, Row, Transaction, TransactionBehavior, params};
use serde::Deserialize;

const SELECT: &str = "SELECT t.*, s.name AS strategy_name, b.build_seq, b.artifact_rel_path
             FROM backtest_tasks t
             JOIN strategies s ON s.id=t.strategy_id
             JOIN strategy_builds b ON b.id=t.strategy_build_id";

fn row(r: &Row<'_>) -> rusqlite::Result<BacktestTaskRecord> {
    Ok(BacktestTaskRecord {
        id: r.get("id")?,
        study_id: r.get("study_id")?,
        segment_seq: r.get("segment_seq")?,
        name: r.get("name")?,
        strategy_id: r.get("strategy_id")?,
        strategy_name: r.get("strategy_name")?,
        strategy_build_id: r.get("strategy_build_id")?,
        build_seq: r.get("build_seq")?,
        artifact_rel_path: r.get("artifact_rel_path")?,
        status: text_column(r, "status", |v| {
            BacktestTaskStatus::deserialize(serde::de::value::StrDeserializer::<
                serde::de::value::Error,
            >::new(v))
        })?,
        request: json_column(r, "request_json")?,
        run_id: r.get("run_id")?,
        error_message: r.get("error_message")?,
        created_at: r.get("created_at")?,
        started_at: r.get("started_at")?,
        finished_at: r.get("finished_at")?,
        updated_at: r.get("updated_at")?,
    })
}

fn task(db: &Connection, id: i64) -> Result<BacktestTaskRecord> {
    db.query_row(&format!("{SELECT} WHERE t.id=?"), [id], row)
        .optional()?
        .ok_or_else(|| Error::NotFound(format!("task {id}")))
}
impl BacktestStore {
    pub fn create_backtest_task(
        &self,
        study: i64,
        segment: i32,
        name: Option<&str>,
        strategy: i64,
        build: i64,
        request: &BacktestTaskRequest,
    ) -> Result<BacktestTaskRecord> {
        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
        let sql = "INSERT INTO backtest_tasks (
                study_id, segment_seq, name, strategy_id, strategy_build_id,
                status, request_json, created_at, updated_at
             )
             SELECT ?1, ?2, ?3, ?4, ?5,'queued', ?6, ?7, ?7
             FROM strategy_builds
             WHERE strategy_id=?4
             AND id=?5";
        if tx.execute(
            sql,
            params![
                study,
                segment,
                name,
                strategy,
                build,
                serde_json::to_string(request)?,
                now()
            ],
        )? == 0
        {
            return Err(Error::NotFound(format!(
                "build {build} for strategy {strategy}"
            )));
        }
        let created = task(&tx, tx.last_insert_rowid())?;
        tx.commit()?;
        Ok(created)
    }

    pub fn get_backtest_task(&self, id: i64) -> Result<BacktestTaskRecord> {
        task(&self.conn, id)
    }

    pub fn get_backtest_task_in_study(
        &self,
        study: i64,
        max: i32,
        id: i64,
    ) -> Result<BacktestTaskRecord> {
        self.conn
            .query_row(
                &format!("{SELECT} WHERE t.study_id=? AND t.segment_seq<=? AND t.id=?"),
                params![study, max, id],
                row,
            )
            .optional()?
            .ok_or_else(|| Error::NotFound(format!("task {id}")))
    }

    pub fn list_backtest_tasks_in_study(
        &self,
        study: i64,
        max: i32,
        segment: Option<i32>,
        limit: usize,
    ) -> Result<Vec<BacktestTaskRecord>> {
        Ok(self
            .conn
            .prepare(&format!(
                "{SELECT}
             WHERE t.study_id=?1
             AND t.segment_seq<=?2
             AND (?3 IS NULL OR t.segment_seq=?3)
             ORDER BY t.id DESC LIMIT ?4"
            ))?
            .query_map(params![study, max, segment, limit], row)?
            .collect::<rusqlite::Result<_>>()?)
    }

    pub fn count_active_backtest_tasks_in_study(&self, study: i64) -> Result<usize> {
        Ok(self.conn.query_row(
            "SELECT count(*)
             FROM backtest_tasks
             WHERE study_id=?
             AND status IN ('queued','running')",
            [study],
            |r| r.get(0),
        )?)
    }

    pub fn claim_next_queued_backtest_task(&self) -> Result<Option<BacktestTaskRecord>> {
        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
        let id = tx
            .query_row(
                "UPDATE backtest_tasks
             SET status='running', started_at=?1, updated_at=?1
             WHERE id=(SELECT id
             FROM backtest_tasks
             WHERE status='queued'
             ORDER BY id LIMIT 1)
             RETURNING id",
                [now()],
                |r| r.get(0),
            )
            .optional()?;
        let result = id.map(|id| task(&tx, id)).transpose()?;
        tx.commit()?;
        Ok(result)
    }
    fn finish_task(
        &self,
        id: i64,
        run: Option<i64>,
        error: Option<&str>,
    ) -> Result<BacktestTaskRecord> {
        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
        let current = task(&tx, id)?;
        if current.status != BacktestTaskStatus::Running {
            return Err(Error::Conflict(format!("task {id} is not running")));
        }
        if let Some(run) = run
            && !tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM backtest_runs
             WHERE id=?
             AND study_id=?
             AND segment_seq=?
             AND strategy_build_id=?
             AND strategy_id=?)",
                params![
                    run,
                    current.study_id,
                    current.segment_seq,
                    current.strategy_build_id,
                    current.strategy_id
                ],
                |r| r.get::<_, bool>(0),
            )?
        {
            return Err(Error::InvalidInput(format!(
                "run {run} does not match task {id}"
            )));
        }
        let status = if run.is_some() { "completed" } else { "failed" };
        tx.execute(
            "UPDATE backtest_tasks
             SET status=?1, run_id=?2, error_message=?3, finished_at=?4, updated_at=?4
             WHERE id=?5",
            params![status, run, error, now(), id],
        )?;
        let updated = task(&tx, id)?;
        tx.commit()?;
        Ok(updated)
    }

    pub fn complete_backtest_task(&self, id: i64, run: i64) -> Result<BacktestTaskRecord> {
        self.finish_task(id, Some(run), None)
    }

    pub fn fail_backtest_task(&self, id: i64, error: &str) -> Result<BacktestTaskRecord> {
        self.finish_task(id, None, Some(error))
    }

    pub fn cancel_backtest_task(&self, id: i64) -> Result<Option<BacktestTaskRecord>> {
        let tx = Transaction::new_unchecked(&self.conn, TransactionBehavior::Immediate)?;
        tx.execute(
            "UPDATE backtest_tasks
             SET status='cancelled', finished_at=?1, updated_at=?1
             WHERE id=?2
             AND status IN ('queued','running')",
            params![now(), id],
        )?;
        let updated = match task(&tx, id) {
            Ok(record) if record.status == BacktestTaskStatus::Cancelled => Some(record),
            Ok(_) => return Err(Error::Conflict(format!("task {id} already finished"))),
            Err(Error::NotFound(_)) => None,
            Err(e) => return Err(e),
        };
        tx.commit()?;
        Ok(updated)
    }

    pub fn cancel_active_backtest_tasks_in_study(
        &self,
        study: i64,
        reason: &str,
    ) -> Result<Vec<i64>> {
        let mut ids = self
            .conn
            .prepare(
                "UPDATE backtest_tasks
             SET status='cancelled', finished_at=?1, updated_at=?1, error_message=?2
             WHERE study_id=?3
             AND status IN ('queued','running')
             RETURNING id",
            )?
            .query_map(params![now(), reason, study], |r| r.get(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        ids.sort_unstable();
        Ok(ids)
    }

    pub fn recover_interrupted_backtest_tasks(&self, reason: &str) -> Result<usize> {
        Ok(self.conn.execute(
            "UPDATE backtest_tasks
             SET status='failed', finished_at=?1, updated_at=?1, error_message=?2
             WHERE status='running'",
            params![now(), reason],
        )?)
    }
}
