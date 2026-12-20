use super::{BacktestStore, Result, now};
use crate::{
    BacktestStoreError as Error,
    types::{json_column, optional_json_column, text_column},
    workbench::*,
};
use rusqlite::{Connection, OptionalExtension, Row, params};
use serde::Deserialize;

const SELECT: &str =
    "SELECT t.*, s.name AS strategy_name, b.build_seq, b.source_sha256 AS build_source_sha256,
            tk.stage AS task_stage, tk.progress_done AS task_progress_done,
            tk.progress_total AS task_progress_total, br.timing_json AS run_timing_json
             FROM backtest_tasks t
             JOIN strategies s ON s.id=t.strategy_id
             JOIN strategy_builds b ON b.id=t.strategy_build_id
             LEFT JOIN tasks tk ON tk.task_id=t.task_id
             LEFT JOIN backtest_runs br ON br.id=t.run_id";

fn row(r: &Row<'_>) -> rusqlite::Result<BacktestTaskRecord> {
    Ok(BacktestTaskRecord {
        id: r.get("task_id")?,
        study_id: r.get("study_id")?,
        segment_seq: r.get("segment_seq")?,
        name: r.get("name")?,
        strategy_id: r.get("strategy_id")?,
        strategy_name: r.get("strategy_name")?,
        strategy_build_id: r.get("strategy_build_id")?,
        build_seq: r.get("build_seq")?,
        build_source_sha256: r.get("build_source_sha256")?,
        status: text_column(r, "status", |v| {
            BacktestTaskStatus::deserialize(serde::de::value::StrDeserializer::<
                serde::de::value::Error,
            >::new(v))
        })?,
        request: json_column(r, "request_json")?,
        run_id: r.get("run_id")?,
        error_message: r.get("error_message")?,
        stage: r.get("task_stage")?,
        progress_done: r.get("task_progress_done")?,
        progress_total: r.get("task_progress_total")?,
        timing: optional_json_column(r, "run_timing_json")?,
        created_at: r.get("created_at")?,
        started_at: r.get("started_at")?,
        finished_at: r.get("finished_at")?,
        updated_at: r.get("updated_at")?,
    })
}

fn task(db: &Connection, id: i64) -> Result<BacktestTaskRecord> {
    db.query_row(&format!("{SELECT} WHERE t.task_id=?"), [id], row)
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
        self.pool.write_tx(|tx| {
            Self::create_backtest_task_in(tx, study, segment, name, strategy, build, request)
        })
    }
    pub fn create_backtest_task_in(
        tx: &rusqlite::Transaction<'_>,
        study: i64,
        segment: i32,
        name: Option<&str>,
        strategy: i64,
        build: i64,
        request: &BacktestTaskRequest,
    ) -> Result<BacktestTaskRecord> {
        use qsuite_storage::tasks::{TaskKind, TaskPriority, TaskStore};
        if request.phase.is_some() && let Some(label) = name
            && tx.query_row("SELECT EXISTS(SELECT 1 FROM backtest_runs WHERE name=?1)
                    OR EXISTS(SELECT 1 FROM backtest_tasks WHERE name=?1 AND status IN ('queued','running'))",
                    [label], |row|row.get::<_,bool>(0))? {
                return Err(Error::Conflict(format!("相位名称 {label} 已占用")));
            }
        let task_id = TaskStore::create_task_in(
            tx,
            TaskKind::Backtest,
            name.unwrap_or("回测"),
            Some(study),
            TaskPriority::Normal,
            None,
            &now(),
        )?;
        let sql = "INSERT INTO backtest_tasks (task_id,
                study_id, segment_seq, name, strategy_id, strategy_build_id,
                status, request_json, created_at, updated_at
             )
             SELECT ?8,?1, ?2, ?3, ?4, ?5,'queued', ?6, ?7, ?7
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
                now(),
                task_id
            ],
        )? == 0
        {
            return Err(Error::NotFound(format!(
                "build {build} for strategy {strategy}"
            )));
        }
        task(tx, tx.last_insert_rowid())
    }

    pub fn get_backtest_task(&self, id: i64) -> Result<BacktestTaskRecord> {
        task(&self.pool.read(), id)
    }

    pub fn get_backtest_task_in_study(
        &self,
        study: i64,
        max: i32,
        id: i64,
    ) -> Result<BacktestTaskRecord> {
        self.pool
            .read()
            .query_row(
                &format!("{SELECT} WHERE t.study_id=? AND t.segment_seq<=? AND t.task_id=?"),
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
            .pool
            .read()
            .prepare(&format!(
                "{SELECT}
             WHERE t.study_id=?1
             AND t.segment_seq<=?2
             AND (?3 IS NULL OR t.segment_seq=?3)
             ORDER BY t.task_id DESC LIMIT ?4"
            ))?
            .query_map(params![study, max, segment, limit], row)?
            .collect::<rusqlite::Result<_>>()?)
    }

    pub fn count_active_backtest_tasks_in_study(&self, study: i64) -> Result<usize> {
        Ok(self.pool.read().query_row(
            "SELECT count(*)
             FROM backtest_tasks
             WHERE study_id=?
             AND status IN ('queued','running')",
            [study],
            |r| r.get(0),
        )?)
    }

    pub fn claim_next_queued_backtest_task(&self) -> Result<Option<BacktestTaskRecord>> {
        self.pool.write_tx(|tx| {
            let id = tx
                .query_row(
                    "UPDATE backtest_tasks
             SET status='running', started_at=?1, updated_at=?1
             WHERE task_id=(SELECT task_id
             FROM backtest_tasks
             WHERE status='queued'
             ORDER BY task_id LIMIT 1)
             RETURNING task_id",
                    [now()],
                    |r| r.get(0),
                )
                .optional()?;
            id.map(|id| task(tx, id)).transpose()
        })
    }
    fn finish_task(
        &self,
        id: i64,
        run: Option<i64>,
        error: Option<&str>,
    ) -> Result<BacktestTaskRecord> {
        self.pool
            .write_tx(|tx| Self::finish_task_in(tx, id, run, error))
    }
    fn finish_task_in(
        tx: &Connection,
        id: i64,
        run: Option<i64>,
        error: Option<&str>,
    ) -> Result<BacktestTaskRecord> {
        let current = task(tx, id)?;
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
             WHERE task_id=?5",
            params![status, run, error, now(), id],
        )?;
        task(tx, id)
    }

    pub fn save_and_complete_backtest_task(
        &self,
        id: i64,
        plugin_sha256: &str,
        run: qsuite_factor_types::backtest::BacktestRunInput,
    ) -> Result<BacktestTaskRecord> {
        self.complete_with_archive(id, plugin_sha256, run, None)
    }

    pub fn complete_with_archive(
        &self,
        id: i64,
        plugin_sha256: &str,
        run: qsuite_factor_types::backtest::BacktestRunInput,
        archive: Option<&BacktestArchive>,
    ) -> Result<BacktestTaskRecord> {
        self.pool.write_tx(|tx| {
            let t = task(tx, id)?;
            if t.status != BacktestTaskStatus::Running {
                return Err(Error::Conflict(format!("task {id} is not running")));
            }
            if tx
                .prepare_cached("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='studies'")?
                .exists([])?
            {
                let valid = tx
                    .query_row(
                        "SELECT status='active' AND current_segment_seq=?2 FROM studies WHERE id=?1",
                        params![t.study_id, t.segment_seq],
                        |r| r.get::<_, bool>(0),
                    )
                    .optional()?
                    .unwrap_or(false);
                if !valid {
                    return Err(Error::Conflict(format!(
                        "study {} changed segment or closed before task {id} finished",
                        t.study_id
                    )));
                }
            }
            let trading_days = run.metrics.trading_days as i64;
            let timing_for_stats = run.timing.clone();
            let saved = Self::save_run_with_lineage_in(
                tx,
                Some(t.study_id),
                Some(t.segment_seq),
                t.name.as_deref(),
                plugin_sha256,
                Some(t.strategy_id),
                Some(t.strategy_build_id),
                &t.request.factor_bindings,
                run,
            )?;
            if let Some(archive)=archive {archive.save_in(tx,saved.id)?;}
            let ts = now();
            if tx
                .prepare_cached("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='tasks'")?
                .exists([])?
            {
                tx.execute(
                    "UPDATE tasks
                     SET stage='保存报告', progress_done=?1, progress_total=?1, progress_unit='交易日', updated_at=?2
                     WHERE task_id=?3",
                    params![trading_days, ts, id],
                )?;
            }
            if let Some(timing) = timing_for_stats
                && tx
                    .prepare_cached(
                        "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='task_stats'",
                    )?
                    .exists([])?
            {
                let stage_durations = serde_json::json!({
                    "factor_signal_ms": timing.factor_signal_ms,
                    "market_load_ms": timing.market_load_ms,
                    "engine_exec_ms": timing.engine_exec_ms,
                    "worker_total_ms": timing.worker_total_ms,
                })
                .to_string();
                let biz_counters = serde_json::json!({
                    "mounted_factor_count": timing.mounted_factor_count,
                    "factor_cache_hits": timing.factor_cache_hits,
                    "factor_single_flight_waits": timing.factor_single_flight_waits,
                    "market_cache_status": timing.market_cache_status,
                })
                .to_string();
                tx.execute(
                    "INSERT INTO task_stats(task_id, stage_durations_json, biz_counters_json, updated_at)
                     VALUES(?1, ?2, ?3, ?4)
                     ON CONFLICT(task_id) DO UPDATE SET
                         stage_durations_json = excluded.stage_durations_json,
                         biz_counters_json = excluded.biz_counters_json,
                         updated_at = excluded.updated_at",
                    params![id, stage_durations, biz_counters, ts],
                )?;
            }
            Self::finish_task_in(tx, id, Some(saved.id), None)
        })
    }
    pub fn complete_backtest_task(&self, id: i64, run: i64) -> Result<BacktestTaskRecord> {
        self.finish_task(id, Some(run), None)
    }

    pub fn fail_backtest_task(&self, id: i64, error: &str) -> Result<BacktestTaskRecord> {
        self.finish_task(id, None, Some(error))
    }

    pub fn cancel_backtest_task(&self, id: i64) -> Result<Option<BacktestTaskRecord>> {
        self.pool.write_tx(|tx| {
            tx.execute(
                "UPDATE backtest_tasks
             SET status='cancelled', finished_at=?1, updated_at=?1
             WHERE task_id=?2
             AND status IN ('queued','running')",
                params![now(), id],
            )?;
            let updated = match task(tx, id) {
                Ok(record) if record.status == BacktestTaskStatus::Cancelled => Some(record),
                Ok(_) => return Err(Error::Conflict(format!("task {id} already finished"))),
                Err(Error::NotFound(_)) => None,
                Err(e) => return Err(e),
            };

            Ok(updated)
        })
    }

    pub fn cancel_active_backtest_tasks_in_study(
        &self,
        study: i64,
        reason: &str,
    ) -> Result<Vec<i64>> {
        self.pool
            .write_tx(|tx| Self::cancel_active_backtest_tasks_in(tx, study, reason))
    }
    pub fn count_active_backtest_tasks(&self) -> Result<usize> {
        Ok(self.pool.read().query_row(
            "SELECT count(*) FROM backtest_tasks WHERE status IN ('queued','running')",
            [],
            |r| r.get(0),
        )?)
    }
    pub fn cancel_active_backtest_tasks_in(
        tx: &Connection,
        study: i64,
        reason: &str,
    ) -> Result<Vec<i64>> {
        let mut ids = tx
            .prepare(
                "UPDATE backtest_tasks
             SET status='cancelled', finished_at=?1, updated_at=?1, error_message=?2
             WHERE study_id=?3
             AND status IN ('queued','running')
             RETURNING task_id",
            )?
            .query_map(params![now(), reason, study], |r| r.get(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        ids.sort_unstable();
        Ok(ids)
    }

    pub fn recover_interrupted_backtest_tasks(&self, reason: &str) -> Result<usize> {
        self.pool.write_tx(|tx| {
            Ok(tx.execute(
                "UPDATE backtest_tasks
             SET status='failed', finished_at=?1, updated_at=?1, error_message=?2
             WHERE status='running'",
                params![now(), reason],
            )?)
        })
    }
}
