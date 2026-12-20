use super::{BacktestStore, Result, now};
use crate::{
    BacktestStoreError as Error,
    types::{json_column, optional_json_column, text_column},
    workbench::*,
};
use qsuite_storage::tasks::{TaskKind, TaskPriority, TaskStatus, TaskStore};
use rusqlite::{Connection, OptionalExtension, Row, params};
use serde::Deserialize;

const SELECT: &str = "SELECT
    t.task_id, t.study_id, t.segment_seq, t.name, t.strategy_id, t.strategy_build_id,
    t.request_json, t.run_id,
    CASE tk.status
        WHEN 'pausing' THEN 'running'
        WHEN 'paused' THEN 'running'
        WHEN 'cancelling' THEN 'running'
        ELSE tk.status
    END AS status,
    tk.error_message,
    tk.stage AS task_stage,
    tk.progress_done AS task_progress_done,
    tk.progress_total AS task_progress_total,
    tk.created_at, tk.started_at, tk.finished_at, tk.updated_at,
    s.name AS strategy_name, b.build_seq, b.source_sha256 AS build_source_sha256,
    br.timing_json AS run_timing_json
    FROM backtest_tasks t
    INNER JOIN tasks tk ON tk.task_id = t.task_id
    JOIN strategies s ON s.id = t.strategy_id
    JOIN strategy_builds b ON b.id = t.strategy_build_id
    LEFT JOIN backtest_runs br ON br.id = t.run_id";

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
        if request.phase.is_some()
            && let Some(label) = name
            && tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM backtest_runs WHERE name=?1)
                 OR EXISTS(
                     SELECT 1 FROM backtest_tasks bt
                     INNER JOIN tasks tk ON tk.task_id = bt.task_id
                     WHERE bt.name=?1 AND tk.status IN ('queued','running','pausing','paused')
                 )",
                [label],
                |row| row.get::<_, bool>(0),
            )?
        {
            return Err(Error::Conflict(format!("相位名称 {label} 已占用")));
        }
        let stamp = now();
        let task_id = TaskStore::create_task_in(
            tx,
            TaskKind::Backtest,
            name.unwrap_or("回测"),
            Some(study),
            TaskPriority::Normal,
            None,
            &stamp,
        )?;
        tx.execute(
            "UPDATE tasks SET progress_unit='交易日', updated_at=?1 WHERE task_id=?2",
            params![stamp, task_id],
        )?;
        let sql = "INSERT INTO backtest_tasks (
                task_id, study_id, segment_seq, name, strategy_id, strategy_build_id, request_json
             )
             SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7
             FROM strategy_builds
             WHERE strategy_id=?5 AND id=?6";
        if tx.execute(
            sql,
            params![
                task_id,
                study,
                segment,
                name,
                strategy,
                build,
                serde_json::to_string(request)?,
            ],
        )? == 0
        {
            return Err(Error::NotFound(format!(
                "build {build} for strategy {strategy}"
            )));
        }
        task(tx, task_id)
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
             FROM backtest_tasks bt
             INNER JOIN tasks tk ON tk.task_id = bt.task_id
             WHERE bt.study_id=?1
               AND tk.status IN ('queued','running','pausing','paused','cancelling')",
            [study],
            |r| r.get(0),
        )?)
    }

    pub fn count_active_backtest_tasks(&self) -> Result<usize> {
        Ok(self.pool.read().query_row(
            "SELECT count(*)
             FROM backtest_tasks bt
             INNER JOIN tasks tk ON tk.task_id = bt.task_id
             WHERE tk.status IN ('queued','running','pausing','paused','cancelling')",
            [],
            |r| r.get(0),
        )?)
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
            let tk = TaskStore::get_task_in(tx, id)?
                .ok_or_else(|| Error::NotFound(format!("task {id}")))?;
            if tk.status != TaskStatus::Running {
                return Err(Error::Conflict(format!("task {id} is not running")));
            }
            let t = task(tx, id)?;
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
            if let Some(archive) = archive {
                archive.save_in(tx, saved.id)?;
            }
            tx.execute(
                "UPDATE backtest_tasks SET run_id=?1 WHERE task_id=?2",
                params![saved.id, id],
            )?;
            let ts = now();
            tx.execute(
                "UPDATE tasks
                 SET stage='保存报告', progress_done=?1, progress_total=?1, progress_unit='交易日', updated_at=?2
                 WHERE task_id=?3",
                params![trading_days, ts, id],
            )?;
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
            task(tx, id)
        })
    }
}
