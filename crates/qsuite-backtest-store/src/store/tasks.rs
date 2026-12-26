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
    t.task_id, t.study_id, t.segment_seq, t.source_run_id, t.name, t.strategy_id, t.strategy_build_id,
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
    let task_id: i64 = r.get("task_id")?;
    Ok(BacktestTaskRecord {
        id: task_id,
        task_id,
        study_id: r.get("study_id")?,
        segment_seq: r.get("segment_seq")?,
        source_run_id: r.get("source_run_id").unwrap_or(None),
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

fn is_secret_delim(b: u8) -> bool {
    b.is_ascii_whitespace() || matches!(b, b'\'' | b'"' | b'&' | b';' | b',' | b')' | b']' | b'>')
}

fn is_path_start_delim(b: u8) -> bool {
    b.is_ascii_whitespace() || matches!(b, b'\'' | b'"' | b'(' | b'[' | b'=' | b':' | b',' | b';')
}

fn is_path_end_delim(b: u8) -> bool {
    b.is_ascii_whitespace() || matches!(b, b'\'' | b'"' | b')' | b']' | b',' | b';' | b'>' | b':')
}

fn starts_with_ci(bytes: &[u8], pos: usize, needle: &[u8]) -> bool {
    bytes
        .get(pos..pos + needle.len())
        .is_some_and(|slice| slice.eq_ignore_ascii_case(needle))
}

fn sanitize_summary_error(raw: Option<String>) -> Option<String> {
    let raw = raw?;
    let bytes = raw.as_bytes();
    let mut out = String::with_capacity(raw.len());
    let mut i = 0;
    while i < bytes.len() {
        let at_word_boundary =
            i == 0 || !(bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_');
        if at_word_boundary && starts_with_ci(bytes, i, b"bearer") {
            let mut j = i + 6;
            if j < bytes.len() && bytes[j].is_ascii_whitespace() {
                while j < bytes.len() && bytes[j].is_ascii_whitespace() {
                    j += 1;
                }
                let tok_start = j;
                while j < bytes.len() && !is_secret_delim(bytes[j]) {
                    j += 1;
                }
                if j > tok_start {
                    out.push_str("Bearer [REDACTED]");
                    i = j;
                    continue;
                }
            }
        }
        if at_word_boundary {
            let mut matched_key: Option<&[u8]> = None;
            for key in [
                &b"qsuite_token"[..],
                &b"access_token"[..],
                &b"api_key"[..],
                &b"token"[..],
                &b"secret"[..],
                &b"password"[..],
            ] {
                if starts_with_ci(bytes, i, key) && bytes.get(i + key.len()) == Some(&b'=') {
                    matched_key = Some(key);
                    break;
                }
            }
            if let Some(key) = matched_key {
                let mut j = i + key.len() + 1;
                while j < bytes.len() && !is_secret_delim(bytes[j]) {
                    j += 1;
                }
                out.push_str(&raw[i..i + key.len() + 1]);
                out.push_str("[REDACTED]");
                i = j;
                continue;
            }
        }
        // Windows drive path, e.g. C:\foo\bar
        let at_path_start = i == 0 || is_path_start_delim(bytes[i - 1]);
        if at_path_start
            && bytes[i].is_ascii_alphabetic()
            && bytes.get(i + 1) == Some(&b':')
            && bytes.get(i + 2) == Some(&b'\\')
        {
            let mut j = i + 3;
            while j < bytes.len() && !is_path_end_delim(bytes[j]) {
                j += 1;
            }
            out.push_str("[REDACTED_PATH]");
            i = j;
            continue;
        }
        // Absolute Unix host path, e.g. /Users/name/file or /tmp/run.log
        if at_path_start
            && bytes[i] == b'/'
            && bytes
                .get(i + 1)
                .is_some_and(|c| c.is_ascii_alphabetic() || *c == b'.')
            && !(i >= 2 && bytes[i - 1] == b':' && bytes[i - 2].is_ascii_alphabetic())
        {
            let mut j = i + 1;
            let mut has_slash = false;
            while j < bytes.len() && !is_path_end_delim(bytes[j]) {
                if bytes[j] == b'/' {
                    has_slash = true;
                }
                j += 1;
            }
            if has_slash && j > i + 3 {
                out.push_str("[REDACTED_PATH]");
                i = j;
                continue;
            }
        }
        let ch = raw[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    Some(out)
}

fn status_str(status: BacktestTaskStatus) -> &'static str {
    match status {
        BacktestTaskStatus::Queued => "queued",
        BacktestTaskStatus::Running => "running",
        BacktestTaskStatus::Completed => "completed",
        BacktestTaskStatus::Failed => "failed",
        BacktestTaskStatus::Cancelled => "cancelled",
    }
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
        Self::create_backtest_task_with_submitter_in(
            tx, study, segment, name, strategy, build, request, None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn create_backtest_task_with_submitter_in(
        tx: &rusqlite::Transaction<'_>,
        study: i64,
        segment: i32,
        name: Option<&str>,
        strategy: i64,
        build: i64,
        request: &BacktestTaskRequest,
        submitted_by: Option<&str>,
    ) -> Result<BacktestTaskRecord> {
        Self::create_backtest_task_with_source_in(
            tx,
            study,
            segment,
            None,
            name,
            strategy,
            build,
            request,
            submitted_by,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn create_backtest_task_with_source_in(
        tx: &rusqlite::Transaction<'_>,
        study: i64,
        segment: i32,
        source_run_id: Option<i64>,
        name: Option<&str>,
        strategy: i64,
        build: i64,
        request: &BacktestTaskRequest,
        submitted_by: Option<&str>,
    ) -> Result<BacktestTaskRecord> {
        let name_occupied = |candidate: &str| -> rusqlite::Result<bool> {
            tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM backtest_runs WHERE name=?1)
                 OR EXISTS(
                     SELECT 1 FROM backtest_tasks bt
                     INNER JOIN tasks tk ON tk.task_id = bt.task_id
                     WHERE bt.name=?1 AND tk.status IN ('queued','running','pausing','paused','cancelling')
                 )",
                [candidate],
                |row| row.get::<_, bool>(0),
            )
        };
        if let Some(src_id) = source_run_id {
            let duplicated: bool = tx.query_row(
                "SELECT EXISTS(
                    SELECT 1 FROM backtest_runs
                    WHERE study_id=?1 AND segment_seq=?2 AND source_run_id=?3
                 ) OR EXISTS(
                    SELECT 1 FROM backtest_tasks bt
                    INNER JOIN tasks tk ON tk.task_id = bt.task_id
                    WHERE bt.study_id=?1 AND bt.segment_seq=?2 AND bt.source_run_id=?3
                      AND tk.status IN ('queued','running','pausing','paused','cancelling')
                 )",
                params![study, segment, src_id],
                |row| row.get(0),
            )?;
            if duplicated {
                return Err(Error::Conflict(format!(
                    "上游回测 #{src_id} 已在当前样本外段验收或正在运行中"
                )));
            }
        }
        let resolved_name: Option<String> = if let Some(src_id) = source_run_id {
            match name.map(str::trim).filter(|s| !s.is_empty()) {
                Some(base) => {
                    let primary = format!("{base} [样本外]");
                    if !name_occupied(&primary)? {
                        Some(primary)
                    } else {
                        Some(format!("{base} [样本外 #{study}-{segment}-src{src_id}]"))
                    }
                }
                None => None,
            }
        } else {
            if let Some(label) = name
                && name_occupied(label)?
            {
                return Err(if request.phase.is_some() {
                    Error::Conflict(format!("相位名称 {label} 已占用"))
                } else {
                    Error::DuplicateName(label.to_owned())
                });
            }
            name.map(str::to_owned)
        };
        let effective_name = resolved_name.as_deref();
        let stamp = now();
        let task_title = match (effective_name, source_run_id) {
            (Some(n), _) => n.to_owned(),
            (None, Some(src_id)) => format!("样本外重放 #{src_id}"),
            (None, None) => "回测".to_owned(),
        };
        let task_id = TaskStore::create_task_with_submitter_in(
            tx,
            TaskKind::Backtest,
            &task_title,
            Some(study),
            TaskPriority::Normal,
            None,
            submitted_by,
            &stamp,
        )?;
        tx.execute(
            "UPDATE tasks SET progress_unit='交易日', updated_at=?1 WHERE task_id=?2",
            params![stamp, task_id],
        )?;
        let phase_group_id = request.phase.as_ref().map(|p| p.group_id.as_str());
        let sql = "INSERT INTO backtest_tasks (
                task_id, study_id, segment_seq, source_run_id, phase_group_id, name, strategy_id, strategy_build_id, request_json
             )
             SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9
             FROM strategy_builds
             WHERE strategy_id=?7 AND id=?8";
        if tx.execute(
            sql,
            params![
                task_id,
                study,
                segment,
                source_run_id,
                phase_group_id,
                effective_name,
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

    pub fn list_phase_group_in_study(
        &self,
        study: i64,
        max_segment: i32,
        group_id: &str,
    ) -> Result<Vec<(BacktestTaskRecord, Option<crate::BacktestRunSummary>)>> {
        let group_id = group_id.trim();
        if group_id.is_empty() {
            return Err(Error::InvalidInput("group_id cannot be empty".into()));
        }
        let db = self.pool.read();
        let mut stmt = db.prepare(&format!(
            "{SELECT} WHERE t.study_id=?1 AND t.segment_seq<=?2 AND t.phase_group_id=?3 ORDER BY t.task_id ASC"
        ))?;
        let mut tasks = stmt
            .query_map(params![study, max_segment, group_id], row)?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        if tasks.is_empty() {
            return Err(Error::NotFound(format!("backtest group {group_id}")));
        }
        tasks.sort_by_key(|t| (t.request.phase.as_ref().map_or(u8::MAX, |p| p.offset), t.id));
        let run_ids: Vec<i64> = tasks.iter().filter_map(|t| t.run_id).collect();
        let mut summaries = std::collections::HashMap::with_capacity(run_ids.len());
        if !run_ids.is_empty() {
            for s in self.list_run_summaries_by_ids_in_study(study, max_segment, &run_ids)? {
                summaries.insert(s.id, s);
            }
        }
        Ok(tasks
            .into_iter()
            .map(|t| {
                let s = t.run_id.and_then(|rid| summaries.remove(&rid));
                (t, s)
            })
            .collect())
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

    pub fn list_backtest_task_summaries_in_study(
        &self,
        study: i64,
        max: i32,
        segment: Option<i32>,
        statuses: &[BacktestTaskStatus],
        limit: usize,
    ) -> Result<Vec<BacktestTaskSummary>> {
        if !(1..=200).contains(&limit) {
            return Err(Error::InvalidInput(
                "limit must be between 1 and 200".into(),
            ));
        }
        let mut params_vec: Vec<rusqlite::types::Value> = vec![
            study.into(),
            max.into(),
            segment
                .map(|s| rusqlite::types::Value::Integer(i64::from(s)))
                .unwrap_or(rusqlite::types::Value::Null),
        ];
        let status_expr = "CASE tk.status
                WHEN 'pausing' THEN 'running'
                WHEN 'paused' THEN 'running'
                WHEN 'cancelling' THEN 'running'
                ELSE tk.status
            END";
        let status_filter = if statuses.is_empty() {
            String::new()
        } else {
            let mut placeholders = Vec::with_capacity(statuses.len());
            for status in statuses {
                params_vec.push(status_str(*status).to_owned().into());
                placeholders.push(format!("?{}", params_vec.len()));
            }
            format!("AND ({status_expr}) IN ({})", placeholders.join(","))
        };
        params_vec.push((limit as i64).into());
        let limit_param = params_vec.len();
        let sql = format!(
            "SELECT
                t.task_id, t.run_id, t.source_run_id, t.name, s.name AS strategy_name,
                t.strategy_build_id AS build_id,
                tk.status AS status,
                tk.stage,
                CASE WHEN tk.status = 'running' THEN tk.wait_reason ELSE NULL END AS wait_reason,
                tk.error_message,
                tk.created_at, tk.started_at, tk.finished_at
             FROM backtest_tasks t
             INNER JOIN tasks tk ON tk.task_id = t.task_id
             JOIN strategies s ON s.id = t.strategy_id
             WHERE t.study_id = ?1
               AND tk.kind = 'backtest'
               AND tk.study_id = t.study_id
               AND t.segment_seq <= ?2
               AND (?3 IS NULL OR t.segment_seq = ?3)
               {status_filter}
             ORDER BY t.task_id DESC
             LIMIT ?{limit_param}"
        );
        let conn = self.pool.read();
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt
            .query_map(rusqlite::params_from_iter(params_vec), |r| {
                Ok(BacktestTaskSummary {
                    task_id: r.get("task_id")?,
                    run_id: r.get("run_id")?,
                    source_run_id: r.get("source_run_id").unwrap_or(None),
                    name: r.get("name")?,
                    strategy_name: r.get("strategy_name")?,
                    build_id: r.get("build_id")?,
                    status: r.get("status")?,
                    stage: r.get("stage")?,
                    wait_reason: r.get("wait_reason")?,
                    error_message: sanitize_summary_error(r.get("error_message")?),
                    created_at: r.get("created_at")?,
                    started_at: r.get("started_at")?,
                    finished_at: r.get("finished_at")?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    pub fn resolve_run_task_id_in_study(&self, study: i64, max: i32, run_id: i64) -> Result<i64> {
        let conn = self.pool.read();
        let segment: i32 = conn
            .query_row(
                "SELECT segment_seq FROM backtest_runs WHERE study_id=?1 AND segment_seq<=?2 AND id=?3",
                params![study, max, run_id],
                |r| r.get(0),
            )
            .optional()?
            .ok_or_else(|| Error::NotFound(format!("run {run_id}")))?;
        let ids: Vec<i64> = conn
            .prepare(
                "SELECT bt.task_id
                 FROM backtest_tasks bt
                 INNER JOIN tasks tk ON tk.task_id = bt.task_id
                 WHERE bt.run_id = ?1
                   AND bt.study_id = ?2
                   AND bt.segment_seq = ?3
                   AND tk.kind = 'backtest'
                   AND tk.study_id = ?2
                 ORDER BY bt.task_id
                 LIMIT 2",
            )?
            .query_map(params![run_id, study, segment], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        match ids.as_slice() {
            [] => Err(Error::NotFound(format!(
                "no backtest task linked to run {run_id}"
            ))),
            [task_id] => Ok(*task_id),
            _ => Err(Error::Conflict(format!(
                "multiple backtest tasks linked to run {run_id}"
            ))),
        }
    }

    pub fn count_active_backtest_tasks_in_study(&self, study: i64) -> Result<usize> {
        Self::count_active_backtest_tasks_in_study_in(&self.pool.read(), study)
    }

    pub fn count_active_backtest_tasks_in_study_in(db: &Connection, study: i64) -> Result<usize> {
        Ok(db.query_row(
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
        run: qsuite_backtest_types::BacktestRunInput,
    ) -> Result<BacktestTaskRecord> {
        self.complete_with_archive(id, plugin_sha256, run, None)
    }

    pub fn complete_with_archive(
        &self,
        id: i64,
        plugin_sha256: &str,
        run: qsuite_backtest_types::BacktestRunInput,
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
            let saved = Self::save_run_with_lineage_and_meta_in(
                tx,
                Some(t.study_id),
                Some(t.segment_seq),
                t.source_run_id,
                t.name.as_deref(),
                plugin_sha256,
                Some(t.strategy_id),
                Some(t.strategy_build_id),
                &t.request.factor_bindings,
                t.request.phase.as_ref(),
                &t.request.tags,
                t.request.note.as_deref(),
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
                         stage_durations_json = json_patch(task_stats.stage_durations_json, excluded.stage_durations_json),
                         biz_counters_json = json_patch(task_stats.biz_counters_json, excluded.biz_counters_json),
                         updated_at = excluded.updated_at",
                    params![id, stage_durations, biz_counters, ts],
                )?;
            }
            task(tx, id)
        })
    }
}
