use super::*;
use qsuite_storage::tasks::{TaskKind, TaskPriority, TaskStatus, TaskStore};

const SEED_SELECT: &str = "SELECT
    r.task_id, r.study_id, r.segment_seq, r.options_json, r.firewall_blocked_count,
    r.eval_cache_hits, r.synced_count,
    r.already_in_study_count, r.consecutive_failures, r.resume_count,
    r.curation_task_id, r.curation_target_max_factor_id, r.has_legacy_report, r.report_json,
    lr.schema_version AS legacy_schema_version,
    lr.legacy_phase AS legacy_phase,
    lr.legacy_options_json AS legacy_options_json,
    lr.signal_passed_count AS legacy_signal_passed_count,
    lr.quality_passed_count AS legacy_quality_passed_count,
    lr.deduped_count AS legacy_deduped_count,
    lr.corr_rejected_count AS legacy_corr_rejected_count,
    lr.accepted_count AS legacy_accepted_count,
    lr.flipped_count AS legacy_flipped_count,
    lr.legacy_report_json AS legacy_report_json,
    CASE t.status
        WHEN 'pausing' THEN 'running'
        WHEN 'paused' THEN 'running'
        WHEN 'cancelling' THEN 'running'
        ELSE t.status
    END AS status,
    t.stage,
    coalesce(t.progress_total, 0) AS candidates_total,
    t.progress_done AS evaluated_count,
    t.error_message,
    t.created_at,
    t.started_at,
    t.updated_at,
    t.finished_at
    FROM study_seed_runs r
    INNER JOIN tasks t ON t.task_id = r.task_id
    LEFT JOIN study_seed_run_legacy_reports lr ON lr.task_id = r.task_id";

fn parse_seed_phase(raw: Option<String>, status: StudySeedRunStatus) -> StudySeedRunPhase {
    raw.as_deref()
        .and_then(|s| s.parse::<StudySeedRunPhase>().ok())
        .unwrap_or(match status {
            StudySeedRunStatus::Queued => StudySeedRunPhase::Queued,
            StudySeedRunStatus::Running => StudySeedRunPhase::Evaluating,
            StudySeedRunStatus::Completed => StudySeedRunPhase::Completed,
            StudySeedRunStatus::Cancelled => StudySeedRunPhase::Cancelled,
            StudySeedRunStatus::Failed => StudySeedRunPhase::Failed,
        })
}

fn read_seed_run(r: &rusqlite::Row<'_>) -> Result<StudySeedRunRecord> {
    let status: StudySeedRunStatus = parse_stored(r.get("status")?)?;
    let has_legacy: i64 = r.get("has_legacy_report")?;
    let legacy_report = if has_legacy != 0 {
        r.get::<_, Option<i64>>("legacy_schema_version")?
            .map(|schema_version| -> Result<LegacyStudySeedReport> {
                Ok(LegacyStudySeedReport {
                    schema_version,
                    legacy_phase: r.get("legacy_phase")?,
                    legacy_options_json: r.get("legacy_options_json")?,
                    signal_passed_count: r.get("legacy_signal_passed_count")?,
                    quality_passed_count: r.get("legacy_quality_passed_count")?,
                    deduped_count: r.get("legacy_deduped_count")?,
                    corr_rejected_count: r.get("legacy_corr_rejected_count")?,
                    accepted_count: r.get("legacy_accepted_count")?,
                    flipped_count: r.get("legacy_flipped_count")?,
                    legacy_report_json: r.get("legacy_report_json")?,
                })
            })
            .transpose()?
    } else {
        None
    };
    Ok(StudySeedRunRecord {
        id: r.get("task_id")?,
        study_id: r.get("study_id")?,
        segment_seq: r.get("segment_seq")?,
        status,
        phase: parse_seed_phase(r.get("stage")?, status),
        options: serde_json::from_str(&r.get::<_, String>("options_json")?)?,
        candidates_total: r.get("candidates_total")?,
        firewall_blocked_count: r.get("firewall_blocked_count")?,
        evaluated_count: r.get("evaluated_count")?,
        eval_cache_hits: r.get("eval_cache_hits")?,
        synced_count: r.get("synced_count")?,
        already_in_study_count: r.get("already_in_study_count")?,
        consecutive_failures: r.get("consecutive_failures")?,
        resume_count: r.get("resume_count")?,
        curation_task_id: r.get("curation_task_id")?,
        curation_target_max_factor_id: r.get("curation_target_max_factor_id")?,
        report: r
            .get::<_, Option<String>>("report_json")?
            .as_deref()
            .map(serde_json::from_str)
            .transpose()?,
        legacy_report,
        error_message: r.get("error_message")?,
        created_at: r.get("created_at")?,
        started_at: r.get("started_at")?,
        updated_at: r.get("updated_at")?,
        finished_at: r.get("finished_at")?,
    })
}

pub(super) fn seed_run_by_id(db: &Connection, id: i64) -> Result<StudySeedRunRecord> {
    let mut stmt = db.prepare(&format!("{SEED_SELECT} WHERE r.task_id=?"))?;
    let mut rows = stmt.query([id])?;
    read_seed_run(
        rows.next()?
            .ok_or_else(|| FactorServiceError::NotFound(format!("study seed run {id}")))?,
    )
}

pub(in crate::store) fn cancel_study_seeds(
    tx: &rusqlite::Transaction<'_>,
    study_id: i64,
    reason: Option<&str>,
) -> Result<usize> {
    let ids = tx
        .prepare(
            "SELECT r.task_id FROM study_seed_runs r
             INNER JOIN tasks t ON t.task_id = r.task_id
             WHERE r.study_id=? AND t.status IN ('queued','running','pausing','paused')",
        )?
        .query_map([study_id], |r| r.get(0))?
        .collect::<rusqlite::Result<Vec<i64>>>()?;
    ids.into_iter()
        .try_fold(0, |count, id| Ok(count + cancel_run_in(tx, id, reason)?))
}

fn cancel_run_in(tx: &rusqlite::Transaction<'_>, id: i64, reason: Option<&str>) -> Result<usize> {
    let stamp = now();
    let Some(task) = TaskStore::get_task_in(tx, id)? else {
        return Ok(0);
    };
    if !matches!(
        task.status,
        TaskStatus::Queued | TaskStatus::Running | TaskStatus::Pausing | TaskStatus::Paused
    ) {
        return Ok(0);
    }
    let updated = TaskStore::cancel_task_in(tx, id, None, reason, Some("cancelled"), &stamp)?;
    if updated.status == TaskStatus::Cancelled {
        tx.execute(
            "UPDATE tasks SET stage='cancelled', updated_at=?1 WHERE task_id=?2",
            params![stamp, id],
        )?;
    }
    Ok(1)
}

impl FactorService {
    fn write_seed_run(
        &self,
        write: impl FnOnce(&rusqlite::Transaction<'_>) -> Result<i64>,
    ) -> Result<StudySeedRunRecord> {
        self.write_tx(|tx| {
            let id = write(tx)?;
            seed_run_by_id(tx, id)
        })
    }

    pub fn create_study_seed_run(
        &self,
        study_target: Option<&str>,
        opts: &StudySeedOptions,
    ) -> Result<StudySeedRunRecord> {
        self.create_study_seed_run_with_submitter(study_target, opts, None)
    }

    pub fn create_study_seed_run_with_submitter(
        &self,
        study_target: Option<&str>,
        opts: &StudySeedOptions,
        submitted_by: Option<&str>,
    ) -> Result<StudySeedRunRecord> {
        self.write_seed_run(|db| {
            let id = study::resolve_id(db, study_target)?;
            let study = load_study(db, Some(id))?;
            require_sync_phase(&study)?;
            let stamp = now();
            let task_id = match TaskStore::create_task_with_submitter_in(
                db,
                TaskKind::Seed,
                "因子同步",
                Some(id),
                TaskPriority::Normal,
                None,
                submitted_by,
                &stamp,
            ) {
                Ok(task_id) => task_id,
                Err(rusqlite::Error::SqliteFailure(err, _))
                    if err.code == rusqlite::ErrorCode::ConstraintViolation =>
                {
                    return Err(FactorServiceError::Conflict(format!(
                        "study #{id} already has an active seed run"
                    )));
                }
                Err(err) => return Err(err.into()),
            };
            db.execute(
                "UPDATE tasks SET stage='queued', progress_unit='因子', updated_at=?1 WHERE task_id=?2",
                params![stamp, task_id],
            )?;
            db.execute(
                "INSERT INTO study_seed_runs(task_id, study_id, segment_seq, options_json)
                 VALUES(?1, ?2, ?3, ?4)",
                params![
                    task_id,
                    id,
                    study.current_segment_seq,
                    serde_json::to_string(opts)?,
                ],
            )?;
            Ok(task_id)
        })
    }

    pub fn get_study_seed_run(&self, run_id: i64) -> Result<StudySeedRunRecord> {
        let db = self
            .open_ro_if_exists()?
            .ok_or_else(|| FactorServiceError::NotFound(run_id.to_string()))?;
        seed_run_by_id(&db, run_id)
    }

    fn query_seed_runs(
        &self,
        sql: &str,
        args: impl rusqlite::Params,
    ) -> Result<Vec<StudySeedRunRecord>> {
        let Some(db) = self.open_ro_if_exists()? else {
            return Ok(Vec::new());
        };
        let mut stmt = db.prepare(sql)?;
        let mut rows = stmt.query(args)?;
        let mut runs = Vec::new();
        while let Some(row) = rows.next()? {
            runs.push(read_seed_run(row)?);
        }
        Ok(runs)
    }

    pub fn list_study_seed_runs(
        &self,
        study_id: i64,
        limit: usize,
    ) -> Result<Vec<StudySeedRunRecord>> {
        self.query_seed_runs(
            &format!("{SEED_SELECT} WHERE r.study_id=? ORDER BY r.task_id DESC LIMIT ?"),
            params![study_id, i64::try_from(limit).unwrap_or(i64::MAX)],
        )
    }

    pub fn estimate_study_seed_candidates(&self, study_id: i64) -> Result<usize> {
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(0);
        };
        pending_sync_count(&conn, &load_study(&conn, Some(study_id))?)
    }

    pub fn list_active_study_seed_runs(&self) -> Result<Vec<StudySeedRunRecord>> {
        self.query_seed_runs(
            &format!("{SEED_SELECT} WHERE t.status IN ('queued','running','pausing','paused','cancelling') ORDER BY r.task_id"),
            [],
        )
    }

    pub fn mark_study_seed_run_running(
        &self,
        run_id: i64,
        is_resume: bool,
    ) -> Result<StudySeedRunRecord> {
        self.write_seed_run(|db| {
            let Some(task) = TaskStore::get_task_in(db, run_id)? else {
                return Err(FactorServiceError::NotFound(format!(
                    "study seed run {run_id}"
                )));
            };
            if matches!(task.status, TaskStatus::Queued | TaskStatus::Running) {
                let stamp = now();
                if task.status == TaskStatus::Queued {
                    db.execute(
                        "UPDATE tasks SET status='running', state_version=state_version+1,
                         run_epoch=run_epoch+1, started_at=coalesce(started_at,?1),
                         error_message=NULL, updated_at=?1
                         WHERE task_id=?2 AND status='queued'",
                        params![stamp, run_id],
                    )?;
                } else {
                    db.execute(
                        "UPDATE tasks SET error_message=NULL, updated_at=?1 WHERE task_id=?2",
                        params![stamp, run_id],
                    )?;
                }
                if is_resume {
                    db.execute(
                        "UPDATE study_seed_runs SET resume_count=resume_count+1 WHERE task_id=?1",
                        [run_id],
                    )?;
                }
            }
            Ok(run_id)
        })
    }

    pub fn record_study_seed_run_failure(
        &self,
        run_id: i64,
        message: &str,
        terminal: bool,
    ) -> Result<StudySeedRunRecord> {
        self.write_seed_run(|db| {
            let Some(task) = TaskStore::get_task_in(db, run_id)? else {
                return Err(FactorServiceError::NotFound(format!("study seed run {run_id}")));
            };
            let stamp = now();
            if task.status == TaskStatus::Cancelling {
                if terminal {
                    TaskStore::transition_task_state_in(
                        db,
                        run_id,
                        task.state_version,
                        TaskStatus::Cancelled,
                        &stamp,
                    )?;
                    db.execute(
                        "UPDATE tasks SET stage='cancelled', updated_at=?1 WHERE task_id=?2",
                        params![stamp, run_id],
                    )?;
                }
                return Ok(run_id);
            }
            if matches!(
                task.status,
                TaskStatus::Queued | TaskStatus::Running | TaskStatus::Pausing
            ) {
                db.execute(
                    "UPDATE study_seed_runs SET consecutive_failures=consecutive_failures+1 WHERE task_id=?1",
                    [run_id],
                )?;
                // A frozen selection outside the current boundary cannot be
                // repaired by retrying preparation with the same inputs.
                let terminal = terminal || (!load_study(db, task.study_id)?.ignore_discovery_watermark
                    && matches!(check_seed_watermarks(db,run_id,None), Err(FactorServiceError::StudyBoundaryViolation(_))));
                if terminal {
                    if task.status == TaskStatus::Queued {
                        db.execute(
                            "UPDATE tasks SET status='failed', stage='failed', state_version=state_version+1,
                             finished_at=?1, updated_at=?1, error_message=?2
                             WHERE task_id=?3 AND status='queued'",
                            params![stamp, message, run_id],
                        )?;
                    } else {
                        TaskStore::transition_task_state_in(
                            db,
                            run_id,
                            task.state_version,
                            TaskStatus::Failed,
                            &stamp,
                        )?;
                        db.execute(
                            "UPDATE tasks SET stage='failed', error_message=?1, updated_at=?2 WHERE task_id=?3",
                            params![message, stamp, run_id],
                        )?;
                    }
                } else if task.status == TaskStatus::Queued {
                    db.execute(
                        "UPDATE tasks SET status='running', state_version=state_version+1,
                         run_epoch=run_epoch+1, started_at=coalesce(started_at,?1),
                         error_message=?2, updated_at=?1
                         WHERE task_id=?3 AND status='queued'",
                        params![stamp, message, run_id],
                    )?;
                } else {
                    db.execute(
                        "UPDATE tasks SET error_message=?1, updated_at=?2 WHERE task_id=?3",
                        params![message, stamp, run_id],
                    )?;
                }
            }
            Ok(run_id)
        })
    }

    pub fn cancel_study_seed_run(&self, run_id: i64) -> Result<StudySeedRunRecord> {
        self.write_seed_run(|db| {
            cancel_run_in(db, run_id, None)?;
            Ok(run_id)
        })
    }

    pub fn cancel_active_study_seed_runs_for_study(&self, study_id: i64) -> Result<usize> {
        self.write_tx(|tx| cancel_study_seeds(tx, study_id, None))
    }

    pub fn retry_study_seed_run(&self, run_id: i64) -> Result<StudySeedRunRecord> {
        self.write_seed_run(|db| {
            let run = seed_run_by_id(db, run_id)?;
            if run.status != StudySeedRunStatus::Failed
                && !(run.status == StudySeedRunStatus::Running && run.consecutive_failures > 0)
            {
                return Err(FactorServiceError::Conflict(
                    "seed run is not failed or waiting to retry".into(),
                ));
            }
            let study = load_study(db, Some(run.study_id))?;
            require_sync_phase(&study)?;
            if study.current_segment_seq != run.segment_seq {
                return Err(FactorServiceError::StudyBoundaryViolation(
                    "mining segment changed".into(),
                ));
            }
            let _task = TaskStore::get_task_in(db, run_id)?
                .ok_or_else(|| FactorServiceError::NotFound(format!("study seed run {run_id}")))?;
            let stamp = now();
            db.execute(
                "UPDATE tasks SET status='queued', stage='queued', state_version=state_version+1,
                 error_message=NULL, finished_at=NULL, enqueued_at=?1, updated_at=?1
                 WHERE task_id=?2",
                params![stamp, run_id],
            )?;
            db.execute(
                "UPDATE study_seed_runs SET consecutive_failures=0 WHERE task_id=?1",
                [run_id],
            )?;
            Ok(run_id)
        })
    }
}
