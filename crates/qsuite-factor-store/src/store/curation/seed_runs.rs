use super::*;

fn read_seed_run(r: &rusqlite::Row<'_>) -> Result<StudySeedRunRecord> {
    Ok(StudySeedRunRecord {
        id: r.get("task_id")?,
        study_id: r.get("study_id")?,
        segment_seq: r.get("segment_seq")?,
        status: parse_stored(r.get("status")?)?,
        phase: parse_stored(r.get("phase")?)?,
        options: serde_json::from_str(&r.get::<_, String>("options_json")?)?,
        candidates_total: r.get("candidates_total")?,
        evaluated_count: r.get("evaluated_count")?,
        eval_cache_hits: r.get("eval_cache_hits")?,
        signal_passed_count: r.get("signal_passed_count")?,
        quality_passed_count: r.get("quality_passed_count")?,
        deduped_count: r.get("deduped_count")?,
        corr_rejected_count: r.get("corr_rejected_count")?,
        accepted_count: r.get("accepted_count")?,
        flipped_count: r.get("flipped_count")?,
        already_in_study_count: r.get("already_in_study_count")?,
        consecutive_failures: r.get("consecutive_failures")?,
        resume_count: r.get("resume_count")?,
        report: r
            .get::<_, Option<String>>("report_json")?
            .as_deref()
            .map(serde_json::from_str)
            .transpose()?,
        error_message: r.get("error_message")?,
        created_at: r.get("created_at")?,
        started_at: r.get("started_at")?,
        updated_at: r.get("updated_at")?,
        finished_at: r.get("finished_at")?,
    })
}

pub(super) fn seed_run_by_id(db: &Connection, id: i64) -> Result<StudySeedRunRecord> {
    let mut stmt = db.prepare("SELECT * FROM study_seed_runs WHERE task_id=?")?;
    let mut rows = stmt.query([id])?;
    read_seed_run(
        rows.next()?
            .ok_or_else(|| FactorStoreError::NotFound(format!("study seed run {id}")))?,
    )
}

fn require_available(db: &Connection, study_id: i64, except: Option<i64>) -> Result<()> {
    if db
        .prepare(
            "SELECT 1 FROM study_seed_runs WHERE study_id=? AND task_id IS NOT ?
         AND status IN ('queued','running')",
        )?
        .exists(params![study_id, except])?
    {
        return Err(FactorStoreError::Conflict(
            "study seed already in progress".into(),
        ));
    }
    Ok(())
}

fn close_curation(db: &Connection, id: i64) -> Result<()> {
    db.execute(
        "UPDATE factor_curation_runs SET status='failed',error_message='seed interrupted',
         finished_at=? WHERE seed_run_id=? AND status='running'",
        params![now(), id],
    )?;
    Ok(())
}

pub(in crate::store) fn cancel_study_seeds(db: &Connection, study_id: i64) -> Result<usize> {
    let id = db
        .query_row(
            "SELECT task_id FROM study_seed_runs WHERE study_id=? AND status IN ('queued','running')",
            [study_id],
            |r| r.get(0),
        )
        .optional()?;
    match id {
        Some(id) => cancel_run(db, id),
        None => Ok(0),
    }
}

fn cancel_run(db: &Connection, id: i64) -> Result<usize> {
    let count = db.execute(
        "UPDATE study_seed_runs SET status='cancelled',phase='cancelled',
         updated_at=?1,finished_at=?1 WHERE task_id=?2 AND status IN ('queued','running')",
        params![now(), id],
    )?;
    if count > 0 {
        close_curation(db, id)?;
    }
    Ok(count)
}

impl FactorStore {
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
        self.write_seed_run(|db| {
            let id = study::resolve_id(db, study_target)?;
            let study = load_study(db, Some(id))?;
            require_phase(&study, PhaseKind::FactorMining)?;
            if !(0.0..=1.0).contains(&opts.max_abs_rank_corr)
                || !(0.0..=1.0).contains(&opts.min_rank_ic_mean)
                || opts
                    .min_autocorr
                    .is_some_and(|v| !(-1.0..=1.0).contains(&v))
                || !opts.min_fitness.is_finite()
                || opts.min_ir.is_some_and(|v| !v.is_finite())
                || opts
                    .max_two_sided_turnover
                    .is_some_and(|v| !v.is_finite() || v < 0.0)
                || opts
                    .min_positive_year_ratio
                    .is_some_and(|v| !(0.0..=1.0).contains(&v))
            {
                return Err(invalid("invalid seed thresholds"));
            }
            require_available(db, id, None)?;
            use qsuite_storage::tasks::{TaskKind, TaskPriority, TaskStore};
            let task_id = TaskStore::create_task_in(
                db,
                TaskKind::Seed,
                "种子导入",
                Some(id),
                TaskPriority::Normal,
                None,
                &now(),
            )?;
            db.execute(
                "INSERT INTO study_seed_runs
                 (task_id,study_id,segment_seq,status,options_json,created_at,updated_at)
                 VALUES(?5,?1,?2,'queued',?3,?4,?4)",
                params![
                    id,
                    study.current_segment_seq,
                    serde_json::to_string(opts)?,
                    now(),
                    task_id
                ],
            )?;
            Ok(db.last_insert_rowid())
        })
    }

    pub fn get_study_seed_run(&self, run_id: i64) -> Result<StudySeedRunRecord> {
        let db = self
            .open_ro_if_exists()?
            .ok_or_else(|| FactorStoreError::NotFound(run_id.to_string()))?;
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
            "SELECT * FROM study_seed_runs WHERE study_id=? ORDER BY task_id DESC LIMIT ?",
            params![study_id, i64::try_from(limit).unwrap_or(i64::MAX)],
        )
    }

    pub fn estimate_study_seed_candidates(&self, study_id: i64) -> Result<usize> {
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(0);
        };
        Ok(conn.query_row(
            "SELECT count(*) FROM factors f
             LEFT JOIN factor_curations c ON c.factor_id = f.id
             WHERE f.kind = 'expr'
               AND NOT EXISTS (SELECT 1 FROM study_factors sf WHERE sf.study_id = ?1 AND sf.factor_id = f.id)
               AND COALESCE(c.manual_override, '') != 'force_skip'
               AND (c.factor_id IS NULL OR c.manual_override = 'force_keep' OR c.verdict IN ('keep', 'empirical_deadwood'))",
            [study_id], |r| r.get(0),
        )?)
    }

    pub fn list_active_study_seed_runs(&self) -> Result<Vec<StudySeedRunRecord>> {
        self.query_seed_runs(
            "SELECT * FROM study_seed_runs WHERE status IN ('queued','running') ORDER BY task_id",
            [],
        )
    }

    pub fn mark_study_seed_run_running(
        &self,
        run_id: i64,
        is_resume: bool,
    ) -> Result<StudySeedRunRecord> {
        self.write_seed_run(|db| {
            if db.execute(
                "UPDATE study_seed_runs SET status='running',started_at=coalesce(started_at,?1),
                 updated_at=?1,resume_count=resume_count+?2,error_message=NULL
                 WHERE task_id=?3 AND status IN ('queued','running')",
                params![now(), is_resume, run_id],
            )? > 0
            {
                close_curation(db, run_id)?;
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
            if db.execute(
                "UPDATE study_seed_runs SET consecutive_failures=consecutive_failures+1,
                 error_message=?1,updated_at=?2,status=CASE WHEN ?3 THEN 'failed' ELSE 'running' END,
                 phase=CASE WHEN ?3 THEN 'failed' ELSE phase END,finished_at=CASE WHEN ?3 THEN ?2 END
                 WHERE task_id=?4 AND status IN ('queued','running')",
                params![message, now(), terminal, run_id],
            )? > 0 {
                close_curation(db,run_id)?;
            }
            Ok(run_id)
        })
    }

    pub fn cancel_study_seed_run(&self, run_id: i64) -> Result<StudySeedRunRecord> {
        self.write_seed_run(|db| {
            cancel_run(db, run_id)?;
            Ok(run_id)
        })
    }

    pub fn cancel_active_study_seed_runs_for_study(&self, study_id: i64) -> Result<usize> {
        self.write_tx(|tx| cancel_study_seeds(tx, study_id))
    }

    pub fn retry_study_seed_run(&self, run_id: i64) -> Result<StudySeedRunRecord> {
        self.write_seed_run(|db| {
            let run = seed_run_by_id(db, run_id)?;
            if run.status != StudySeedRunStatus::Failed
                && !(run.status == StudySeedRunStatus::Running && run.consecutive_failures > 0)
            {
                return Err(FactorStoreError::Conflict(
                    "seed run is not failed or waiting to retry".into(),
                ));
            }
            let study = load_study(db, Some(run.study_id))?;
            require_phase(&study, PhaseKind::FactorMining)?;
            if study.current_segment_seq != run.segment_seq {
                return Err(FactorStoreError::StudyBoundaryViolation(
                    "mining segment changed".into(),
                ));
            }
            require_available(db, run.study_id, Some(run_id))?;
            db.execute(
                "UPDATE study_seed_runs SET status='queued',phase='queued',consecutive_failures=0,
                error_message=NULL,finished_at=NULL,updated_at=? WHERE task_id=?",
                params![now(), run_id],
            )?;
            Ok(run_id)
        })
    }
}
