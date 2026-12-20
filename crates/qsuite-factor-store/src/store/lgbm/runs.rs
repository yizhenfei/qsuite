use super::*;
use FactorStoreError::{Conflict, InvalidInput, StudyBoundaryViolation};
use qsuite_factor_types::combine::CombineReport;
use std::sync::atomic::{AtomicBool, Ordering};

const RUN_SELECT: &str = "SELECT r.task_id,r.study_id,r.segment_seq,r.status,r.target_name,r.description,r.base_factor_id,
 r.input_factor_ids_json,r.combine_config_json,r.done_folds,r.total_folds,r.result_factor_id,
 f.name AS result_factor_name,r.error_message,r.consecutive_failures,r.created_at,r.started_at,r.updated_at,r.finished_at,r.factor_set_id,s.name AS factor_set_name
 FROM study_combine_runs r LEFT JOIN study_factor_sets s ON s.id=r.factor_set_id LEFT JOIN factors f ON f.id=r.result_factor_id";

fn read_run(db: &Connection, r: &rusqlite::Row<'_>) -> Result<StudyCombineRunRecord> {
    let input_factor_ids: Vec<i64> =
        serde_json::from_str(&r.get::<_, String>("input_factor_ids_json")?)?;
    let combine_config = serde_json::from_str(&r.get::<_, String>("combine_config_json")?)?;
    let base_factor_id = r.get("base_factor_id")?;
    let combine_diff = if let Some(id) = base_factor_id {
        let mut names = BTreeMap::new();
        let mut stmt = db.prepare_cached("SELECT name FROM factors WHERE id=?")?;
        for &fid in &input_factor_ids {
            let name: Option<String> = stmt.query_row([fid], |row| row.get(0))?;
            names.insert(fid, name.unwrap_or_else(|| format!("#{fid}")));
        }
        combine_diff(db, id, &names, &combine_config)?
    } else {
        None
    };
    Ok(StudyCombineRunRecord {
        factor_set_id: r.get("factor_set_id")?,
        factor_set_name: r.get("factor_set_name")?,
        id: r.get("task_id")?,
        study_id: r.get("study_id")?,
        segment_seq: r.get("segment_seq")?,
        status: parse_stored(r.get("status")?)?,
        target_name: r.get("target_name")?,
        description: r.get("description")?,
        base_factor_id,
        input_factor_ids,
        combine_config,
        combine_diff,
        done_folds: r.get("done_folds")?,
        total_folds: r.get("total_folds")?,
        result_factor_id: r.get("result_factor_id")?,
        result_factor_name: r.get("result_factor_name")?,
        error_message: r.get("error_message")?,
        consecutive_failures: r.get("consecutive_failures")?,
        created_at: r.get("created_at")?,
        started_at: r.get("started_at")?,
        updated_at: r.get("updated_at")?,
        finished_at: r.get("finished_at")?,
    })
}
fn run_record(db: &Connection, id: i64) -> Result<StudyCombineRunRecord> {
    let mut stmt = db.prepare(&format!("{RUN_SELECT} WHERE r.task_id=?"))?;
    let mut rows = stmt.query([id])?;
    read_run(
        db,
        rows.next()?
            .ok_or_else(|| FactorStoreError::NotFound(format!("combine run #{id}")))?,
    )
}
fn run_detail(db: &Connection, id: i64) -> Result<StudyCombineRunDetail> {
    Ok(StudyCombineRunDetail {
        run: run_record(db, id)?,
        log_text: db.query_row(
            "SELECT log_text FROM study_combine_runs WHERE task_id=?",
            [id],
            |r| r.get(0),
        )?,
    })
}

pub(in crate::store) fn cancel_runs(db: &Connection, study_id: i64, id: Option<i64>) -> Result<()> {
    db.execute(
        "UPDATE study_combine_runs SET status='cancelled',updated_at=?1,finished_at=?1
         WHERE study_id=?2 AND (?3 IS NULL OR task_id=?3) AND status IN ('queued','running')",
        params![now(), study_id, id],
    )?;
    Ok(())
}

fn validated_inputs(
    db: &Connection,
    study_id: i64,
    requested: Option<&[i64]>,
    set_id: Option<i64>,
) -> Result<Vec<i64>> {
    let accepted = db
        .prepare(
            "SELECT f.id FROM study_factors sf JOIN factors f ON f.id=sf.factor_id
 WHERE sf.study_id=?1 AND (sf.status='accepted' OR (?3 AND sf.status='evaluated')) AND f.kind='expr' AND (?2 IS NULL OR f.id IN (SELECT factor_id FROM study_factor_set_items WHERE set_id=?2)) ORDER BY f.id",
        )?
        .query_map(params![study_id,set_id.filter(|_|requested.is_none()),requested.is_some()||set_id.is_some()], |r| r.get(0))?
        .collect::<rusqlite::Result<Vec<i64>>>()?;
    let ids = if let Some(ids) = requested {
        let mut ids = ids.to_vec();
        ids.sort_unstable();
        ids.dedup();
        if let Some(id) = ids.iter().find(|id| accepted.binary_search(id).is_err()) {
            return Err(InvalidInput(format!(
                "factor #{id} is not an evaluated or accepted expression in this study"
            )));
        }
        ids
    } else {
        accepted
    };
    if ids.len() < 2 {
        return Err(InvalidInput(
            if requested.is_none() && set_id.is_none() {
                "at least two accepted expressions are required"
            } else {
                "at least two evaluated or accepted expressions are required"
            }
            .into(),
        ));
    }
    Ok(ids)
}

fn check_duplicates(
    db: &Connection,
    study_id: i64,
    name: Option<&str>,
    ids: &[i64],
    config: &CombineConfig,
) -> Result<()> {
    let canonical = serde_json::to_string(config)?;
    let mut stmt = db.prepare(
        "SELECT task_id,target_name,input_factor_ids_json,combine_config_json,0 FROM study_combine_runs
 WHERE study_id=?1 AND status IN ('queued','running')
 UNION ALL SELECT f.id,f.name,s.input_factors_json,s.combine_config_json,1 FROM study_factors sf
 JOIN factors f ON f.id=sf.factor_id JOIN factor_lgbm_specs s ON s.factor_id=f.id
 WHERE sf.study_id=?1 AND f.kind='lgbm'",
    )?;
    let mut rows = stmt.query([study_id])?;
    while let Some(r) = rows.next()? {
        let id: i64 = r.get(0)?;
        let model: bool = r.get(4)?;
        if !model && name.is_some() && name == r.get::<_, Option<String>>(1)?.as_deref() {
            return Err(Conflict(format!("name reserved by combine run #{id}")));
        }
        let saved: CombineConfig = serde_json::from_str(&r.get::<_, String>(3)?)?;
        if serde_json::to_string(&saved)? != canonical {
            continue;
        }
        let raw: String = r.get(2)?;
        let mut existing: Vec<i64> = if model {
            serde_json::from_str::<Vec<LgbmInputFactorSnapshot>>(&raw)?
                .into_iter()
                .filter_map(|s| s.id)
                .collect()
        } else {
            serde_json::from_str(&raw)?
        };
        existing.sort_unstable();
        if existing == ids {
            let kind = if model { "model" } else { "combine run" };
            return Err(Conflict(format!(
                "same combination already exists as {kind} #{id}"
            )));
        }
    }
    Ok(())
}

impl FactorStore {
    pub fn prepare_combine_retry_in(tx: &Transaction<'_>, task_id: i64) -> Result<Option<String>> {
        let (study_id, name, inputs, config): (i64, Option<String>, String, String) = tx
            .query_row(
                "SELECT study_id,target_name,input_factor_ids_json,combine_config_json
                 FROM study_combine_runs WHERE task_id=?",
                [task_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )?;
        let mut ids: Vec<i64> = serde_json::from_str(&inputs)?;
        ids.sort_unstable();
        // Retry names can change, but input and configuration reservations still apply.
        check_duplicates(tx, study_id, None, &ids, &serde_json::from_str(&config)?)?;
        Ok(name)
    }

    pub fn create_study_combine_run(
        &self,
        study_target: Option<&str>,
        input: &CreateStudyCombineRunInput,
    ) -> Result<StudyCombineRunRecord> {
        self.write_tx(|tx| {
            let study = load_study(tx, Some(study::resolve_id(tx, study_target)?))?;
            require_phase(&study, PhaseKind::FactorCombine)?;
            input
                .combine_config
                .validate()
                .map_err(|e| InvalidInput(e.to_string()))?;
            let name = input
                .target_name
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty());
            if let Some(name) = name {
                validate_factor_name(name)?;
                let existing = tx
                    .query_row(
                        "SELECT f.id FROM factors f JOIN study_factors sf ON sf.factor_id=f.id
  WHERE sf.study_id=? AND f.name=?",
                        params![study.id, name],
                        |r| r.get(0),
                    )
                    .optional()?;
                if let Some(existing_id) = existing {
                    return Err(FactorStoreError::DuplicateName {
                        existing_id,
                        name: name.into(),
                    });
                }
            }
            if let Some(base) = input.base_factor_id
            && !tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM study_factors sf JOIN factors f ON f.id=sf.factor_id
 WHERE sf.study_id=? AND f.id=? AND f.kind='lgbm')",
                [study.id, base],
                |r| r.get::<_, bool>(0),
            )?
        {
            return Err(InvalidInput(format!("invalid base model #{base}")));
        }
            factor_sets::validate_link(tx, study.id, input.factor_set_id)?;
            let ids = validated_inputs(
                tx,
                study.id,
                input.input_factor_ids.as_deref(),
                input.factor_set_id,
            )?;
            check_duplicates(tx, study.id, name, &ids, &input.combine_config)?;
            use qsuite_storage::tasks::{TaskKind, TaskPriority, TaskStore};
            let task_id = TaskStore::create_task_in(
                tx,
                TaskKind::Combine,
                name.unwrap_or("因子组合"),
                Some(study.id),
                TaskPriority::Normal,
                None,
                &now(),
            )?;
            tx.execute(
                "INSERT INTO study_combine_runs(task_id,
                study_id,segment_seq,status,target_name,description,base_factor_id,
                input_factor_ids_json,combine_config_json,created_at,updated_at,factor_set_id
             ) VALUES(?10,?1,?2,'queued',?3,?4,?5,?6,?7,?8,?8,?9)",
                params![
                    study.id,
                    study.current_segment_seq,
                    name,
                    input.description,
                    input.base_factor_id,
                    serde_json::to_string(&ids)?,
                    serde_json::to_string(&input.combine_config)?,
                    now(),
                    input.factor_set_id,
                    task_id,
                ],
            )?;
            run_record(tx, tx.last_insert_rowid())
        })
    }

    pub fn list_study_combine_runs(
        &self,
        study_id: i64,
        status: Option<StudyCombineRunStatus>,
        limit: usize,
    ) -> Result<Vec<StudyCombineRunRecord>> {
        self.list_combine_runs(study_id, status, false, limit)
    }

    pub fn list_ended_study_combine_runs(
        &self,
        study_id: i64,
        limit: usize,
    ) -> Result<Vec<StudyCombineRunRecord>> {
        self.list_combine_runs(study_id, None, true, limit)
    }

    fn list_combine_runs(
        &self,
        study_id: i64,
        status: Option<StudyCombineRunStatus>,
        ended: bool,
        limit: usize,
    ) -> Result<Vec<StudyCombineRunRecord>> {
        let Some(db) = self.open_ro_if_exists()? else {
            return Ok(vec![]);
        };
        let mut stmt = db.prepare(&format!("{RUN_SELECT} WHERE r.study_id=?1 AND (?2 IS NULL OR r.status=?2)
            AND (NOT ?4 OR r.status IN ('completed','cancelled','failed')) ORDER BY r.task_id DESC LIMIT ?3"))?;
        let mut rows = stmt.query(params![
            study_id,
            status.map(|s| s.to_string()),
            i64::try_from(limit).unwrap_or(i64::MAX),
            ended
        ])?;
        let mut runs = vec![];
        while let Some(row) = rows.next()? {
            runs.push(read_run(&db, row)?);
        }
        Ok(runs)
    }
    pub fn get_study_combine_run(&self, id: i64) -> Result<StudyCombineRunDetail> {
        let mut db = self
            .open_ro_if_exists()?
            .ok_or_else(|| FactorStoreError::NotFound(format!("combine run #{id}")))?;
        let tx = db.transaction()?;
        run_detail(&tx, id)
    }
    pub fn latest_study_combine_run_id(&self) -> Result<i64> {
        let Some(db) = self.open_ro_if_exists()? else {
            return Ok(0);
        };
        Ok(db.query_row(
            "SELECT coalesce(max(task_id),0) FROM study_combine_runs",
            [],
            |row| row.get(0),
        )?)
    }

    pub fn next_pending_combine_run(&self) -> Result<Option<StudyCombineRunRecord>> {
        self.next_pending_combine_run_excluding(&[])
    }

    pub fn next_pending_combine_run_excluding(
        &self,
        excluded: &[i64],
    ) -> Result<Option<StudyCombineRunRecord>> {
        let Some(db) = self.open_ro_if_exists()? else {
            return Ok(None);
        };
        let mut stmt = db.prepare(&format!(
            "{RUN_SELECT} WHERE r.status IN ('queued','running')
            AND r.task_id NOT IN (SELECT value FROM json_each(?1))
            ORDER BY CASE r.status WHEN 'running' THEN 0 ELSE 1 END,r.task_id ASC LIMIT 1"
        ))?;
        let mut rows = stmt.query([serde_json::to_string(excluded)?])?;
        rows.next()?.map(|r| read_run(&db, r)).transpose()
    }
    pub fn cancel_study_combine_run(
        &self,
        study_target: Option<&str>,
        run_id: i64,
    ) -> Result<StudyCombineRunRecord> {
        self.write_tx(|tx| {
            let study_id = study::resolve_id(tx, study_target)?;
            cancel_runs(tx, study_id, Some(run_id))?;
            let run = run_record(tx, run_id)?;
            if run.study_id != study_id {
                return Err(FactorStoreError::NotFound(format!("combine run #{run_id}")));
            }
            Ok(run)
        })
    }
    pub fn record_study_combine_run_failure(
        &self,
        run_id: i64,
        error: &str,
        terminal: bool,
    ) -> Result<StudyCombineRunRecord> {
        self.write_tx(|tx| {
            tx.execute(
                "UPDATE study_combine_runs SET consecutive_failures=consecutive_failures+1,
                    error_message=?1, status=CASE WHEN ?2 THEN 'failed' ELSE 'running' END,
                    updated_at=?3,finished_at=CASE WHEN ?2 THEN ?3 END,
                    log_text=log_text||?1||char(10)
                 WHERE task_id=?4 AND status IN ('queued','running')",
                params![error, terminal, now(), run_id],
            )?;
            run_record(tx, run_id)
        })
    }
}

fn generated_name(db: &Connection, run: &StudyCombineRunRecord) -> Result<String> {
    let prefix = format!(
        "lgbm_{}d_f{}_v",
        run.combine_config.label_horizon,
        run.input_factor_ids.len()
    );
    let mut stmt = db.prepare("SELECT EXISTS(SELECT 1 FROM factors WHERE name=?1) OR EXISTS(SELECT 1 FROM study_combine_runs WHERE target_name=?1 AND status IN ('running','queued'))")?;
    for seq in 1.. {
        let name = format!("{prefix}{seq}");
        if !stmt.query_row([&name], |r| r.get::<_, bool>(0))? {
            return Ok(name);
        }
    }
    unreachable!()
}

impl FactorStore {
    pub fn list_active_study_combine_runs(&self) -> Result<Vec<StudyCombineRunRecord>> {
        let Some(db) = self.open_ro_if_exists()? else {
            return Ok(Vec::new());
        };
        let mut stmt = db.prepare(&format!(
            "{RUN_SELECT} WHERE r.status IN ('queued','running')
            ORDER BY CASE r.status WHEN 'running' THEN 0 ELSE 1 END, r.task_id"
        ))?;
        let mut rows = stmt.query([])?;
        let mut runs = vec![];
        while let Some(row) = rows.next()? {
            runs.push(read_run(&db, row)?);
        }
        Ok(runs)
    }

    pub fn mark_study_combine_run_running(&self, run_id: i64) -> Result<StudyCombineRunRecord> {
        self.write_tx(|tx| {
            let run = run_record(tx, run_id)?;
            if !matches!(
                run.status,
                StudyCombineRunStatus::Running | StudyCombineRunStatus::Queued
            ) {
                return Ok(run);
            }
            let study = load_study(tx, Some(run.study_id))?;
            require_phase(&study, PhaseKind::FactorCombine)?;
            if study.current_segment_seq != run.segment_seq {
                return Err(StudyBoundaryViolation("combination segment changed".into()));
            }
            tx.execute(
                "UPDATE study_combine_runs SET status='running',started_at=coalesce(started_at,?1),
                    updated_at=?1,error_message=NULL,done_folds=0,total_folds=0 WHERE task_id=?2",
                params![now(), run_id],
            )?;
            run_record(tx, run_id)
        })
    }

    pub fn study_combine_inputs(
        &self,
        run: &StudyCombineRunRecord,
    ) -> Result<(StudyRecord, Vec<FactorRecord>)> {
        let mut db = self.initialized_reader()?;
        let tx = db.transaction()?;
        let study = load_study(&tx, Some(run.study_id))?;
        let factors = run
            .input_factor_ids
            .iter()
            .map(|&id| record(&tx, study.id, id))
            .collect::<Result<_>>()?;
        Ok((study, factors))
    }

    pub fn record_study_combine_run_progress(
        &self,
        run_id: i64,
        done: usize,
        total: usize,
        line: &str,
    ) -> Result<bool> {
        self.write_tx(|tx| {
            let stamp = now();
            let changed = tx.execute(
                "UPDATE study_combine_runs SET done_folds=?,total_folds=?,
                    log_text=log_text||?,updated_at=? WHERE task_id=? AND status='running'",
                params![done, total, line, &stamp, run_id],
            )?;
            if changed == 1
                && total > 0
                && tx
                    .prepare_cached(
                        "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='tasks'",
                    )?
                    .exists([])?
            {
                let next_stage = if done >= total {
                    Some("评估")
                } else if done > 0 || line.contains("滚动训练") {
                    Some("训练")
                } else {
                    Some("样本准备")
                };
                if let Some(stage) = next_stage {
                    tx.execute(
                        "UPDATE tasks SET stage=?1, updated_at=?2
                         WHERE task_id=?3 AND status='running' AND stage IS NOT ?1",
                        params![stage, &stamp, run_id],
                    )?;
                }
            }
            Ok(changed == 1)
        })
    }

    pub fn complete_study_combine_run(
        &self,
        run_id: i64,
        report: &CombineReport,
        input_factors: &[LgbmInputFactorSnapshot],
        model_blob_sha256: &str,
        stop: Option<&AtomicBool>,
    ) -> Result<Option<StudyCombineRunRecord>> {
        self.write_tx(|tx| {
            let run = run_record(tx, run_id)?;
            if run.status != StudyCombineRunStatus::Running
                || stop.is_some_and(|s| s.load(Ordering::Acquire))
            {
                return Ok(None);
            }
            let study = load_study(tx, Some(run.study_id))?;
            if study.current_segment_seq != run.segment_seq {
                return Err(StudyBoundaryViolation("combination segment changed".into()));
            }
            let name = match &run.target_name {
                Some(name) => name.clone(),
                None => generated_name(tx, &run)?,
            };
            let (factor, _) = register(
                tx,
                run.study_id,
                CreateLgbmFactorInput {
                    name: Some(&name),
                    description: run.description.as_deref(),
                    base_factor_id: run.base_factor_id,
                    factor_set_id: run.factor_set_id,
                    parent_ids: &run.input_factor_ids,
                    train_min_list_days: study.min_list_days,
                    input_factors,
                    model_blob_sha256,
                    report,
                },
            )?;
            let stamp = now();
            let folds = report.folds.len() as i64;
            if tx
                .prepare_cached("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='tasks'")?
                .exists([])?
            {
                tx.execute(
                    "UPDATE tasks
                     SET stage='归档', progress_done=?1, progress_total=?1, progress_unit='折', updated_at=?2
                     WHERE task_id=?3",
                    params![folds, &stamp, run_id],
                )?;
            }
            tx.execute(
                "UPDATE study_combine_runs SET status='completed',result_factor_id=?1,
                    updated_at=?2,finished_at=?2,consecutive_failures=0,error_message=NULL
                 WHERE task_id=?3",
                params![factor.id, &stamp, run_id],
            )?;
            let saved = run_record(tx, run_id)?;
            if stop.is_some_and(|s| s.load(Ordering::Acquire)) {
                return Err(FactorStoreError::Interrupted(
                    "combination interrupted".into(),
                ));
            }
            Ok(Some(saved))
        })
    }

    pub fn study_single_factor_benchmark(
        &self,
        study_id: i64,
        segment_seq: Option<i32>,
    ) -> Result<Option<SingleFactorBenchmark>> {
        let mut db = self
            .open_ro_if_exists()?
            .ok_or_else(|| FactorStoreError::StudyNotFound(study_id.to_string()))?;
        let tx = db.transaction()?;
        let study = load_study(&tx, Some(study_id))?;
        let seq = segment_seq.unwrap_or(study.current_segment_seq);
        eval::check_seq(&study, seq)?;
        Ok(tx
            .query_row(
                "SELECT f.id,f.name,e.ir,e.fitness,e.rank_ic_ir,e.ann_excess_return
 FROM study_factors sf JOIN factors f ON f.id=sf.factor_id
 JOIN study_segment_evals a ON a.study_id=sf.study_id AND a.factor_id=f.id
 JOIN factor_evals e ON e.id=a.eval_id
 WHERE sf.study_id=?1 AND a.segment_seq=?2 AND sf.status IN ('evaluated','accepted') AND f.kind='expr'
 ORDER BY e.ir DESC NULLS LAST,e.fitness DESC NULLS LAST,f.id ASC LIMIT 1",
                params![study_id, seq],
                |r| {
                    Ok(SingleFactorBenchmark {
                        factor_id: r.get(0)?,
                        name: r.get(1)?,
                        segment_seq: seq,
                        ir: r.get(2)?,
                        fitness: r.get(3)?,
                        rank_ic_ir: r.get(4)?,
                        ann_excess_return: r.get(5)?,
                    })
                },
            )
            .optional()?)
    }

    pub fn pending_lgbm_evaluations(
        &self,
        study_id: i64,
        segment_seq: i32,
    ) -> Result<(StudyRecord, Vec<(FactorRecord, LgbmFactorSpec)>)> {
        let mut conn = self
            .open_ro_if_exists()?
            .ok_or_else(|| FactorStoreError::StudyNotFound(study_id.to_string()))?;
        let db = conn.transaction()?;
        let study = load_study(&db, Some(study_id))?;
        eval::check_seq(&study, segment_seq)?;
        let ids = db
            .prepare(
                "SELECT f.id FROM study_factors sf JOIN factors f ON f.id=sf.factor_id
             WHERE sf.study_id=?1 AND sf.status='accepted' AND f.kind='lgbm'
             AND NOT EXISTS(
                SELECT 1 FROM study_segment_evals
                WHERE study_id=?1 AND factor_id=f.id AND segment_seq=?2
             ) ORDER BY f.id",
            )?
            .query_map(params![study_id, segment_seq], |r| r.get(0))?
            .collect::<rusqlite::Result<Vec<i64>>>()?;
        let models = ids
            .into_iter()
            .map(|id| Ok((record(&db, study_id, id)?, load_spec(&db, study_id, id)?)))
            .collect::<Result<Vec<_>>>()?;
        Ok((study, models))
    }
}
