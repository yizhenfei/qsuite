use super::*;
use FactorStoreError::InvalidInput;
use qsuite_storage::blobs::validate_sha256;
use qsuite_storage::tasks::{TaskKind, TaskPriority, TaskStore};

const ACCEPTED_IDS: &str =
    "SELECT factor_id FROM study_factors WHERE study_id=? AND status='accepted' ORDER BY factor_id";

fn mining_study(tx: &Connection, id: Option<i64>, seq: Option<i32>) -> Result<StudyRecord> {
    let study = load_study(tx, id)?;
    require_phase(&study, PhaseKind::FactorMining)?;
    if seq.is_some_and(|seq| seq != study.current_segment_seq) {
        return Err(FactorStoreError::StudyBoundaryViolation(
            "inactive GRU mining segment".into(),
        ));
    }
    Ok(study)
}
impl FactorStore {
    pub fn create_gru_factor(
        &self,
        input: CreateGruFactorInput<'_>,
    ) -> Result<(FactorRecord, i64)> {
        let prepared_fp = input
            .fingerprint
            .map(|fp| self.prepare_fingerprint_blob(fp))
            .transpose()?;
        self.write_tx(|tx| {
            Self::create_gru_factor_with_prepared_fp_in(tx, input, prepared_fp.as_deref())
        })
    }

    pub fn accepted_factor_ids_in_study(&self, study_id: i64) -> Result<Vec<i64>> {
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(Vec::new());
        };
        let mut stmt = conn.prepare(ACCEPTED_IDS)?;
        Ok(stmt
            .query_map([study_id], |row| row.get(0))?
            .collect::<rusqlite::Result<_>>()?)
    }

    pub fn accepted_factor_ids_match_in(
        tx: &Transaction<'_>,
        study_id: i64,
        expected: &[i64],
    ) -> Result<bool> {
        let mut stmt = tx.prepare(ACCEPTED_IDS)?;
        let mut rows = stmt.query([study_id])?;
        for &id in expected {
            if rows.next()?.map(|row| row.get::<_, i64>(0)).transpose()? != Some(id) {
                return Ok(false);
            }
        }
        Ok(rows.next()?.is_none())
    }

    pub fn create_gru_factor_with_prepared_fp_in(
        tx: &Transaction<'_>,
        input: CreateGruFactorInput<'_>,
        prepared_fp_sha256: Option<&str>,
    ) -> Result<(FactorRecord, i64)> {
        validate_sha256(input.model_blob_sha256).map_err(|e| InvalidInput(e.to_string()))?;
        input
            .gru_config
            .validate(input.extra_factors.len())
            .map_err(|e| InvalidInput(e.to_string()))?;
        let study = mining_study(tx, input.study_id, input.segment_seq)?;
        let sid = study.id;
        let seq = study.current_segment_seq;
        factor_sets::validate_link(tx, sid, input.factor_set_id)?;
        let report = input.report;
        let c = &report.config;
        eval::check_range(
            &study,
            seq,
            &c.start_date.to_string(),
            &c.end_date.to_string(),
        )?;
        let origin = match input.source {
            FactorSource::Manual => StudyFactorOrigin::Manual,
            FactorSource::Gru => StudyFactorOrigin::Mined,
            FactorSource::Llm => return Err(InvalidInput("invalid GRU source".into())),
        };
        if !matches!(
            input.status,
            FactorStatus::Evaluated | FactorStatus::Accepted
        ) {
            return Err(InvalidInput("invalid trained factor status".into()));
        }
        if let Some(name) = input.name {
            validate_factor_name(name)?;
        }
        let id = if let Some(id) = reusable(tx, sid, &report.expr_hash, FactorKind::Gru)? {
            eval::check_end(&study, seq, &load_spec(tx, id)?.train_end_date)?;
            id
        } else {
            check_name(tx, input.name, 0)?;
            const INSERT_FACTOR: &str =
                "INSERT INTO factors(name, description, expr_toml, expr_hash, kind, source,
                 created_at, updated_at) VALUES(?1, ?2, '', ?3, 'gru', ?4, ?5, ?5)";
            tx.execute(
                INSERT_FACTOR,
                params![
                    input.name,
                    input.description,
                    report.expr_hash,
                    input.source.to_string(),
                    now()
                ],
            )?;
            let id = tx.last_insert_rowid();
            let mut parents = BTreeSet::new();
            for extra in input.extra_factors {
                if let Some(parent) = extra.id {
                    const CHECK_PARENT: &str =
                        "SELECT 1 FROM factors f JOIN study_factors sf ON sf.factor_id=f.id
                         WHERE f.id=? AND f.kind='expr' AND f.expr_hash=? AND sf.study_id=?";
                    if !tx
                        .prepare(CHECK_PARENT)?
                        .exists(params![parent, extra.expr_hash, sid])?
                    {
                        return Err(InvalidInput(format!("invalid GRU parent #{parent}")));
                    }
                    if parents.insert(parent) {
                        tx.execute(
                            "INSERT INTO factor_parents(child_id,parent_id) VALUES(?,?)",
                            [id, parent],
                        )?;
                    }
                }
            }
            const INSERT_SPEC: &str =
                "INSERT INTO factor_gru_specs(factor_id, train_universe, train_benchmark,
                 train_min_list_days, train_start_date, train_end_date, gru_config_json,
                 extra_factors_json, model_blob_sha256, folds_json, oos_predicted_cells,
                 factor_set_id) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
            tx.execute(
                INSERT_SPEC,
                params![
                    id,
                    c.universe,
                    c.benchmark,
                    c.min_list_days,
                    c.start_date.to_string(),
                    c.end_date.to_string(),
                    serde_json::to_string(input.gru_config)?,
                    serde_json::to_string(input.extra_factors)?,
                    input.model_blob_sha256,
                    serde_json::to_string(input.folds)?,
                    input.oos_predicted_cells,
                    input.factor_set_id,
                ],
            )?;
            id
        };
        attach(tx, sid, id, origin)?;
        let eval_id = eval::archive_eval(tx, &study, seq, &record(tx, sid, id)?, report)?;
        if input.status == FactorStatus::Accepted {
            tx.execute(
                "UPDATE study_factors SET status='accepted' WHERE study_id=? AND factor_id=?",
                [sid, id],
            )?;
        }
        if let (Some(fp), Some(sha)) = (input.fingerprint, prepared_fp_sha256) {
            Self::write_prepared_fingerprints_in(tx, &[(id, fp, sha)])?;
        }
        Ok((record(tx, sid, id)?, eval_id))
    }

    pub fn create_gru_mining_run(
        &self,
        input: CreateGruMiningRunInput<'_>,
    ) -> Result<GruMiningRunRecord> {
        self.write_tx(|tx| Self::create_gru_mining_run_in(tx, input))
    }

    pub fn create_gru_mining_run_in(
        tx: &Transaction<'_>,
        input: CreateGruMiningRunInput<'_>,
    ) -> Result<GruMiningRunRecord> {
        let seq = if input.study_id.is_some() {
            Some(mining_study(tx, input.study_id, input.segment_seq)?.current_segment_seq)
        } else if input.segment_seq.is_some() {
            return Err(InvalidInput("segment requires study".into()));
        } else {
            None
        };
        let config = toml::from_str::<toml::Table>(input.config_toml).ok();
        let title = config
            .as_ref()
            .and_then(|cfg| cfg.get("name"))
            .and_then(toml::Value::as_str)
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| match input.trials_total {
                1 => "GRU 定向训练".into(),
                n => format!("GRU 因子挖掘 ({n} 次试验)"),
            });
        let stamp = now();
        let task_id = TaskStore::create_task_in(
            tx,
            TaskKind::Gru,
            &title,
            input.study_id,
            TaskPriority::Normal,
            None,
            &stamp,
        )?;
        tx.execute(
            "UPDATE tasks SET progress_unit='试验' WHERE task_id=?",
            [task_id],
        )?;
        Ok(tx.query_row(
            "INSERT INTO gru_mining_runs(task_id, study_id, segment_seq, config_hash, config_toml, status,
                 trials_total, started_at, updated_at) VALUES(?1, ?2, ?3, ?4, ?5, 'queued', ?6, ?7, ?7)
                 RETURNING *",
            params![
                task_id,
                input.study_id,
                seq,
                input.config_hash,
                input.config_toml,
                input.trials_total,
                stamp
            ],
            GruMiningRunRecord::read,
        )?)
    }

    pub fn gru_run_in(tx: &Connection, study_id: i64, id: i64) -> Result<GruMiningRunRecord> {
        tx.query_row(
            "SELECT * FROM gru_mining_runs WHERE task_id=? AND study_id=?",
            [id, study_id],
            GruMiningRunRecord::read,
        )
        .optional()?
        .ok_or_else(|| FactorStoreError::NotFound(format!("GRU run #{id}")))
    }

    pub fn gru_run_detail(
        &self,
        target: &str,
        id: i64,
    ) -> Result<(GruMiningRunRecord, Vec<GruMiningAttemptRecord>)> {
        let mut db = self.initialized_reader()?;
        let tx = db.transaction()?;
        let study = Self::resolve_study_in(&tx, Some(target))?;
        let run = Self::gru_run_in(&tx, study.id, id)?;
        let attempts = Self::gru_attempts_in(&tx, id)?;
        Ok((run, attempts))
    }

    pub fn get_gru_mining_run(&self, id: i64) -> Result<GruMiningRunRecord> {
        Ok(self.initialized_reader()?.query_row(
            "SELECT * FROM gru_mining_runs WHERE task_id=?",
            [id],
            GruMiningRunRecord::read,
        )?)
    }

    pub fn list_gru_mining_runs(&self, study_id: Option<i64>) -> Result<Vec<GruMiningRunRecord>> {
        let conn = self.initialized_reader()?;
        Ok(conn
            .prepare("SELECT * FROM gru_mining_runs WHERE study_id IS ? ORDER BY task_id DESC")?
            .query_map([study_id], GruMiningRunRecord::read)?
            .collect::<rusqlite::Result<_>>()?)
    }

    pub fn update_gru_mining_run(
        &self,
        input: UpdateGruMiningRunInput,
    ) -> Result<GruMiningRunRecord> {
        self.write_tx(|tx| Self::update_gru_mining_run_in(tx, input))
    }

    pub fn update_gru_mining_run_in(
        tx: &Transaction<'_>,
        input: UpdateGruMiningRunInput,
    ) -> Result<GruMiningRunRecord> {
        const UPDATE_RUN: &str =
            "UPDATE gru_mining_runs SET status=?1, error_message=?2, updated_at=?3,
             finished_at=CASE WHEN ?1!='running' THEN ?3 END WHERE task_id=?4 AND status IN
             ('queued', 'running') AND ?1!='queued' RETURNING *";
        Ok(tx.query_row(
            UPDATE_RUN,
            params![
                input.status.to_string(),
                input.error_message,
                now(),
                input.run_id
            ],
            GruMiningRunRecord::read,
        )?)
    }

    pub fn record_gru_mining_attempt(
        &self,
        input: CreateGruMiningAttemptInput<'_>,
    ) -> Result<GruMiningAttemptRecord> {
        self.write_tx(|tx| Self::record_gru_mining_attempt_in(tx, input))
    }

    pub fn record_gru_mining_attempt_in(
        tx: &Transaction<'_>,
        input: CreateGruMiningAttemptInput<'_>,
    ) -> Result<GruMiningAttemptRecord> {
        let accepted = input.outcome == GruMiningOutcome::Accepted;
        const CHECK_ACCEPTED: &str =
            "SELECT 1 FROM factors f JOIN gru_mining_runs r ON r.task_id=? WHERE f.id=? AND
             f.expr_hash=? AND f.kind='gru' AND (r.study_id IS NULL OR EXISTS(SELECT 1 FROM
             study_factors WHERE factor_id=f.id AND study_id=r.study_id AND (status='accepted' OR
             (status='evaluated' AND f.source='manual' AND r.trials_total=1))))";
        if accepted
            && !tx.prepare(CHECK_ACCEPTED)?.exists(params![
                input.run_id,
                input.factor_id,
                input.spec_hash
            ])?
        {
            return Err(InvalidInput("invalid accepted GRU trial".into()));
        }
        const COUNT_ATTEMPT: &str =
            "UPDATE gru_mining_runs SET trials_completed=trials_completed+1,
             total_accepted=total_accepted+?1, updated_at=?2 WHERE task_id=?3 AND status='running'
             AND ?4<trials_total AND NOT EXISTS(SELECT 1 FROM gru_mining_attempts WHERE
             run_id=?3 AND trial_index=?4)";
        if tx.execute(
            COUNT_ATTEMPT,
            params![accepted, now(), input.run_id, input.trial_index],
        )? != 1
        {
            return Err(FactorStoreError::Conflict(
                "inactive or duplicate GRU trial".into(),
            ));
        }
        insert_attempt(tx, input)
    }

    pub fn list_gru_mining_attempts(&self, run_id: i64) -> Result<Vec<GruMiningAttemptRecord>> {
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(Vec::new());
        };
        Self::gru_attempts_in(&conn, run_id)
    }

    fn gru_attempts_in(conn: &Connection, run_id: i64) -> Result<Vec<GruMiningAttemptRecord>> {
        let mut stmt = conn
            .prepare("SELECT * FROM gru_mining_attempts WHERE run_id=?1 ORDER BY trial_index,id")?;
        Ok(stmt
            .query_map([run_id], GruMiningAttemptRecord::read)?
            .collect::<rusqlite::Result<_>>()?)
    }
}

fn insert_attempt(
    conn: &Connection,
    input: CreateGruMiningAttemptInput<'_>,
) -> Result<GruMiningAttemptRecord> {
    Ok(conn.query_row(
        "INSERT INTO gru_mining_attempts (run_id,trial_index,factor_id,spec_hash,candidate_json,
                outcome,diagnostic_json,elapsed_ms,created_at)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9) RETURNING *",
        params![
            input.run_id,
            input.trial_index,
            input.factor_id,
            input.spec_hash,
            input.candidate_json,
            input.outcome.to_string(),
            input.diagnostic_json,
            input.elapsed_ms,
            now()
        ],
        GruMiningAttemptRecord::read,
    )?)
}
pub(super) fn load_spec(conn: &Connection, id: i64) -> Result<FactorGruSpec> {
    let mut stmt = conn.prepare("SELECT * FROM factor_gru_specs WHERE factor_id=?1")?;
    let mut rows = stmt.query([id])?;
    let row = rows.next()?.ok_or_else(|| {
        FactorStoreError::Storage(format!("missing GRU specification for factor #{id}"))
    })?;
    Ok(FactorGruSpec {
        train_universe: row.get("train_universe")?,
        train_benchmark: row.get("train_benchmark")?,
        train_min_list_days: row.get("train_min_list_days")?,
        train_start_date: row.get("train_start_date")?,
        train_end_date: row.get("train_end_date")?,
        gru_config: serde_json::from_str(&row.get::<_, String>("gru_config_json")?)?,
        extra_factors: serde_json::from_str(&row.get::<_, String>("extra_factors_json")?)?,
        model_blob_sha256: row.get("model_blob_sha256")?,
        factor_set_id: row.get("factor_set_id")?,
        folds: serde_json::from_str(&row.get::<_, String>("folds_json")?)?,
        oos_predicted_cells: row.get("oos_predicted_cells")?,
    })
}

impl FactorStore {
    pub fn gru_inputs_in(
        tx: &Connection,
        study: &StudyRecord,
        set: i64,
    ) -> Result<Vec<GruExtraFactorSnapshot>> {
        factor_sets::detail(tx, study, set)?
            .factor_ids
            .into_iter()
            .map(|id| {
                let f = record(tx, study.id, id)?;
                if f.kind != FactorKind::Expr {
                    return Err(InvalidInput("GRU channels must be expressions".into()));
                }
                let checked = curation::compile(&f.expr_toml).map_err(FactorStoreError::Factor)?;
                Ok(GruExtraFactorSnapshot {
                    id: Some(id),
                    name: f.name.unwrap_or_else(|| format!("#{id}")),
                    expr_hash: f.expr_hash,
                    expr_toml: f.expr_toml,
                    warmup_days: checked.warmup_days,
                })
            })
            .collect()
    }
}
