mod feature;
mod plan;
use super::*;
use FactorServiceError::InvalidInput;
use qsuite_factor_types::eval::CompressedFingerprint;
use qsuite_storage::blobs::validate_sha256;
use qsuite_storage::tasks::{TaskKind, TaskPriority, TaskStatus, TaskStore};

const GRU_RUN_SELECT: &str = "SELECT
    r.task_id, r.mining_arena_id, r.study_id, r.segment_seq, r.config_hash, r.config_toml,
    r.trials_total, r.total_accepted,
    CASE WHEN r.training_plan_json IS NOT NULL
        THEN coalesce(json_extract(r.training_plan_json,'$.selection_scope'), json_extract(r.training_plan_json,'$.universe'),'all-stock')
    END AS selection_universe,
    CASE t.status
        WHEN 'pausing' THEN 'running'
        WHEN 'paused' THEN 'running'
        WHEN 'cancelling' THEN 'running'
        ELSE t.status
    END AS status,
    t.progress_done AS trials_completed,
    t.error_message,
    coalesce(t.started_at, t.created_at) AS started_at,
    t.updated_at,
    t.finished_at
    FROM gru_mining_runs r
    INNER JOIN tasks t ON t.task_id = r.task_id";

const ACCEPTED_IDS_STUDY: &str =
    "SELECT factor_id FROM study_factors WHERE study_id=? AND status='accepted' ORDER BY factor_id";
const ACCEPTED_IDS_RANGE_FOR_HORIZON: &str = "SELECT rf.factor_id FROM mining_arena_factors rf JOIN mining_arenas ma ON ma.id=rf.arena_id JOIN factor_evals e ON e.id=rf.eval_id WHERE rf.arena_id=?1 AND e.ic_horizon=COALESCE(?2, ma.ic_horizon) AND rf.status='accepted' ORDER BY rf.factor_id";

#[derive(Debug, Clone, Copy)]
struct ArchivedEvalBinding {
    arena_id: i64,
    eval_id: i64,
    ic_horizon: i32,
}

fn parse_run_ic_horizon(raw: &str) -> Option<i64> {
    let v = toml::from_str::<toml::Value>(raw).ok()?;
    let h = match v.get("eval") {
        None => 1,
        Some(toml::Value::Table(eval_tbl)) => match eval_tbl.get("ic_horizon") {
            None => 1,
            Some(val) => val.as_integer()?,
        },
        Some(_) => return None,
    };
    (1..=60).contains(&h).then_some(h)
}

fn combine_study(tx: &Connection, id: i64, seq: Option<i32>) -> Result<StudyRecord> {
    let study = load_study(tx, Some(id))?;
    require_phase(&study, PhaseKind::FactorCombine)?;
    if seq.is_some_and(|seq| seq != study.current_segment_seq) {
        return Err(FactorServiceError::StudyBoundaryViolation(
            "inactive GRU combine segment".into(),
        ));
    }
    Ok(study)
}

fn active_arena(tx: &Connection, id: i64) -> Result<MiningArenaRecord> {
    let range = mining_arenas::load_mining_arena(tx, id)?;
    mining_arenas::require_active_arena(&range)?;
    Ok(range)
}

impl FactorService {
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

    pub fn accepted_factor_ids_in_arena(&self, arena_id: i64) -> Result<Vec<i64>> {
        self.accepted_factor_ids_in_arena_for_horizon(arena_id, None)
    }

    pub fn accepted_factor_ids_in_arena_for_horizon(
        &self,
        arena_id: i64,
        ic_horizon: Option<u32>,
    ) -> Result<Vec<i64>> {
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(Vec::new());
        };
        let mut stmt = conn.prepare(ACCEPTED_IDS_RANGE_FOR_HORIZON)?;
        Ok(stmt
            .query_map(params![arena_id, ic_horizon], |row| row.get(0))?
            .collect::<rusqlite::Result<_>>()?)
    }

    pub fn accepted_factor_ids_in_arena_in(
        tx: &Transaction<'_>,
        arena_id: i64,
    ) -> Result<Vec<i64>> {
        Self::accepted_factor_ids_in_arena_for_horizon_in(tx, arena_id, None)
    }

    pub fn accepted_factor_ids_in_arena_for_horizon_in(
        tx: &Transaction<'_>,
        arena_id: i64,
        ic_horizon: Option<u32>,
    ) -> Result<Vec<i64>> {
        let mut stmt = tx.prepare(ACCEPTED_IDS_RANGE_FOR_HORIZON)?;
        Ok(stmt
            .query_map(params![arena_id, ic_horizon], |row| row.get(0))?
            .collect::<rusqlite::Result<_>>()?)
    }

    pub fn accepted_factor_ids_match_in_arena(
        tx: &Transaction<'_>,
        arena_id: i64,
        expected: &[i64],
    ) -> Result<bool> {
        Self::accepted_factor_ids_match_in_arena_for_horizon(tx, arena_id, expected, None)
    }

    pub fn accepted_factor_ids_match_in_arena_for_horizon(
        tx: &Transaction<'_>,
        arena_id: i64,
        expected: &[i64],
        ic_horizon: Option<u32>,
    ) -> Result<bool> {
        let mut stmt = tx.prepare(ACCEPTED_IDS_RANGE_FOR_HORIZON)?;
        let mut rows = stmt.query(params![arena_id, ic_horizon])?;
        for &id in expected {
            if rows.next()?.map(|row| row.get::<_, i64>(0)).transpose()? != Some(id) {
                return Ok(false);
            }
        }
        Ok(rows.next()?.is_none())
    }

    pub fn accepted_factor_ids_in_study(&self, study_id: i64) -> Result<Vec<i64>> {
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(Vec::new());
        };
        let mut stmt = conn.prepare(ACCEPTED_IDS_STUDY)?;
        Ok(stmt
            .query_map([study_id], |row| row.get(0))?
            .collect::<rusqlite::Result<_>>()?)
    }

    pub fn accepted_factor_ids_match_in(
        tx: &Transaction<'_>,
        study_id: i64,
        expected: &[i64],
    ) -> Result<bool> {
        let mut stmt = tx.prepare(ACCEPTED_IDS_STUDY)?;
        let mut rows = stmt.query([study_id])?;
        for &id in expected {
            if rows.next()?.map(|row| row.get::<_, i64>(0)).transpose()? != Some(id) {
                return Ok(false);
            }
        }
        Ok(rows.next()?.is_none())
    }

    pub(crate) fn create_gru_factor_with_prepared_fp_in(
        tx: &Transaction<'_>,
        input: CreateGruFactorInput<'_>,
        prepared_fp_sha256: Option<&str>,
    ) -> Result<(FactorRecord, i64)> {
        let (factor, eval_id, _) = Self::create_gru_factor_with_prepared_fp_and_horizon_check_in(
            tx,
            input,
            prepared_fp_sha256,
            true,
            None,
        )?;
        Ok((factor, eval_id))
    }

    fn create_gru_factor_with_prepared_fp_and_horizon_check_in(
        tx: &Transaction<'_>,
        input: CreateGruFactorInput<'_>,
        prepared_fp_sha256: Option<&str>,
        enforce_arena_ic_horizon: bool,
        training_plan: Option<&str>,
    ) -> Result<(FactorRecord, i64, bool)> {
        validate_sha256(input.model_blob_sha256).map_err(|e| InvalidInput(e.to_string()))?;
        input
            .gru_config
            .validate(input.extra_factors.len())
            .map_err(|e| InvalidInput(e.to_string()))?;
        let report = input.report;
        let c = &report.config;
        match (input.mining_arena_id, input.study_id) {
            (Some(arena_id), None) => {
                if input.gru_config.feature_neutralize.is_some() {
                    return Err(InvalidInput(
                        "feature_neutralize requires a study GRU combine".into(),
                    ));
                }
                if input.gru_config.scope_universe.is_some() || training_plan.is_some() {
                    return Err(InvalidInput(
                        "scope_universe requires a study GRU combine".into(),
                    ));
                }
                if input.segment_seq.is_some() {
                    return Err(InvalidInput(
                        "range GRU factor cannot specify segment_seq".into(),
                    ));
                }
                if input.factor_set_id.is_some() {
                    return Err(InvalidInput(
                        "global range GRU factor cannot specify factor_set_id".into(),
                    ));
                }
                let range = active_arena(tx, arena_id)?;
                eval::check_mining_arena_contract(&range, c, enforce_arena_ic_horizon)?;
                if !matches!(
                    input.status,
                    FactorStatus::Evaluated | FactorStatus::Accepted
                ) {
                    return Err(InvalidInput("invalid trained factor status".into()));
                }
                if let Some(name) = input.name {
                    validate_factor_name(name)?;
                }
                let market = range
                    .market
                    .parse::<qsuite_core::MarketDomain>()
                    .map_err(|e| InvalidInput(e.to_string()))?;
                let model_blob_sha256 =
                    BlobSha256::new(input.model_blob_sha256).map_err(InvalidInput)?;
                let attached: Option<i64> = tx
                    .query_row(
                        "SELECT rf.factor_id
                           FROM factors f
                           JOIN mining_arena_factors rf ON rf.factor_id = f.id AND rf.arena_id = ?1
                           JOIN factor_evals e ON e.id = rf.eval_id
                          WHERE f.market = ?2
                            AND f.expr_hash = ?3
                            AND e.ic_horizon = ?4",
                        params![
                            arena_id,
                            range.market,
                            report.expr_hash,
                            c.ic_horizon as i64
                        ],
                        |r| r.get(0),
                    )
                    .optional()?;
                if let Some(existing_id) = attached {
                    return Err(FactorServiceError::DuplicateExprHash {
                        existing_id,
                        expr_hash: report.expr_hash.clone(),
                    });
                }
                let start_s = c.start_date.to_string();
                let end_s = c.end_date.to_string();
                let outcome = register::create_factor_in(
                    tx,
                    CreateFactorCmd {
                        market,
                        name: input.name,
                        description: input.description,
                        definition: FactorDefinition::StandaloneGru {
                            spec_hash: &report.expr_hash,
                            spec: StandaloneGruSpecInput {
                                train_universe: &c.universe,
                                train_benchmark: &c.benchmark,
                                train_min_list_days: c.min_list_days,
                                train_start_date: &start_s,
                                train_end_date: &end_s,
                                gru_config: input.gru_config,
                                extra_factors: input.extra_factors,
                                folds: input.folds,
                                oos_predicted_cells: input.oos_predicted_cells,
                            },
                            model_blob_sha256: &model_blob_sha256,
                        },
                        origin: FactorCreateOrigin::Mined {
                            source: MinedFactorSource::Gru,
                            source_model: None,
                            arena_id,
                        },
                        on_duplicate: DuplicatePolicy::ReuseOrientedKeepWatermark,
                    },
                )?;
                let (id, reused_existing) = match outcome {
                    CreateFactorOutcome::Created { factor } => (factor.id, false),
                    CreateFactorOutcome::ReusedExisting { factor, .. } => (factor.id, true),
                };
                let eval_id = eval::archive_arena_eval_with_horizon_check(
                    tx,
                    &range,
                    &global_record(tx, id)?,
                    report,
                    enforce_arena_ic_horizon,
                )?;
                let rf_status = MiningArenaFactorStatus::Accepted;
                let member_updated = mining_arenas::upsert_mining_arena_factor_in(
                    tx,
                    arena_id,
                    id,
                    eval_id,
                    rf_status,
                    None,
                    MiningArenaFactorOrigin::Gru,
                    input.job_id,
                )?;
                if member_updated
                    && let (Some(fp), Some(sha)) = (input.fingerprint, prepared_fp_sha256)
                {
                    Self::write_prepared_fingerprints_in(tx, &[(id, fp, sha)])?;
                }
                if reused_existing && member_updated {
                    let arena_end = range
                        .end_date
                        .parse::<qsuite_core::TradeDate>()
                        .map_err(|e| InvalidInput(format!("invalid arena end_date: {e}")))?;
                    register::tighten_non_null_watermark_in(tx, id, arena_end)?;
                }
                Ok((arena_record(tx, arena_id, id)?, eval_id, member_updated))
            }
            (None, Some(study_id)) => {
                let study = combine_study(tx, study_id, input.segment_seq)?;
                if let Some(feature) = &input.gru_config.feature_neutralize {
                    feature
                        .validate_universe(&study.universe)
                        .map_err(|e| InvalidInput(e.to_string()))?;
                }
                let sid = study.id;
                let seq = study.current_segment_seq;
                if input.factor_set_id.is_none() {
                    return Err(InvalidInput(
                        "study GRU combine requires factor_set_id".into(),
                    ));
                }
                let factor_set_id = plan::verify_submission(tx, &study, &input, training_plan)?;
                eval::check_range(
                    &study,
                    seq,
                    &c.start_date.to_string(),
                    &c.end_date.to_string(),
                )?;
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
                    check_name(tx, &study.market, input.name, 0)?;
                    let mut parents = BTreeSet::new();
                    let mut max_discovery_end: Option<qsuite_core::TradeDate> = None;
                    for extra in input.extra_factors {
                        if let Some(parent) = extra.id {
                            const CHECK_PARENT: &str =
                                "SELECT f.discovery_end_date FROM factors f
                                 JOIN study_factors sf ON sf.factor_id=f.id
                                 WHERE f.id=? AND f.kind='expr' AND f.expr_hash=? AND sf.study_id=?";
                            let raw_end: Option<Option<String>> = tx
                                .query_row(
                                    CHECK_PARENT,
                                    params![parent, extra.expr_hash, sid],
                                    |r| r.get(0),
                                )
                                .optional()?;
                            let Some(raw_end) = raw_end else {
                                return Err(InvalidInput(format!("invalid GRU parent #{parent}")));
                            };
                            if let Some(raw_end) = raw_end {
                                let parsed =
                                    raw_end.parse::<qsuite_core::TradeDate>().map_err(|_| {
                                        FactorServiceError::Storage(format!(
                                            "invalid discovery_end_date '{raw_end}' on factor #{parent}"
                                        ))
                                    })?;
                                max_discovery_end =
                                    Some(max_discovery_end.map_or(parsed, |cur| cur.max(parsed)));
                            }
                            parents.insert(parent);
                        }
                    }
                    let discovery_end_date_str = max_discovery_end.map(|d| d.to_string());
                    let id = register::insert_factor_row_in(
                        tx,
                        register::RawFactorInsert {
                            market: &study.market,
                            name: input.name,
                            description: input.description,
                            kind: FactorKind::Gru,
                            source: FactorSource::Combine,
                            source_model: None,
                            expr_toml: None,
                            expr_hash: &report.expr_hash,
                            canonical_hash: None,
                            oriented_canonical_hash: None,
                            field_groups_json: None,
                            discovery_end_date: discovery_end_date_str.as_deref(),
                        },
                    )?;
                    for parent in parents {
                        tx.execute(
                            "INSERT INTO factor_parents(child_id,parent_id) VALUES(?,?)",
                            [id, parent],
                        )?;
                    }
                    tx.execute(
                        "INSERT INTO factor_gru_specs(factor_id, train_universe, train_benchmark,
                         train_min_list_days, train_start_date, train_end_date, gru_config_json,
                         extra_factors_json, model_blob_sha256, folds_json, oos_predicted_cells,
                         factor_set_id, training_plan_json) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        params![
                            id,
                            input.gru_config.scope_universe.as_deref().unwrap_or(&c.universe),
                            c.benchmark,
                            c.min_list_days,
                            c.start_date.to_string(),
                            c.end_date.to_string(),
                            serde_json::to_string(input.gru_config)?,
                            serde_json::to_string(input.extra_factors)?,
                            input.model_blob_sha256,
                            serde_json::to_string(input.folds)?,
                            input.oos_predicted_cells,
                            factor_set_id,
                            training_plan,
                        ],
                    )?;
                    id
                };
                attach(tx, sid, id, StudyFactorOrigin::Combined)?;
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
                Ok((record(tx, sid, id)?, eval_id, true))
            }
            _ => Err(InvalidInput(
                "GRU factor must specify either mining_arena_id or study_id (mutually exclusive)"
                    .into(),
            )),
        }
    }

    pub fn create_gru_mining_run(
        &self,
        input: CreateGruMiningRunInput<'_>,
    ) -> Result<GruMiningRunRecord> {
        self.write_tx(|tx| Self::create_gru_mining_run_in(tx, input))
    }

    fn create_gru_mining_run_in(
        tx: &Transaction<'_>,
        input: CreateGruMiningRunInput<'_>,
    ) -> Result<GruMiningRunRecord> {
        Self::create_gru_mining_run_with_submitter_in(tx, input, None)
    }

    pub fn create_gru_mining_run_with_submitter_in(
        tx: &Transaction<'_>,
        input: CreateGruMiningRunInput<'_>,
        submitted_by: Option<&str>,
    ) -> Result<GruMiningRunRecord> {
        let config = toml::from_str::<toml::Table>(input.config_toml).ok();
        if let Some(cfg) = config.as_ref() {
            feature::validate_stored_feature(tx, input.study_id, cfg)?;
        }
        let (arena_id, study_id, seq, default_title) = match (input.mining_arena_id, input.study_id)
        {
            (Some(rid), None) => {
                if input.segment_seq.is_some() {
                    return Err(InvalidInput(
                        "range GRU run cannot specify segment_seq".into(),
                    ));
                }
                active_arena(tx, rid)?;
                let t = match input.trials_total {
                    1 => "GRU 定向训练".into(),
                    n => format!("GRU 因子挖掘 ({n} 次试验)"),
                };
                (Some(rid), None, None, t)
            }
            (None, Some(sid)) => {
                let seq = combine_study(tx, sid, input.segment_seq)?.current_segment_seq;
                let t = match input.trials_total {
                    1 => "GRU 组合训练".into(),
                    n => format!("GRU 组合搜索 ({n} 次试验)"),
                };
                (None, Some(sid), Some(seq), t)
            }
            _ => {
                return Err(InvalidInput(
                    "GRU run must specify either mining_arena_id or study_id (mutually exclusive)"
                        .into(),
                ));
            }
        };
        if parse_run_ic_horizon(input.config_toml).is_none() {
            return Err(InvalidInput(
                "invalid GRU run config_toml: eval must be a table with ic_horizon in 1..=60"
                    .into(),
            ));
        }
        let title = config
            .as_ref()
            .and_then(|cfg| cfg.get("name"))
            .and_then(toml::Value::as_str)
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .map(str::to_owned)
            .unwrap_or(default_title);
        let stamp = now();
        let task_id = TaskStore::create_task_with_submitter_in(
            tx,
            TaskKind::Gru,
            &title,
            study_id,
            TaskPriority::Normal,
            None,
            submitted_by,
            &stamp,
        )?;
        tx.execute(
            "UPDATE tasks SET progress_unit='试验', progress_total=?2 WHERE task_id=?1",
            params![task_id, input.trials_total as i64],
        )?;
        tx.execute(
            "INSERT INTO gru_mining_runs(task_id, mining_arena_id, study_id, segment_seq, config_hash, config_toml, trials_total, total_accepted)
             VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, 0)",
            params![
                task_id,
                arena_id,
                study_id,
                seq,
                input.config_hash,
                input.config_toml,
                input.trials_total,
            ],
        )?;
        Self::get_gru_mining_run_in(tx, task_id)
    }

    pub fn get_gru_mining_run_in(tx: &Connection, id: i64) -> Result<GruMiningRunRecord> {
        Ok(tx.query_row(
            &format!("{GRU_RUN_SELECT} WHERE r.task_id=?1"),
            [id],
            GruMiningRunRecord::read,
        )?)
    }

    pub fn gru_run_in_arena(tx: &Connection, arena_id: i64, id: i64) -> Result<GruMiningRunRecord> {
        tx.query_row(
            &format!("{GRU_RUN_SELECT} WHERE r.task_id=?1 AND r.mining_arena_id=?2"),
            [id, arena_id],
            GruMiningRunRecord::read,
        )
        .optional()?
        .ok_or_else(|| FactorServiceError::NotFound(format!("GRU run #{id}")))
    }

    pub fn gru_run_detail_in_arena(
        &self,
        arena_target: &str,
        id: i64,
    ) -> Result<(GruMiningRunRecord, Vec<GruMiningAttemptRecord>)> {
        let mut db = self.initialized_reader()?;
        let tx = db.transaction()?;
        let range = Self::resolve_mining_arena_in(&tx, arena_target)?;
        let run = Self::gru_run_in_arena(&tx, range.id, id)?;
        let attempts = Self::gru_attempts_in(&tx, id)?;
        Ok((run, attempts))
    }

    pub fn list_gru_mining_runs_in_arena(
        &self,
        arena_id: Option<i64>,
    ) -> Result<Vec<GruMiningRunRecord>> {
        self.list_gru_mining_runs_in_arena_filtered(arena_id, None)
    }

    pub fn list_gru_mining_runs_in_arena_filtered(
        &self,
        arena_id: Option<i64>,
        market: Option<&str>,
    ) -> Result<Vec<GruMiningRunRecord>> {
        let conn = self.initialized_reader()?;
        Ok(conn
            .prepare(&format!(
                "{GRU_RUN_SELECT}
                 JOIN mining_arenas mr ON mr.id = r.mining_arena_id
                 WHERE (?1 IS NULL OR r.mining_arena_id = ?1)
                   AND (?2 IS NULL OR mr.market = ?2)
                 ORDER BY r.task_id DESC"
            ))?
            .query_map(params![arena_id, market], GruMiningRunRecord::read)?
            .collect::<rusqlite::Result<_>>()?)
    }

    pub fn gru_run_in(tx: &Connection, study_id: i64, id: i64) -> Result<GruMiningRunRecord> {
        tx.query_row(
            &format!("{GRU_RUN_SELECT} WHERE r.task_id=?1 AND r.study_id=?2"),
            [id, study_id],
            GruMiningRunRecord::read,
        )
        .optional()?
        .ok_or_else(|| FactorServiceError::NotFound(format!("GRU run #{id}")))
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
        let reader = self.initialized_reader()?;
        Self::get_gru_mining_run_in(&reader, id)
    }

    pub fn list_gru_mining_runs(&self, study_id: Option<i64>) -> Result<Vec<GruMiningRunRecord>> {
        let conn = self.initialized_reader()?;
        Ok(conn
            .prepare(&format!(
                "{GRU_RUN_SELECT} WHERE r.study_id IS ?1 ORDER BY r.task_id DESC"
            ))?
            .query_map([study_id], GruMiningRunRecord::read)?
            .collect::<rusqlite::Result<_>>()?)
    }

    pub fn update_gru_mining_run(
        &self,
        input: UpdateGruMiningRunInput,
    ) -> Result<GruMiningRunRecord> {
        self.write_tx(|tx| Self::update_gru_mining_run_in(tx, input))
    }

    fn update_gru_mining_run_in(
        tx: &Transaction<'_>,
        input: UpdateGruMiningRunInput,
    ) -> Result<GruMiningRunRecord> {
        let Some(task) = TaskStore::get_task_in(tx, input.run_id)? else {
            return Err(FactorServiceError::NotFound(format!(
                "GRU run #{}",
                input.run_id
            )));
        };
        if !matches!(
            task.status,
            TaskStatus::Queued
                | TaskStatus::Running
                | TaskStatus::Pausing
                | TaskStatus::Paused
                | TaskStatus::Cancelling
        ) || input.status == GruMiningRunStatus::Queued
        {
            return Err(FactorServiceError::Conflict(format!(
                "GRU run #{} cannot transition from {:?} to {}",
                input.run_id, task.status, input.status
            )));
        }
        let target = match input.status {
            GruMiningRunStatus::Running => TaskStatus::Running,
            GruMiningRunStatus::Completed => TaskStatus::Completed,
            GruMiningRunStatus::Cancelled | GruMiningRunStatus::Stopped => TaskStatus::Cancelled,
            GruMiningRunStatus::Failed => TaskStatus::Failed,
            GruMiningRunStatus::Queued => unreachable!(),
        };
        let stamp = now();
        if task.status != target {
            if task.status == TaskStatus::Queued && target == TaskStatus::Running {
                tx.execute(
                    "UPDATE tasks SET status='running', state_version=state_version+1,
                     run_epoch=run_epoch+1, started_at=coalesce(started_at,?1),
                     updated_at=?1
                     WHERE task_id=?2 AND status='queued'",
                    params![stamp, input.run_id],
                )?;
            } else {
                TaskStore::transition_task_state_in(
                    tx,
                    input.run_id,
                    task.state_version,
                    target,
                    &stamp,
                )?;
            }
        }
        tx.execute(
            "UPDATE tasks SET error_message=?1, updated_at=?2 WHERE task_id=?3",
            params![input.error_message, stamp, input.run_id],
        )?;
        Self::get_gru_mining_run_in(tx, input.run_id)
    }

    pub fn record_gru_mining_attempt(
        &self,
        input: CreateGruMiningAttemptInput<'_>,
    ) -> Result<GruMiningAttemptRecord> {
        self.write_tx(|tx| Self::record_gru_mining_attempt_in(tx, input))
    }

    pub fn complete_gru_run_if_done_in(
        tx: &Transaction<'_>,
        run_id: i64,
        target_accepted: Option<usize>,
        last_outcome: GruMiningOutcome,
        last_error: Option<&str>,
    ) -> Result<bool> {
        let done: bool = match target_accepted {
            Some(target) => tx.query_row(
                "SELECT t.progress_done = r.trials_total OR r.total_accepted >= ?1
                 FROM gru_mining_runs r
                 INNER JOIN tasks t ON t.task_id = r.task_id
                 WHERE r.task_id = ?2",
                params![target as i64, run_id],
                |r| r.get(0),
            )?,
            None => tx.query_row(
                "SELECT t.progress_done = r.trials_total
                 FROM gru_mining_runs r
                 INNER JOIN tasks t ON t.task_id = r.task_id
                 WHERE r.task_id = ?1",
                [run_id],
                |r| r.get(0),
            )?,
        };
        if !done {
            return Ok(false);
        }
        let failed = target_accepted.is_none()
            && last_outcome == GruMiningOutcome::TrainFailed
            && !tx
                .prepare_cached(
                    "SELECT 1 FROM gru_mining_attempts WHERE run_id = ?1 AND outcome != 'train_failed'",
                )?
                .exists([run_id])?;
        Self::update_gru_mining_run_in(
            tx,
            UpdateGruMiningRunInput {
                run_id,
                status: if failed {
                    GruMiningRunStatus::Failed
                } else {
                    GruMiningRunStatus::Completed
                },
                error_message: last_error.filter(|_| failed).map(str::to_owned),
            },
        )?;
        Ok(true)
    }

    pub fn persist_accepted_gru_mining_trial_in(
        tx: &Transaction<'_>,
        factor_input: CreateGruFactorInput<'_>,
        enforce_arena_ic_horizon: bool,
        compressed_fingerprint: Option<(&CompressedFingerprint, &str)>,
        mut attempt_input: CreateGruMiningAttemptInput<'_>,
    ) -> Result<(FactorRecord, GruMiningAttemptRecord)> {
        if attempt_input.outcome != GruMiningOutcome::Accepted {
            return Err(InvalidInput(
                "persist_accepted_gru_mining_trial_in requires Accepted outcome".into(),
            ));
        }
        let Some((run_arena_id, run_study_id, run_segment_seq, run_config_toml, training_plan)) =
            tx.query_row(
                "SELECT mining_arena_id, study_id, segment_seq, config_toml, training_plan_json
                   FROM gru_mining_runs
                  WHERE task_id = ?1",
                [attempt_input.run_id],
                |r| {
                    Ok((
                        r.get::<_, Option<i64>>(0)?,
                        r.get::<_, Option<i64>>(1)?,
                        r.get::<_, Option<i32>>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, Option<String>>(4)?,
                    ))
                },
            )
            .optional()?
        else {
            return Err(InvalidInput(
                "invalid accepted GRU trial: unknown run_id".into(),
            ));
        };
        let expected_job_id = run_arena_id.map(|_| attempt_input.run_id);
        let run_ic_horizon = parse_run_ic_horizon(&run_config_toml);
        if factor_input.mining_arena_id != run_arena_id
            || factor_input.study_id != run_study_id
            || factor_input.segment_seq != run_segment_seq
            || factor_input.job_id != expected_job_id
            || attempt_input.spec_hash != factor_input.report.expr_hash
            || i64::try_from(factor_input.report.config.ic_horizon).ok() != run_ic_horizon
        {
            return Err(InvalidInput(
                "invalid accepted GRU trial: run binding mismatch".into(),
            ));
        }
        if let Some(arena_id) = run_arena_id {
            let range = active_arena(tx, arena_id)?;
            eval::check_mining_arena_contract(
                &range,
                &factor_input.report.config,
                enforce_arena_ic_horizon,
            )?;
        }
        let arena_id = factor_input.mining_arena_id;
        let eval_ic_horizon = factor_input.report.config.ic_horizon;
        tx.execute_batch("SAVEPOINT persist_accepted_gru_mining_trial")?;
        let res = (|| -> Result<(FactorRecord, GruMiningAttemptRecord)> {
            let (factor, eval_id, member_updated) =
                Self::create_gru_factor_with_prepared_fp_and_horizon_check_in(
                    tx,
                    factor_input,
                    None,
                    enforce_arena_ic_horizon,
                    training_plan.as_deref(),
                )?;
            if let Some(expected_id) = attempt_input.factor_id
                && expected_id != factor.id
            {
                return Err(InvalidInput("attempt factor_id mismatch".into()));
            }
            attempt_input.factor_id = Some(factor.id);
            if member_updated && let Some((fp, sha)) = compressed_fingerprint {
                Self::write_compressed_fingerprints_in(tx, &[(factor.id, fp, sha)])?;
            }
            let archive_only_eval = if let (false, Some(arena_id)) = (member_updated, arena_id) {
                let ic_horizon = i32::try_from(eval_ic_horizon)
                    .map_err(|_| InvalidInput("invalid ic_horizon".into()))?;
                Some(ArchivedEvalBinding {
                    arena_id,
                    eval_id,
                    ic_horizon,
                })
            } else {
                None
            };
            let attempt =
                Self::record_gru_mining_attempt_internal_in(tx, attempt_input, archive_only_eval)?;
            Ok((factor, attempt))
        })();
        match res {
            Ok(out) => {
                tx.execute_batch("RELEASE SAVEPOINT persist_accepted_gru_mining_trial")?;
                Ok(out)
            }
            Err(err) => {
                let _ = tx.execute_batch(
                    "ROLLBACK TO SAVEPOINT persist_accepted_gru_mining_trial; \
                     RELEASE SAVEPOINT persist_accepted_gru_mining_trial",
                );
                Err(err)
            }
        }
    }

    pub fn record_gru_mining_attempt_in(
        tx: &Transaction<'_>,
        input: CreateGruMiningAttemptInput<'_>,
    ) -> Result<GruMiningAttemptRecord> {
        Self::record_gru_mining_attempt_internal_in(tx, input, None)
    }

    fn record_gru_mining_attempt_internal_in(
        tx: &Transaction<'_>,
        input: CreateGruMiningAttemptInput<'_>,
        archive_only_eval: Option<ArchivedEvalBinding>,
    ) -> Result<GruMiningAttemptRecord> {
        let accepted = input.outcome == GruMiningOutcome::Accepted;
        const CHECK_ACCEPTED_ARENA: &str = "SELECT e_cur.fee_bps, ma.fee_bps
             FROM factors f
             JOIN gru_mining_runs r ON r.task_id = ?1
             JOIN mining_arenas ma ON ma.id = r.mining_arena_id
             JOIN mining_arena_factors af
               ON af.arena_id = r.mining_arena_id AND af.factor_id = f.id
             JOIN factor_evals e_cur ON e_cur.id = af.eval_id
             WHERE f.id = ?2
               AND f.expr_hash = ?3
               AND f.kind = 'gru'
               AND af.status = 'accepted'
               AND e_cur.ic_horizon = ?4
               AND e_cur.market = ma.market
               AND e_cur.bar_interval = ma.bar_interval
               AND e_cur.universe = ma.universe
               AND e_cur.benchmark = ma.benchmark
               AND e_cur.min_list_days = ma.min_list_days
               AND e_cur.neutralize = ma.neutralize
               AND e_cur.exec_price = ma.exec_price
               AND e_cur.start_date >= ma.start_date
               AND e_cur.end_date >= e_cur.start_date
               AND e_cur.end_date <= ma.end_date
               AND typeof(e_cur.fee_bps) IN ('integer', 'real')
               AND typeof(ma.fee_bps) IN ('integer', 'real')
               AND e_cur.fee_bps >= 0.0
               AND e_cur.fee_bps < 1e999
               AND ma.fee_bps >= 0.0
               AND ma.fee_bps < 1e999
               AND e_cur.fee_bps = ma.fee_bps";
        const CHECK_ACCEPTED_STUDY: &str = "SELECT 1
             FROM factors f
             JOIN gru_mining_runs r ON r.task_id = ?1
             JOIN study_factors sf ON sf.factor_id = f.id AND sf.study_id = r.study_id
             WHERE f.id = ?2
               AND f.expr_hash = ?3
               AND f.kind = 'gru'
               AND (sf.status = 'accepted'
                    OR (sf.status = 'evaluated' AND f.source = 'combine' AND r.trials_total = 1))";
        const CHECK_ACCEPTED_ARCHIVE_ONLY: &str = "SELECT e_arch.fee_bps, ma.fee_bps
             FROM factors f
             JOIN gru_mining_runs r ON r.task_id = ?1
             JOIN tasks t ON t.task_id = r.task_id
             JOIN mining_arenas ma ON ma.id = r.mining_arena_id
             JOIN mining_arena_factors af
               ON af.arena_id = r.mining_arena_id AND af.factor_id = f.id
             JOIN factor_evals e_cur ON e_cur.id = af.eval_id
             JOIN factor_evals e_arch ON e_arch.id = ?5
             WHERE r.mining_arena_id = ?2
               AND f.id = ?3
               AND f.expr_hash = ?4
               AND f.kind = 'gru'
               AND e_cur.ic_horizon = ma.ic_horizon
               AND e_arch.factor_id = f.id
               AND e_arch.ic_horizon = ?6
               AND e_arch.ic_horizon != ma.ic_horizon
               AND e_arch.market = ma.market
               AND e_arch.bar_interval = ma.bar_interval
               AND e_arch.universe = ma.universe
               AND e_arch.benchmark = ma.benchmark
               AND e_arch.min_list_days = ma.min_list_days
               AND e_arch.neutralize = ma.neutralize
               AND e_arch.exec_price = ma.exec_price
               AND e_arch.start_date >= ma.start_date
               AND e_arch.end_date >= e_arch.start_date
               AND e_arch.end_date <= ma.end_date
               AND typeof(e_arch.fee_bps) IN ('integer', 'real')
               AND typeof(ma.fee_bps) IN ('integer', 'real')
               AND e_arch.fee_bps >= 0.0
               AND e_arch.fee_bps < 1e999
               AND ma.fee_bps >= 0.0
               AND ma.fee_bps < 1e999
               AND e_arch.fee_bps = ma.fee_bps
               AND strftime('%s', e_arch.evaluated_at) IS NOT NULL
               AND strftime('%s', COALESCE(t.started_at, t.created_at)) IS NOT NULL
               AND CAST(strftime('%s', e_arch.evaluated_at) AS INTEGER)
                   >= CAST(strftime('%s', COALESCE(t.started_at, t.created_at)) AS INTEGER)";
        if accepted {
            let Some(run_ic_horizon) = tx
                .query_row(
                    "SELECT config_toml FROM gru_mining_runs WHERE task_id = ?1",
                    [input.run_id],
                    |r| r.get::<_, String>(0),
                )
                .optional()?
                .and_then(|raw| parse_run_ic_horizon(&raw))
            else {
                return Err(InvalidInput("invalid accepted GRU trial".into()));
            };
            let valid = if let Some(binding) = archive_only_eval {
                run_ic_horizon == i64::from(binding.ic_horizon)
                    && tx
                        .query_row(
                            CHECK_ACCEPTED_ARCHIVE_ONLY,
                            params![
                                input.run_id,
                                binding.arena_id,
                                input.factor_id,
                                input.spec_hash,
                                binding.eval_id,
                                i64::from(binding.ic_horizon),
                            ],
                            |r| Ok((r.get::<_, f64>(0)?, r.get::<_, f64>(1)?)),
                        )
                        .optional()?
                        .is_some_and(|(actual, expected)| eval::fee_bps_matches(actual, expected))
            } else {
                tx.query_row(
                    CHECK_ACCEPTED_ARENA,
                    params![
                        input.run_id,
                        input.factor_id,
                        input.spec_hash,
                        run_ic_horizon
                    ],
                    |r| Ok((r.get::<_, f64>(0)?, r.get::<_, f64>(1)?)),
                )
                .optional()?
                .is_some_and(|(actual, expected)| eval::fee_bps_matches(actual, expected))
                    || tx.prepare(CHECK_ACCEPTED_STUDY)?.exists(params![
                        input.run_id,
                        input.factor_id,
                        input.spec_hash
                    ])?
            };
            if !valid {
                return Err(InvalidInput("invalid accepted GRU trial".into()));
            }
        }
        const COUNT_ATTEMPT: &str =
            "UPDATE gru_mining_runs SET total_accepted=total_accepted+?1
             WHERE task_id=?2
               AND ?3<trials_total
               AND EXISTS(SELECT 1 FROM tasks t WHERE t.task_id=?2 AND t.status='running')
               AND NOT EXISTS(SELECT 1 FROM gru_mining_attempts WHERE run_id=?2 AND trial_index=?3)";
        if tx.execute(
            COUNT_ATTEMPT,
            params![accepted, input.run_id, input.trial_index],
        )? != 1
        {
            return Err(FactorServiceError::Conflict(
                "inactive or duplicate GRU trial".into(),
            ));
        }
        let stamp = now();
        tx.execute(
            "UPDATE tasks SET progress_done=progress_done+1, progress_unit='试验', updated_at=?1
             WHERE task_id=?2 AND status='running'",
            params![stamp, input.run_id],
        )?;
        if tx
            .prepare("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='task_checkpoints'")?
            .exists([])?
        {
            tx.execute(
                "INSERT INTO task_checkpoints(task_id, schema_version, commit_seq, cursor_json, updated_at)
                 SELECT task_id, 1, 1,
                        json_object('mining_arena_id', mining_arena_id, 'segment', segment_seq, 'config_hash', config_hash, 'trials_total', trials_total),
                        ?2
                 FROM gru_mining_runs WHERE task_id = ?1
                 ON CONFLICT(task_id) DO UPDATE SET
                     commit_seq = commit_seq + 1,
                     cursor_json = excluded.cursor_json,
                     updated_at = excluded.updated_at",
                params![input.run_id, stamp],
            )?;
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
        FactorServiceError::Storage(format!("missing GRU specification for factor #{id}"))
    })?;
    let mut spec = FactorGruSpec {
        selection_universe: None,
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
    };
    let raw: Option<String> = row.get("training_plan_json")?;
    spec.selection_universe = plan::model_selection(raw.as_deref(), &spec)?;
    Ok(spec)
}

fn read_segment_gru_model(row: &rusqlite::Row<'_>) -> Result<SegmentGruModelRecord> {
    Ok(SegmentGruModelRecord {
        factor_id: row.get("factor_id")?,
        study_id: row.get("study_id")?,
        segment_seq: row.get("segment_seq")?,
        extra_factors: serde_json::from_str(&row.get::<_, String>("extra_factors_json")?)?,
        model_blob_sha256: row.get("model_blob_sha256")?,
        folds: serde_json::from_str(&row.get::<_, String>("folds_json")?)?,
        oos_predicted_cells: row.get("oos_predicted_cells")?,
        created_at: row.get("created_at")?,
    })
}

pub(super) fn load_segment_gru_model_in(
    conn: &Connection,
    factor_id: i64,
    study_id: i64,
    segment_seq: i32,
) -> Result<Option<SegmentGruModelRecord>> {
    let mut stmt = conn.prepare(
        "SELECT * FROM factor_gru_segment_models
         WHERE factor_id = ?1 AND study_id = ?2 AND segment_seq = ?3",
    )?;
    let mut rows = stmt.query(params![factor_id, study_id, segment_seq])?;
    rows.next()?.map(read_segment_gru_model).transpose()
}

pub(super) fn factor_gru_train_segment_seq_in(
    conn: &Connection,
    study_id: i64,
    factor_id: i64,
) -> Result<Option<i32>> {
    let from_run: Option<i32> = conn
        .query_row(
            "SELECT r.segment_seq
             FROM gru_mining_attempts a
             JOIN gru_mining_runs r ON r.task_id = a.run_id
             WHERE r.study_id = ?1 AND a.factor_id = ?2 AND a.outcome = 'accepted'
             ORDER BY r.segment_seq ASC, r.task_id ASC LIMIT 1",
            params![study_id, factor_id],
            |r| r.get(0),
        )
        .optional()?
        .flatten();
    if from_run.is_some() {
        return Ok(from_run);
    }
    let train_end_date: Option<String> = conn
        .query_row(
            "SELECT train_end_date FROM factor_gru_specs WHERE factor_id = ?1",
            [factor_id],
            |r| r.get(0),
        )
        .optional()?;
    if let Some(end) = train_end_date.as_deref().filter(|s| !s.is_empty()) {
        let matched: Option<i32> = conn
            .query_row(
                "SELECT seq FROM study_segments
                 WHERE study_id = ?1 AND (end_date IS NULL OR ?2 <= end_date)
                 ORDER BY seq ASC LIMIT 1",
                params![study_id, end],
                |r| r.get(0),
            )
            .optional()?;
        if matched.is_some() {
            return Ok(matched);
        }
    }
    Ok(conn
        .query_row(
            "SELECT MIN(sse.segment_seq)
             FROM study_segment_evals sse
             WHERE sse.study_id = ?1 AND sse.factor_id = ?2
               AND NOT EXISTS (
                   SELECT 1 FROM factor_gru_segment_models m
                   WHERE m.factor_id = sse.factor_id
                     AND m.study_id = sse.study_id
                     AND m.segment_seq = sse.segment_seq
               )",
            params![study_id, factor_id],
            |r| r.get::<_, Option<i32>>(0),
        )?
        .filter(|&seq| seq >= 1))
}

impl FactorService {
    pub fn save_segment_gru_model(&self, rec: &SegmentGruModelRecord) -> Result<()> {
        self.save_segment_gru_with_slices(rec, &[])
    }

    pub fn save_segment_gru_with_slices(
        &self,
        rec: &SegmentGruModelRecord,
        slices: &[FactorSetSliceRecord],
    ) -> Result<()> {
        let slices_json = (!slices.is_empty())
            .then(|| serde_json::to_string(slices))
            .transpose()?;
        validate_sha256(&rec.model_blob_sha256).map_err(|e| InvalidInput(e.to_string()))?;
        let extra_json = serde_json::to_string(&rec.extra_factors)?;
        let folds_json = serde_json::to_string(&rec.folds)?;
        let created_at = if rec.created_at.is_empty() {
            now()
        } else {
            rec.created_at.clone()
        };
        self.write_tx(|tx| {
            let study = load_study(tx, Some(rec.study_id))?;
            study::require_writable_segment(&study, rec.segment_seq)?;
            let owned: bool = tx
                .prepare_cached(
                    "SELECT 1 FROM study_factors WHERE study_id = ?1 AND factor_id = ?2",
                )?
                .exists(params![rec.study_id, rec.factor_id])?;
            if !owned {
                return Err(FactorServiceError::StudyBoundaryViolation(format!(
                    "factor #{} does not belong to study {}",
                    rec.factor_id, study.name
                )));
            }
            tx.execute(
                "INSERT INTO factor_gru_segment_models (
                    factor_id, study_id, segment_seq, extra_factors_json,
                    model_blob_sha256, folds_json, oos_predicted_cells, created_at, continuation_slices_json
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
                 ON CONFLICT(factor_id, study_id, segment_seq) DO UPDATE SET
                    extra_factors_json = excluded.extra_factors_json,
                    model_blob_sha256 = excluded.model_blob_sha256,
                    folds_json = excluded.folds_json,
                    oos_predicted_cells = excluded.oos_predicted_cells,
                    continuation_slices_json = excluded.continuation_slices_json",
                params![
                    rec.factor_id,
                    rec.study_id,
                    rec.segment_seq,
                    extra_json,
                    rec.model_blob_sha256,
                    folds_json,
                    rec.oos_predicted_cells,
                    created_at,
                    slices_json,
                ],
            )?;
            Ok(())
        })
    }

    pub fn get_segment_gru_model(
        &self,
        factor_id: i64,
        study_id: i64,
        segment_seq: i32,
    ) -> Result<Option<SegmentGruModelRecord>> {
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(None);
        };
        load_segment_gru_model_in(&conn, factor_id, study_id, segment_seq)
    }

    pub fn latest_segment_gru_model_up_to(
        &self,
        factor_id: i64,
        study_id: i64,
        max_segment_seq: i32,
    ) -> Result<Option<SegmentGruModelRecord>> {
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(None);
        };
        let mut stmt = conn.prepare(
            "SELECT * FROM factor_gru_segment_models
             WHERE factor_id = ?1 AND study_id = ?2 AND segment_seq <= ?3
             ORDER BY segment_seq DESC LIMIT 1",
        )?;
        let mut rows = stmt.query(params![factor_id, study_id, max_segment_seq])?;
        rows.next()?.map(read_segment_gru_model).transpose()
    }

    pub fn factor_gru_train_segment_seq(
        &self,
        study_id: i64,
        factor_id: i64,
    ) -> Result<Option<i32>> {
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(None);
        };
        factor_gru_train_segment_seq_in(&conn, study_id, factor_id)
    }

    pub fn gru_inputs_in(
        tx: &Connection,
        study: &StudyRecord,
        set: i64,
    ) -> Result<Vec<GruExtraFactorSnapshot>> {
        let detail = factor_sets::gru_input_detail(tx, study, set)?;
        lgbm::check_direct_snapshot(tx, study, set)?;
        if detail.set.status != FactorSetStatus::Ready {
            return Err(FactorServiceError::Conflict(format!(
                "factor set #{set} is not ready (status={})",
                detail.set.status
            )));
        }
        if detail.factor_ids.is_empty() {
            return Err(InvalidInput(format!("factor set #{set} is empty")));
        }
        detail
            .factor_ids
            .into_iter()
            .map(|id| {
                let f = record(tx, study.id, id)?;
                if f.kind != FactorKind::Expr {
                    return Err(InvalidInput("GRU channels must be expressions".into()));
                }
                let expr_toml = f
                    .expr_toml
                    .ok_or_else(|| InvalidInput(format!("GRU channel #{id} missing expr_toml")))?;
                let checked = curation::compile(&expr_toml).map_err(FactorServiceError::Factor)?;
                Ok(GruExtraFactorSnapshot {
                    id: Some(id),
                    name: f.name.unwrap_or_else(|| format!("#{id}")),
                    expr_hash: f.expr_hash,
                    expr_toml,
                    warmup_days: checked.warmup_days,
                })
            })
            .collect()
    }
}
