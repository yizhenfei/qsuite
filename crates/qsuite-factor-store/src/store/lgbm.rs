use super::*;

impl FactorStore {
    pub fn create_lgbm_factor(
        &self,
        input: CreateLgbmFactorInput<'_>,
    ) -> Result<(FactorRecord, i64)> {
        self.create_lgbm_factor_in_study(self.resolve_study(None)?.id, input)
    }
    pub fn create_lgbm_factor_in_study(
        &self,
        study_id: i64,
        input: CreateLgbmFactorInput<'_>,
    ) -> Result<(FactorRecord, i64)> {
        self.write_tx(|tx| {
            let study = load_study(tx, Some(study_id))?;
            require_phase(&study, PhaseKind::FactorCombine)?;
            let report = input.report;
            eval::check_end(
                &study,
                study.current_segment_seq,
                &report.eval.config.end_date.to_string(),
            )?;
            if let Some(name) = input.name {
                validate_factor_name(name)?;
            }
            if let Some(name) = input.name
                && let Some(existing_id) = tx
                    .query_row(
                        "SELECT f.id FROM factors f JOIN study_factors sf ON sf.factor_id=f.id
      WHERE sf.study_id=? AND f.name=?",
                        params![study_id, name],
                        |r| r.get(0),
                    )
                    .optional()?
            {
                return Err(FactorStoreError::DuplicateName {
                    existing_id,
                    name: name.into(),
                });
            }
            let parents: BTreeSet<_> = input.parent_ids.iter().copied().collect();
            for parent_id in &parents {
                let is_expr = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM factors WHERE id=?1 AND kind='expr')",
                    [parent_id],
                    |row| row.get::<_, bool>(0),
                )?;
                if !is_expr {
                    return Err(FactorStoreError::InvalidInput(format!(
                        "LightGBM parent #{parent_id} must be an existing expression factor"
                    )));
                }
            }

            let id = if let Some(id) = reusable(tx, study_id, &report.combo_hash, FactorKind::Lgbm)? {
                let train_end: String = tx.query_row(
                    "SELECT train_end_date FROM factor_lgbm_specs WHERE factor_id=?",
                    [id],
                    |r| r.get(0),
                )?;
                eval::check_end(&study, study.current_segment_seq, &train_end)?;

                id
            } else {
                check_name(tx, input.name, 0)?;
                tx.execute(
                "INSERT INTO factors (name,description,expr_toml,expr_hash,kind,source,created_at,updated_at)
                 VALUES (?1,?2,'',?3,'lgbm','manual',?4,?4)",
                params![input.name, input.description, report.combo_hash, now()],
            )?;
                let id = tx.last_insert_rowid();
                for parent_id in parents {
                    tx.execute(
                        "INSERT INTO factor_parents(child_id,parent_id) VALUES (?1,?2)",
                        [id, parent_id],
                    )?;
                }
                let config = &report.eval.config;
                tx.execute(
                    "INSERT INTO factor_lgbm_specs (
                    factor_id, train_universe, train_benchmark, train_min_list_days, train_start_date,
                    train_end_date, combine_config_json, input_factors_json, model_artifacts_json,
                    folds_json, feature_importance_json, oos_predicted_cells
                 ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",
                    params![
                        id,
                        config.universe,
                        config.benchmark,
                        input.train_min_list_days,
                        config.start_date.to_string(),
                        config.end_date.to_string(),
                        serde_json::to_string(&report.combine_config)?,
                        serde_json::to_string(input.input_factors)?,
                        serde_json::to_string(input.model_artifacts)?,
                        serde_json::to_string(&report.folds)?,
                        serde_json::to_string(&report.feature_importance)?,
                        report.oos_predicted_cells,
                    ],
                )?;
                id
            };
            attach(tx, study_id, id, StudyFactorOrigin::Combined)?;
            let factor = record(tx, study_id, id)?;
            let eval_id = eval::archive_eval(
                tx,
                &study,
                study.current_segment_seq,
                &factor,
                &report.eval,
            )?;

            Ok((factor, eval_id))
        })
    }
}

pub(super) fn load_spec(conn: &Connection, id: i64) -> Result<LgbmFactorSpec> {
    let mut stmt = conn.prepare("SELECT * FROM factor_lgbm_specs WHERE factor_id=?1")?;
    let mut rows = stmt.query([id])?;
    let row = rows.next()?.ok_or_else(|| {
        FactorStoreError::Storage(format!("missing LightGBM specification for factor #{id}"))
    })?;
    Ok(LgbmFactorSpec {
        train_universe: row.get("train_universe")?,
        train_benchmark: row.get("train_benchmark")?,
        train_min_list_days: row.get("train_min_list_days")?,
        train_start_date: row.get("train_start_date")?,
        train_end_date: row.get("train_end_date")?,
        combine_config: serde_json::from_str(&row.get::<_, String>("combine_config_json")?)?,
        input_factors: serde_json::from_str(&row.get::<_, String>("input_factors_json")?)?,
        model_artifacts: serde_json::from_str(&row.get::<_, String>("model_artifacts_json")?)?,
        folds: serde_json::from_str(&row.get::<_, String>("folds_json")?)?,
        feature_importance: serde_json::from_str(
            &row.get::<_, String>("feature_importance_json")?,
        )?,
        oos_predicted_cells: row.get("oos_predicted_cells")?,
    })
}
