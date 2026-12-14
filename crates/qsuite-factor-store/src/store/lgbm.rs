use super::*;
use qsuite_combine::{
    CombineConfig, CombineReport, FoldModelSnapshot, StoredModelArtifact, predict_on_view,
};
use qsuite_eval::{EvalConfig, EvalContext, FactorEvalReport};
use qsuite_storage::fs::{atomic_write_bytes, ensure_dir};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap},
    fs::{self, File},
    io,
};
mod runs;
pub(super) use runs::cancel_runs;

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
        let mut conn = self.open_rw()?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let saved = register(&tx, study_id, input)?;
        tx.commit()?;
        Ok(saved)
    }
}

fn register(
    tx: &Connection,
    study_id: i64,
    input: CreateLgbmFactorInput<'_>,
) -> Result<(FactorRecord, i64)> {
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
                folds_json, feature_importance_json, oos_predicted_cells,base_factor_id
             ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)",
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
                input.base_factor_id,
            ],
        )?;
        id
    };
    attach(tx, study_id, id, StudyFactorOrigin::Combined)?;
    let factor = record(tx, study_id, id)?;
    let eval_id = eval::archive_eval(tx, &study, study.current_segment_seq, &factor, &report.eval)?;
    Ok((factor, eval_id))
}
pub(super) fn load_spec(conn: &Connection, id: i64) -> Result<LgbmFactorSpec> {
    let mut stmt = conn.prepare("SELECT * FROM factor_lgbm_specs WHERE factor_id=?1")?;
    let mut rows = stmt.query([id])?;
    let row = rows.next()?.ok_or_else(|| {
        FactorStoreError::Storage(format!("missing LightGBM specification for factor #{id}"))
    })?;
    let base_factor_id = row.get("base_factor_id")?;
    let combine_config = serde_json::from_str(&row.get::<_, String>("combine_config_json")?)?;
    let input_factors: Vec<_> = serde_json::from_str(&row.get::<_, String>("input_factors_json")?)?;
    let combine_diff = if let Some(base) = base_factor_id {
        combine_diff(conn, base, &snapshot_names(&input_factors), &combine_config)?
    } else {
        None
    };
    Ok(LgbmFactorSpec {
        base_factor_id,
        combine_diff,
        train_universe: row.get("train_universe")?,
        train_benchmark: row.get("train_benchmark")?,
        train_min_list_days: row.get("train_min_list_days")?,
        train_start_date: row.get("train_start_date")?,
        train_end_date: row.get("train_end_date")?,
        combine_config,
        input_factors,
        model_artifacts: serde_json::from_str(&row.get::<_, String>("model_artifacts_json")?)?,
        folds: serde_json::from_str(&row.get::<_, String>("folds_json")?)?,
        feature_importance: serde_json::from_str(
            &row.get::<_, String>("feature_importance_json")?,
        )?,
        oos_predicted_cells: row.get("oos_predicted_cells")?,
    })
}

fn display_param(field: &str, value: String) -> String {
    match value.as_str() {
        "cs_rank" if field == "preprocess" => "截面排名",
        "cs_rank" => "截面收益排名",
        "excess_return" => "截面超额收益",
        "cs_zscore" => "缩尾标准化",
        "none" => "不预处理",
        "rolling" => "滚动窗口",
        "expanding" => "扩展窗口",
        "regression" => "均方误差",
        "huber" => "抗噪回归",
        _ => return value,
    }
    .into()
}
fn param_changes(base: &CombineConfig, current: &CombineConfig) -> Vec<CombineParamChange> {
    let mut changes = Vec::new();
    let mut compare = |field: &str, label: &str, before: String, after: String| {
        if before != after {
            changes.push(CombineParamChange {
                field: field.into(),
                label: label.into(),
                before: display_param(field, before),
                after: display_param(field, after),
            });
        }
    };
    macro_rules! change {
 ($field:ident $(.$sub:ident)?, $label:literal) => {
 compare(concat!(stringify!($field) $(,".",stringify!($sub))?),$label,base.$field$(.$sub)?.to_string(),current.$field$(.$sub)?.to_string())
 };
 }
    change!(label_horizon, "预测收益周期");
    change!(label_mode, "预测目标");
    change!(preprocess, "特征预处理");
    change!(window_mode, "窗口模式");
    change!(train_window, "训练窗口");
    change!(valid_window, "验证窗口");
    change!(retrain_every, "重训步长");
    compare(
        "embargo_days",
        "双侧隔离期",
        base.resolved_embargo().to_string(),
        current.resolved_embargo().to_string(),
    );
    change!(lgbm.objective, "损失函数");
    change!(lgbm.num_boost_round, "最大迭代树数");
    change!(lgbm.early_stopping_rounds, "早停耐心轮数");
    change!(lgbm.learning_rate, "学习率");
    change!(lgbm.num_leaves, "最大叶子数");
    change!(lgbm.max_depth, "最大树深");
    change!(lgbm.min_data_in_leaf, "叶最小样本数");
    change!(lgbm.feature_fraction, "特征列采样");
    change!(lgbm.bagging_fraction, "样本行采样");
    change!(lgbm.lambda_l1, "L1 正则系数");
    change!(lgbm.lambda_l2, "L2 正则系数");
    change!(lgbm.seed, "随机种子");
    changes
}

fn snapshot_names(inputs: &[LgbmInputFactorSnapshot]) -> BTreeMap<i64, String> {
    inputs
        .iter()
        .filter_map(|s| Some((s.id?, s.name.clone())))
        .collect()
}

fn combine_diff(
    db: &Connection,
    base_factor_id: i64,
    current: &BTreeMap<i64, String>,
    config: &CombineConfig,
) -> Result<Option<CombineDiff>> {
    let Some((base_factor_name,inputs,params))=db.query_row(
 "SELECT f.name,s.input_factors_json,s.combine_config_json FROM factor_lgbm_specs s JOIN factors f ON f.id=s.factor_id WHERE s.factor_id=?",
 [base_factor_id],|r|Ok((r.get(0)?,r.get::<_,String>(1)?,r.get::<_,String>(2)?))).optional()? else{return Ok(None)};
    let base = snapshot_names(&serde_json::from_str::<Vec<_>>(&inputs)?);
    let difference = |a: &BTreeMap<i64, String>, b: &BTreeMap<i64, String>| {
        a.iter()
            .filter(|(id, _)| !b.contains_key(*id))
            .map(|(&id, name)| CombineFactorRef {
                id,
                name: name.clone(),
            })
            .collect()
    };
    Ok(Some(CombineDiff {
        base_factor_id,
        base_factor_name,
        base_feature_count: base.len(),
        current_feature_count: current.len(),
        added_factors: difference(current, &base),
        removed_factors: difference(&base, current),
        param_changes: param_changes(&serde_json::from_str(&params)?, config),
    }))
}

fn with_archive<T>(
    models_dir: &Path,
    result: &CombineReport,
    save: impl FnOnce(&[StoredModelArtifact]) -> Result<Option<T>>,
) -> Result<Option<T>> {
    let prefix = &result.combo_hash[..16];

    let combo_dir = models_dir.join(prefix);

    ensure_dir(&combo_dir, 0o750)?;
    let archive_lock = File::open(&combo_dir)?;
    archive_lock.lock()?;
    let mut written = Vec::new();
    let model_artifacts = result
        .fold_models
        .iter()
        .map(|model| {
            let model_path = format!("{prefix}/fold_{}.txt", model.fold_index);
            let path = models_dir.join(&model_path);
            let bytes = model.model_str.as_bytes();
            match fs::read(&path) {
                Ok(existing) if existing == bytes => {}
                Ok(_) => {
                    return Err(FactorStoreError::Storage(format!(
                        "model archive differs at {}",
                        path.display()
                    )));
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    atomic_write_bytes(&path, bytes)?;
                    written.push(path);
                }
                Err(error) => return Err(error.into()),
            }
            Ok(StoredModelArtifact {
                fold_index: model.fold_index,
                pred_start: model.pred_start,
                pred_end: model.pred_end,
                best_iteration: model.best_iteration,
                model_path,
                sha256: format!("{:x}", Sha256::digest(bytes)),
            })
        })
        .collect::<Result<Vec<_>>>();

    let saved = model_artifacts.and_then(|artifacts| save(&artifacts));
    if !matches!(saved, Ok(Some(_))) {
        for path in written {
            let _ = fs::remove_file(path);
        }
    }
    drop(archive_lock);
    saved
}

impl FactorStore {
    pub fn archive_lgbm_factor_in_study(
        &self,
        study_id: i64,
        models_dir: &Path,
        input: CreateLgbmFactorInput<'_>,
    ) -> Result<(FactorRecord, i64)> {
        with_archive(models_dir, input.report, |model_artifacts| {
            self.create_lgbm_factor_in_study(
                study_id,
                CreateLgbmFactorInput {
                    model_artifacts,
                    ..input
                },
            )
            .map(Some)
        })?
        .ok_or_else(|| FactorStoreError::Storage("archive interrupted".into()))
    }
}
impl LgbmFactorSpec {
    pub fn warmup_days(&self) -> usize {
        self.input_factors
            .iter()
            .map(|f| f.warmup_days)
            .max()
            .unwrap_or(0)
    }
    pub fn checked_inputs(&self) -> Result<Vec<qsuite_factor::CheckedFactor>> {
        self.input_factors
            .iter()
            .map(|s| {
                FactorSpec::parse_toml(&s.expr_toml)
                    .and_then(|spec| check_factor(&spec))
                    .map_err(FactorStoreError::Factor)
            })
            .collect()
    }
    pub fn evaluate_archived(
        &self,
        models_dir: &Path,
        library_path: Option<&Path>,
        context: &EvalContext,
        config: &EvalConfig,
        factor: &FactorRecord,
    ) -> Result<FactorEvalReport> {
        self.evaluate_checked(
            models_dir,
            library_path,
            context,
            config,
            factor,
            &self.checked_inputs()?,
        )
    }
    fn evaluate_checked(
        &self,
        models_dir: &Path,
        library_path: Option<&Path>,
        context: &EvalContext,
        config: &EvalConfig,
        factor: &FactorRecord,
        checked: &[qsuite_factor::CheckedFactor],
    ) -> Result<FactorEvalReport> {
        let models = self
            .model_artifacts
            .iter()
            .map(|artifact| {
                let relative = Path::new(&artifact.model_path);
                if relative.as_os_str().is_empty()
                    || relative
                        .components()
                        .any(|c| !matches!(c, std::path::Component::Normal(_)))
                {
                    return Err(FactorStoreError::Storage(format!(
                        "invalid model artifact path: {}",
                        relative.display()
                    )));
                }
                let path = models_dir.join(relative);
                let bytes = fs::read(&path).map_err(|error| {
                    FactorStoreError::Storage(format!(
                        "cannot read model {}: {error}",
                        path.display()
                    ))
                })?;
                if format!("{:x}", Sha256::digest(&bytes)) != artifact.sha256 {
                    return Err(FactorStoreError::Storage(format!(
                        "SHA-256 mismatch for model {}",
                        path.display()
                    )));
                }
                let model_str = String::from_utf8(bytes).map_err(|error| {
                    FactorStoreError::Storage(format!(
                        "invalid model text {}: {error}",
                        path.display()
                    ))
                })?;
                Ok(FoldModelSnapshot {
                    fold_index: artifact.fold_index,
                    pred_start: artifact.pred_start,
                    pred_end: artifact.pred_end,
                    best_iteration: artifact.best_iteration,
                    model_str,
                })
            })
            .collect::<Result<Vec<_>>>()?;

        let dates = context.obs_dates();
        let signals = predict_on_view(
            context.0,
            self.combine_config.preprocess,
            checked,
            &models,
            library_path,
        )
        .map_err(|e| FactorStoreError::Storage(e.to_string()))?;
        let securities = &context.panel().securities;
        let columns: HashMap<_, _> = securities
            .iter()
            .enumerate()
            .map(|(column, security)| (security.security_id, column))
            .collect();
        let mut values = vec![f64::NAN; dates.len() * securities.len()];
        for (row, date) in dates.iter().enumerate() {
            if let Some(daily) = signals.get(date) {
                for (security, value) in daily {
                    if let Some(&column) = columns.get(security) {
                        values[row * securities.len() + column] = *value;
                    }
                }
            }
        }
        Ok(context.evaluate_signal_matrix(
            &values,
            &factor.expr_hash,
            self.warmup_days(),
            config,
        )?)
    }
}
