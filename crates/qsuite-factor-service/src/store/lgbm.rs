use super::*;
use qsuite_factor_types::combine::{CombineConfig, FoldModelSnapshot, encode_fold_models_blob};
use qsuite_storage::blobs::{put_blob, validate_sha256};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
mod active_folds;
mod feature;
mod input_proof;
pub(super) use input_proof::{archived_issue, require_editable};
pub(super) mod plan;
pub(super) use plan::{check_continuation, check_direct_snapshot};
mod runs;
pub use runs::SegmentEvalTaskRecord;
pub(super) use runs::cancel_runs;
pub(crate) use runs::enqueue_segment_eval_in;

#[derive(serde::Deserialize)]
struct LegacyStoredModelArtifact {
    fold_index: usize,
    pred_start: String,
    pred_end: String,
    best_iteration: usize,
    model_path: String,
    sha256: String,
}

impl LegacyStoredModelArtifact {
    fn load(self, root: &Path) -> Result<FoldModelSnapshot> {
        let relative = Path::new(&self.model_path);
        if relative.as_os_str().is_empty()
            || relative
                .components()
                .any(|c| !matches!(c, std::path::Component::Normal(_)))
        {
            return Err(FactorServiceError::Storage(format!(
                "invalid legacy model path: {}",
                self.model_path
            )));
        }
        let path = root.join(relative);
        let failure = |message: &str| {
            FactorServiceError::Storage(format!("legacy model {}: {message}", path.display()))
        };
        let resolved = path.canonicalize().map_err(|e| failure(&e.to_string()))?;
        if !resolved.starts_with(root) {
            return Err(failure("path escapes legacy models directory"));
        }
        let bytes = std::fs::read(resolved).map_err(|e| failure(&e.to_string()))?;
        if format!("{:x}", Sha256::digest(&bytes)) != self.sha256 {
            return Err(failure("SHA-256 mismatch"));
        }
        Ok(FoldModelSnapshot {
            fold_index: self.fold_index,
            pred_start: self
                .pred_start
                .parse()
                .map_err(|_| failure("invalid pred_start"))?,
            pred_end: self
                .pred_end
                .parse()
                .map_err(|_| failure("invalid pred_end"))?,
            best_iteration: self.best_iteration,
            model_str: String::from_utf8(bytes).map_err(|_| failure("invalid UTF-8"))?,
            members: Vec::new(),
            linear: None,
            active_input_indices: None,
        })
    }
}

pub(super) fn migrate_model_blobs(
    tx: &Transaction<'_>,
    legacy: Option<&Path>,
    blobs: Option<&Path>,
) -> Result<()> {
    let has_legacy_models = tx.prepare(
        "SELECT 1 FROM pragma_table_info('factor_lgbm_specs') WHERE name='model_artifacts_json'",
    )?.exists([])?;
    if !has_legacy_models {
        return Ok(());
    }
    let rows = tx
        .prepare(
            "SELECT factor_id, model_artifacts_json FROM factor_lgbm_specs ORDER BY factor_id",
        )?
        .query_map([], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if !rows.is_empty() {
        let (Some(legacy), Some(blobs)) = (legacy, blobs) else {
            return Err(FactorServiceError::Storage(
                "factor v14 migration requires legacy_models_dir and blobs_dir".into(),
            ));
        };
        let root = legacy.canonicalize().map_err(|e| {
            FactorServiceError::Storage(format!(
                "legacy models directory {}: {e}",
                legacy.display()
            ))
        })?;
        for (factor_id, raw) in rows {
            let artifacts: Vec<LegacyStoredModelArtifact> = serde_json::from_str(&raw)?;
            let folds = artifacts
                .into_iter()
                .map(|a| a.load(&root))
                .collect::<Result<Vec<_>>>()?;
            let bundle = encode_fold_models_blob(&folds)
                .map_err(|e| FactorServiceError::Storage(format!("factor #{factor_id}: {e}")))?;
            let sha = put_blob(blobs, &bundle)?;
            tx.execute(
                "UPDATE factor_lgbm_specs SET model_blob_sha256 = ?1 WHERE factor_id = ?2",
                params![sha, factor_id],
            )?;
        }
    }
    tx.execute_batch("ALTER TABLE factor_lgbm_specs DROP COLUMN model_artifacts_json;")?;
    Ok(())
}

pub fn active_model_blob_hashes_in(conn: &Connection) -> Result<BTreeSet<String>> {
    let mut hashes = BTreeSet::new();
    for table in [
        "factor_combine_specs",
        "factor_combine_segment_models",
        "factor_lgbm_specs",
        "factor_gru_specs",
        "factor_gru_segment_models",
    ] {
        let has_col = conn
            .prepare(&format!(
                "SELECT 1 FROM pragma_table_info('{table}') WHERE name='model_blob_sha256'"
            ))?
            .exists([])?;
        if !has_col {
            continue;
        }
        let mut stmt = conn.prepare(&format!(
            "SELECT DISTINCT model_blob_sha256 FROM {table} WHERE model_blob_sha256 != ''"
        ))?;
        for hash in stmt.query_map([], |row| row.get::<_, String>(0))? {
            hashes.insert(hash?);
        }
    }
    Ok(hashes)
}

impl FactorService {
    pub fn active_model_blob_hashes_in(conn: &Connection) -> Result<BTreeSet<String>> {
        active_model_blob_hashes_in(conn)
    }

    pub fn active_model_blob_hashes(&self) -> Result<BTreeSet<String>> {
        match self.open_ro_if_exists()? {
            Some(conn) => active_model_blob_hashes_in(&conn),
            None => Ok(BTreeSet::new()),
        }
    }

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
        let (snapshot, dates) = self.combine_calendar_snapshot();
        self.write_tx(|tx| {
            let study = load_study(tx, Some(study_id))?;
            factor_sets::validate_link(tx, study_id, input.factor_set_id)?;
            let ids = input
                .input_factors
                .iter()
                .map(|s| s.id)
                .collect::<Option<Vec<_>>>();
            let source = plan::submission_source(tx, &study, input.factor_set_id)?;
            let resolved_scope = Self::resolve_model_scope_in(
                tx,
                &study,
                input.factor_set_id,
                input.report.combine_config.scope_universe.as_deref(),
            )?;
            if resolved_scope != input.report.combine_config.scope_universe
                || resolved_scope.is_some() && ids.is_none()
            {
                return Err(FactorServiceError::InvalidInput(
                    "scope_universe requires a matching configuration and frozen input IDs".into(),
                ));
            }
            let bound = matches!(&source, plan::Source::Rolling(p) if p.parent_snapshot.is_some());
            if bound && ids.is_none() {
                return Err(FactorServiceError::InvalidInput(
                    "rolling snapshot models require all input factor IDs".into(),
                ));
            }
            let plan = ids
                .as_deref()
                .map(|ids| {
                    let inputs = plan::Inputs {
                        study: &study,
                        ids,
                        config: &input.report.combine_config,
                        dates: dates.as_deref(),
                    };
                    let plan = inputs.resolve(source, FactorServiceError::InvalidInput)?;
                    plan.check_report(&input.report.folds)?;
                    Ok::<_, FactorServiceError>(plan)
                })
                .transpose()?;
            // Offline archives may lack a calendar revision. Keep the worker
            // identity as evidence and still bind the frozen continuation.
            let revision =
                snapshot
                    .as_deref()
                    .or((bound || resolved_scope.is_some())
                        .then_some(input.report.combo_hash.as_str()));
            let hash = plan
                .as_ref()
                .zip(revision)
                .map(|(plan, id)| plan.model_hash(id))
                .transpose()?;
            register(tx, study_id, input, plan.as_ref(), hash.as_deref())
        })
    }
}

fn effective_discovery_end_date_in(
    tx: &Transaction<'_>,
    factor_id: i64,
    visited: &mut BTreeSet<i64>,
) -> Result<Option<qsuite_core::TradeDate>> {
    if !visited.insert(factor_id) {
        return Ok(None);
    }
    let row: Option<(String, Option<String>)> = tx
        .query_row(
            "SELECT kind, discovery_end_date FROM factors WHERE id = ?1",
            [factor_id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    let Some((kind, raw_end)) = row else {
        return Ok(None);
    };
    let mut best = if let Some(raw_end) = raw_end {
        Some(raw_end.parse::<qsuite_core::TradeDate>().map_err(|_| {
            FactorServiceError::Storage(format!(
                "invalid discovery_end_date '{raw_end}' on factor #{factor_id}"
            ))
        })?)
    } else {
        None
    };
    if matches!(kind.as_str(), "gru" | "lgbm" | "linear") {
        let parent_ids: Vec<i64> = tx
            .prepare("SELECT parent_id FROM factor_parents WHERE child_id = ?1 ORDER BY parent_id")?
            .query_map([factor_id], |r| r.get(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for pid in parent_ids {
            if let Some(p_end) = effective_discovery_end_date_in(tx, pid, visited)? {
                best = Some(best.map_or(p_end, |cur| cur.max(p_end)));
            }
        }
    }
    Ok(best)
}

fn register(
    tx: &Transaction<'_>,
    study_id: i64,
    input: CreateLgbmFactorInput<'_>,
    plan: Option<&plan::FrozenPlan>,
    model_hash: Option<&str>,
) -> Result<(FactorRecord, i64)> {
    validate_sha256(input.model_blob_sha256)
        .map_err(|e| FactorServiceError::InvalidInput(e.to_string()))?;
    let study = load_study(tx, Some(study_id))?;
    if let Some(feature) = &input.report.combine_config.feature_neutralize {
        if study.market != "cn_a" {
            return Err(FactorServiceError::InvalidInput(format!(
                "feature_neutralize is not supported on market {}",
                study.market
            )));
        }
        feature
            .validate_universe(&study.universe)
            .map_err(|e| FactorServiceError::InvalidInput(e.to_string()))?;
        input
            .report
            .combine_config
            .validate()
            .map_err(|e| FactorServiceError::InvalidInput(e.to_string()))?;
        plan.ok_or_else(|| {
            FactorServiceError::InvalidInput("feature_neutralize requires frozen input IDs".into())
        })?
        .check_feature(&input.report.combine_config)?;
    }
    require_phase(&study, PhaseKind::FactorCombine)?;
    input_proof::validate_registration(&input)?;
    let report = input.report;
    eval::check_range(
        &study,
        study.current_segment_seq,
        &report.eval.config.start_date.to_string(),
        &report.eval.config.end_date.to_string(),
    )?;
    if let Some(name) = input.name {
        validate_factor_name(name)?;
    }
    let target_kind = match report.combine_config.model_kind() {
        qsuite_factor_types::combine::CombineModelKind::Lgbm => FactorKind::Lgbm,
        qsuite_factor_types::combine::CombineModelKind::Linear => FactorKind::Linear,
    };
    if report.combo_hash != report.eval.expr_hash {
        return Err(FactorServiceError::Conflict(
            "组合模型和评测报告的输入哈希不一致".into(),
        ));
    }
    let hash = model_hash.unwrap_or(&report.combo_hash);
    let reusable_result =
        reusable_combine(tx, &study, hash, target_kind, report.eval.config.fee_bps);
    if let Some(name) = input.name
        && let Some(existing_id) = tx
            .query_row(
                "SELECT id FROM factors WHERE market = ?1 AND name = ?2",
                params![study.market, name],
                |r| r.get(0),
            )
            .optional()?
        && !matches!(reusable_result, Ok(Some((id, _))) if id == existing_id)
    {
        return Err(FactorServiceError::DuplicateName {
            existing_id,
            name: name.into(),
        });
    }
    let parents: BTreeSet<_> = input.parent_ids.iter().copied().collect();
    let allow_any_kind = report.combine_config.is_fixed_weights();
    let mut max_discovery_end: Option<qsuite_core::TradeDate> = None;
    for parent_id in &parents {
        let row: Option<(String, Option<String>)> = tx
            .query_row(
                "SELECT kind, discovery_end_date FROM factors WHERE id=?1 AND market=?2",
                params![parent_id, study.market],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        let Some((parent_kind, _)) = row else {
            return Err(FactorServiceError::InvalidInput(format!(
                "combine parent #{parent_id} does not exist in market {}",
                study.market
            )));
        };
        let kind_ok = if allow_any_kind {
            matches!(parent_kind.as_str(), "expr" | "lgbm" | "linear" | "gru")
        } else {
            parent_kind == "expr"
        };
        if !kind_ok {
            return Err(FactorServiceError::InvalidInput(format!(
                "LightGBM parent #{parent_id} must be an existing expression factor"
            )));
        }
        let mut visited = BTreeSet::new();
        if let Some(effective_end) = effective_discovery_end_date_in(tx, *parent_id, &mut visited)?
        {
            max_discovery_end =
                Some(max_discovery_end.map_or(effective_end, |cur| cur.max(effective_end)));
        }
    }
    let discovery_end_date_str = max_discovery_end.map(|d| d.to_string());

    let (id, already_attached) = if let Some((id, attached)) = reusable_result? {
        FactorService::require_combine_inputs_in(tx, id)?;
        let train_end: String = tx.query_row(
            "SELECT train_end_date FROM factor_combine_specs WHERE factor_id=?",
            [id],
            |r| r.get(0),
        )?;
        eval::check_end(&study, study.current_segment_seq, &train_end)?;

        (id, attached)
    } else {
        check_name(tx, &study.market, input.name, 0)?;
        let id = register::insert_factor_row_in(
            tx,
            register::RawFactorInsert {
                market: &study.market,
                name: input.name,
                description: input.description,
                kind: target_kind,
                source: FactorSource::Combine,
                source_model: None,
                expr_toml: None,
                expr_hash: hash,
                canonical_hash: None,
                oriented_canonical_hash: None,
                field_groups_json: None,
                discovery_end_date: discovery_end_date_str.as_deref(),
            },
        )?;
        for parent_id in parents {
            tx.execute(
                "INSERT INTO factor_parents(child_id,parent_id) VALUES (?1,?2)",
                [id, parent_id],
            )?;
        }
        let config = &report.eval.config;
        tx.execute(
            "INSERT INTO factor_combine_specs (
                factor_id, train_universe, train_benchmark, train_min_list_days, train_start_date,
                train_end_date, combine_config_json, input_factors_json, extra_factors_json,
                model_blob_sha256, folds_json, feature_importance_json, oos_predicted_cells,
                base_factor_id, factor_set_id, training_plan_json
             ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16)",
            params![
                id,
                report
                    .combine_config
                    .scope_universe
                    .as_ref()
                    .unwrap_or(&config.universe),
                config.benchmark,
                input.train_min_list_days,
                config.start_date.to_string(),
                config.end_date.to_string(),
                serde_json::to_string(&report.combine_config)?,
                serde_json::to_string(input.input_factors)?,
                serde_json::to_string(input.extra_factors)?,
                input.model_blob_sha256,
                serde_json::to_string(&report.folds)?,
                serde_json::to_string(&report.feature_importance)?,
                report.oos_predicted_cells,
                input.base_factor_id,
                input.factor_set_id,
                plan.map(serde_json::to_string).transpose()?,
            ],
        )?;
        (id, false)
    };
    if !already_attached {
        attach(tx, study_id, id, StudyFactorOrigin::Combined)?;
    }
    let factor = record(tx, study_id, id)?;
    // Bind the evaluation to the logical model, leaving kernel reports and
    // previously archived model hashes intact.
    let mut rebound;
    let eval = if model_hash.is_some() {
        rebound = report.eval.clone();
        rebound.expr_hash = hash.to_owned();
        &rebound
    } else {
        &report.eval
    };
    let eval_id = eval::archive_eval(tx, &study, study.current_segment_seq, &factor, eval)?;
    Ok((factor, eval_id))
}

fn reusable_combine(
    tx: &Connection,
    study: &StudyRecord,
    hash: &str,
    kind: FactorKind,
    report_fee_bps: f64,
) -> Result<Option<(i64, bool)>> {
    let found = tx
        .query_row(
            "SELECT f.id, f.kind, sf.factor_id IS NOT NULL
             FROM factors f
             LEFT JOIN study_factors sf ON sf.factor_id = f.id AND sf.study_id = ?1
             WHERE f.market = ?2 AND f.expr_hash = ?3",
            params![study.id, study.market, hash],
            |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, bool>(2)?,
                ))
            },
        )
        .optional()?;
    let Some((existing_id, k, attached)) = found else {
        return Ok(None);
    };
    if k != kind.to_string() {
        return Err(FactorServiceError::DuplicateExprHash {
            existing_id,
            expr_hash: hash.into(),
        });
    }
    if !attached {
        return Ok(Some((existing_id, false)));
    }
    let study_fee_bps = qsuite_factor_types::eval::normalize_fee_bps(study.fee_bps);
    let eval_fee_bps = qsuite_factor_types::eval::normalize_fee_bps(report_fee_bps);
    let already_evaluated_at_fee: bool = tx.query_row(
        "SELECT EXISTS(
             SELECT 1 FROM study_segment_evals sse
             JOIN factor_evals e ON e.id = sse.eval_id
             WHERE sse.study_id = ?1
               AND sse.factor_id = ?2
               AND sse.segment_seq = ?3
               AND COALESCE(e.fee_bps, 0.0) = ?4
         )",
        params![
            study.id,
            existing_id,
            study.current_segment_seq,
            study_fee_bps
        ],
        |r| r.get(0),
    )?;
    if already_evaluated_at_fee || eval_fee_bps.to_bits() != study_fee_bps.to_bits() {
        return Err(FactorServiceError::DuplicateExprHash {
            existing_id,
            expr_hash: hash.into(),
        });
    }
    Ok(Some((existing_id, true)))
}
pub(super) fn load_spec(conn: &Connection, study_id: i64, id: i64) -> Result<LgbmFactorSpec> {
    let mut stmt = conn.prepare(
        "SELECT l.*,s.id AS study_set_id,s.name AS factor_set_name
         FROM factor_combine_specs l
         LEFT JOIN study_factor_sets s ON s.study_id=?2 AND s.id=coalesce(
            (SELECT r.factor_set_id FROM study_combine_runs r
             INNER JOIN tasks t ON t.task_id=r.task_id
             WHERE r.study_id=?2 AND r.result_factor_id=l.factor_id AND t.status='completed'
             ORDER BY r.task_id DESC LIMIT 1), l.factor_set_id)
         WHERE l.factor_id=?1",
    )?;
    let mut rows = stmt.query([id, study_id])?;
    let row = rows.next()?.ok_or_else(|| {
        FactorServiceError::Storage(format!("missing LightGBM specification for factor #{id}"))
    })?;
    let base_factor_id = row.get("base_factor_id")?;
    let combine_config: CombineConfig =
        serde_json::from_str(&row.get::<_, String>("combine_config_json")?)?;
    let train_universe: String = row.get("train_universe")?;
    if combine_config
        .scope_universe
        .as_ref()
        .is_some_and(|s| s != &train_universe)
    {
        return Err(FactorServiceError::Conflict(format!(
            "scope_universe disagrees with train_universe for factor #{id}"
        )));
    }
    let input_factors: Vec<_> = serde_json::from_str(&row.get::<_, String>("input_factors_json")?)?;
    let extra_factors: Vec<_> = serde_json::from_str(&row.get::<_, String>("extra_factors_json")?)?;
    let combine_diff = if let Some(base) = base_factor_id {
        combine_diff(conn, base, &snapshot_names(&input_factors), &combine_config)?
    } else {
        None
    };
    let train_benchmark: String = row.get("train_benchmark")?;
    let train_min_list_days = row.get("train_min_list_days")?;
    let frozen: Option<String> =
        if combine_config.scope_universe.is_some() || combine_config.feature_neutralize.is_some() {
            row.get("training_plan_json")?
        } else {
            None
        };
    if combine_config.feature_neutralize.is_some() {
        let raw = frozen.as_deref().ok_or_else(|| {
            FactorServiceError::Conflict(
                "feature_neutralize requires a frozen training plan".into(),
            )
        })?;
        serde_json::from_str::<plan::FrozenPlan>(raw)?.check_feature(&combine_config)?;
    }
    let selection_universe = if combine_config.scope_universe.is_some() {
        Some(plan::model_selection(
            frozen.as_deref(),
            &combine_config,
            &train_benchmark,
            train_min_list_days,
        )?)
    } else {
        None
    };
    Ok(LgbmFactorSpec {
        selection_universe,
        factor_set_id: row.get("study_set_id")?,
        factor_set_name: row.get("factor_set_name")?,
        base_factor_id,
        combine_diff,
        train_universe,
        train_benchmark,
        train_min_list_days,
        train_start_date: row.get("train_start_date")?,
        train_end_date: row.get("train_end_date")?,
        combine_config,
        input_factors,
        extra_factors,
        model_blob_sha256: row.get("model_blob_sha256")?,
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
        "lambdarank" => "排序（LambdaRank）",
        "rank_xendcg" => "排序（RankXENDCG）",
        "sector" => "行业中性",
        "sector_size" => "行业市值双中性",
        "uniform" => "均匀权重",
        "top_heavy" => "多头头部加权",
        "lgbm" => "LightGBM",
        "linear" => "正则化线性",
        "squared" => "平方损失",
        "rank_ic" => "截面 RankIC",
        "loss" => "加权损失",
        "fixed_weights" => "固定权重线性",
        "zero_fill" => "缺失置零",
        "renormalize" => "缺失重归一化",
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
            compare(
                concat!(stringify!($field) $(, ".", stringify!($sub))?),
                $label,
                base.$field$(.$sub)?.to_string(),
                current.$field$(.$sub)?.to_string(),
            )
        };
    }
    change!(label_horizon, "预测收益周期");
    change!(label_mode, "预测目标");
    change!(label_neutralize, "标签中性化");
    change!(sample_weight_mode, "样本权重");
    change!(preprocess, "特征预处理");
    if base.scope_universe.is_some() || current.scope_universe.is_some() {
        compare(
            "scope_universe",
            "训练股票池",
            base.scope_universe
                .as_deref()
                .unwrap_or("课题股票池")
                .into(),
            current
                .scope_universe
                .as_deref()
                .unwrap_or("课题股票池")
                .into(),
        );
        let label = |cfg: &CombineConfig| match cfg.sampling() {
            Some(p) if p.predict_scope == qsuite_factor_types::combine::PredictScope::Filtered => {
                "训练池内合格股票"
            }
            _ => "课题股票池",
        };
        compare(
            "predict_scope",
            "预测范围",
            label(base).into(),
            label(current).into(),
        );
    }
    compare(
        "ensemble_seeds",
        "集成随机种子",
        base.ensemble_seeds
            .as_ref()
            .map_or_else(|| "单种子".into(), |s| format!("{s:?}")),
        current
            .ensemble_seeds
            .as_ref()
            .map_or_else(|| "单种子".into(), |s| format!("{s:?}")),
    );
    compare(
        "signal_ema_halflife",
        "信号平滑半衰期",
        base.signal_ema_halflife
            .map_or_else(|| "关闭".into(), |h| h.to_string()),
        current
            .signal_ema_halflife
            .map_or_else(|| "关闭".into(), |h| h.to_string()),
    );
    compare(
        "feature_neutralize",
        "组合输入特征中性化",
        base.feature_neutralize
            .as_ref()
            .map_or_else(|| "关闭".into(), ToString::to_string),
        current
            .feature_neutralize
            .as_ref()
            .map_or_else(|| "关闭".into(), ToString::to_string),
    );
    compare(
        "post_neutralize",
        "组合输出后正交化",
        base.post_neutralize
            .as_ref()
            .map_or_else(|| "关闭".into(), ToString::to_string),
        current
            .post_neutralize
            .as_ref()
            .map_or_else(|| "关闭".into(), ToString::to_string),
    );
    compare(
        "extra_factor_ids",
        "常驻扩展特征",
        base.extra_factor_ids
            .as_ref()
            .map_or_else(|| "关闭".into(), |ids| format!("{ids:?}")),
        current
            .extra_factor_ids
            .as_ref()
            .map_or_else(|| "关闭".into(), |ids| format!("{ids:?}")),
    );
    compare(
        "ts_zscore_factor_ids",
        "时序标准化特征",
        base.ts_zscore_factor_ids
            .as_ref()
            .map_or_else(|| "关闭".into(), |ids| format!("{ids:?}")),
        current
            .ts_zscore_factor_ids
            .as_ref()
            .map_or_else(|| "关闭".into(), |ids| format!("{ids:?}")),
    );
    compare(
        "ts_norm_window",
        "时序标准化窗口",
        base.ts_norm_window
            .map_or_else(|| "默认".into(), |w| w.to_string()),
        current
            .ts_norm_window
            .map_or_else(|| "默认".into(), |w| w.to_string()),
    );
    let pool = |c: &CombineConfig| {
        c.sampling().map_or_else(
            || "未启用".to_string(),
            |p| serde_json::to_string(&p).expect("sampling settings"),
        )
    };
    compare("sample_filter", "训练样本池", pool(base), pool(current));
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
    compare(
        "model_kind",
        "模型类型",
        base.model_kind().to_string(),
        current.model_kind().to_string(),
    );
    if let (Some(bl), Some(cl)) = (&base.linear, &current.linear) {
        compare(
            "linear.loss",
            "线性损失函数",
            bl.loss.to_string(),
            cl.loss.to_string(),
        );
        compare(
            "linear.alpha",
            "正则强度",
            bl.alpha.to_string(),
            cl.alpha.to_string(),
        );
        compare(
            "linear.alpha_grid",
            "正则网格",
            bl.alpha_grid
                .as_ref()
                .map_or_else(|| "固定".into(), |g| format!("{g:?}")),
            cl.alpha_grid
                .as_ref()
                .map_or_else(|| "固定".into(), |g| format!("{g:?}")),
        );
        compare(
            "linear.valid_metric",
            "验证选参指标",
            bl.valid_metric.to_string(),
            cl.valid_metric.to_string(),
        );
        compare(
            "linear.method",
            "线性合成方法",
            bl.method.to_string(),
            cl.method.to_string(),
        );
        compare(
            "linear.clip_sigma",
            "去极值倍数",
            bl.clip_sigma
                .map_or_else(|| "默认".into(), |v| v.to_string()),
            cl.clip_sigma
                .map_or_else(|| "默认".into(), |v| v.to_string()),
        );
        compare(
            "linear.shrinkage",
            "等权收缩系数",
            bl.shrinkage
                .map_or_else(|| "默认".into(), |v| v.to_string()),
            cl.shrinkage
                .map_or_else(|| "默认".into(), |v| v.to_string()),
        );
        compare(
            "linear.l1_ratio",
            "L1 比例",
            bl.l1_ratio.to_string(),
            cl.l1_ratio.to_string(),
        );
        compare(
            "linear.huber_delta",
            "Huber 阈值倍数",
            bl.huber_delta
                .map_or_else(|| "默认".into(), |v| v.to_string()),
            cl.huber_delta
                .map_or_else(|| "默认".into(), |v| v.to_string()),
        );
        compare(
            "linear.non_negative",
            "非负权重约束",
            bl.resolved_non_negative().to_string(),
            cl.resolved_non_negative().to_string(),
        );
        compare(
            "linear.time_decay_halflife",
            "时间衰减半衰期",
            bl.time_decay_halflife
                .map_or_else(|| "关闭".into(), |v| v.to_string()),
            cl.time_decay_halflife
                .map_or_else(|| "关闭".into(), |v| v.to_string()),
        );
        compare(
            "linear.missing_policy",
            "缺失腿处理策略",
            bl.missing_policy.to_string(),
            cl.missing_policy.to_string(),
        );
        compare(
            "linear.weights",
            "固定腿权重",
            bl.weights
                .as_ref()
                .map_or_else(|| "无".into(), |w| format!("{w:?}")),
            cl.weights
                .as_ref()
                .map_or_else(|| "无".into(), |w| format!("{w:?}")),
        );
        compare(
            "linear.min_valid_feature_ratio",
            "有效特征最小占比",
            bl.min_valid_feature_ratio.to_string(),
            cl.min_valid_feature_ratio.to_string(),
        );
    } else if !base.is_linear() && !current.is_linear() {
        change!(lgbm.objective, "损失函数");
        compare(
            "lgbm.lambdarank_truncation_level",
            "排序截断深度",
            base.lgbm
                .lambdarank_truncation_level
                .map_or_else(|| "默认".into(), |v| v.to_string()),
            current
                .lgbm
                .lambdarank_truncation_level
                .map_or_else(|| "默认".into(), |v| v.to_string()),
        );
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
        compare(
            "lgbm.monotone_constraints",
            "特征单调约束",
            base.lgbm
                .monotone_constraints
                .as_ref()
                .map_or_else(|| "关闭".into(), |mc| format!("{mc:?}")),
            current
                .lgbm
                .monotone_constraints
                .as_ref()
                .map_or_else(|| "关闭".into(), |mc| format!("{mc:?}")),
        );
        compare(
            "monotone_by_factor",
            "按因子ID单调约束",
            base.monotone_by_factor
                .as_ref()
                .map_or_else(|| "关闭".into(), |mc| format!("{mc:?}")),
            current
                .monotone_by_factor
                .as_ref()
                .map_or_else(|| "关闭".into(), |mc| format!("{mc:?}")),
        );
        change!(lgbm.seed, "随机种子");
    }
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
    let Some((base_factor_name, inputs, params)) = db
        .query_row(
            "SELECT f.name,s.input_factors_json,s.combine_config_json
         FROM factor_combine_specs s JOIN factors f ON f.id=s.factor_id WHERE s.factor_id=?",
            [base_factor_id],
            |r| Ok((r.get(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?)),
        )
        .optional()?
    else {
        return Ok(None);
    };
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

impl LgbmFactorSpec {
    pub fn has_non_expr_inputs(&self) -> bool {
        self.input_factors
            .iter()
            .any(|f| f.expr_toml.trim().is_empty())
    }

    pub fn warmup_days(&self) -> usize {
        let ts_set: BTreeSet<i64> = self
            .combine_config
            .ts_zscore_factor_ids
            .iter()
            .flatten()
            .copied()
            .collect();
        let ts_lead = self
            .combine_config
            .resolved_ts_norm_window()
            .saturating_sub(1);
        self.input_factors
            .iter()
            .chain(self.extra_factors.iter())
            .map(|f| {
                if f.id.is_some_and(|id| ts_set.contains(&id)) {
                    f.warmup_days.saturating_add(ts_lead)
                } else {
                    f.warmup_days
                }
            })
            .max()
            .unwrap_or(0)
            .max(
                self.combine_config
                    .post_neutralize
                    .as_ref()
                    .map_or(0, |p| p.warmup_days()),
            )
    }
    pub fn checked_inputs(&self) -> Result<Vec<qsuite_factor::CheckedFactor>> {
        self.input_factors
            .iter()
            .map(|s| {
                FactorSpec::parse_toml(&s.expr_toml)
                    .and_then(|spec| check_factor(&spec))
                    .map_err(FactorServiceError::Factor)
            })
            .collect()
    }
    pub fn checked_extra_inputs(&self) -> Result<Vec<qsuite_factor::CheckedFactor>> {
        self.extra_factors
            .iter()
            .map(|s| {
                FactorSpec::parse_toml(&s.expr_toml)
                    .and_then(|spec| check_factor(&spec))
                    .map_err(FactorServiceError::Factor)
            })
            .collect()
    }
    pub fn ts_zscore_col_indices(&self) -> Vec<usize> {
        resolve_ts_zscore_col_indices(
            &self.input_factors,
            &self.extra_factors,
            &self.combine_config,
        )
    }
}

pub fn resolve_ts_zscore_col_indices(
    input_factors: &[LgbmInputFactorSnapshot],
    extra_factors: &[LgbmInputFactorSnapshot],
    combine_config: &CombineConfig,
) -> Vec<usize> {
    let Some(ts_ids) = combine_config.ts_zscore_factor_ids.as_deref() else {
        return Vec::new();
    };
    if ts_ids.is_empty() {
        return Vec::new();
    }
    let ts_set: BTreeSet<i64> = ts_ids.iter().copied().collect();
    let mut seen: BTreeSet<i64> = BTreeSet::new();
    let mut col = 0usize;
    let mut indices = Vec::new();
    for f in input_factors.iter().chain(extra_factors.iter()) {
        if let Some(id) = f.id {
            if !seen.insert(id) {
                continue;
            }
            if ts_set.contains(&id) {
                indices.push(col);
            }
        }
        col += 1;
    }
    indices
}

fn read_segment_combine_model(row: &rusqlite::Row<'_>) -> Result<SegmentCombineModelRecord> {
    Ok(SegmentCombineModelRecord {
        factor_id: row.get("factor_id")?,
        study_id: row.get("study_id")?,
        segment_seq: row.get("segment_seq")?,
        input_factors: serde_json::from_str(&row.get::<_, String>("input_factors_json")?)?,
        extra_factors: serde_json::from_str(&row.get::<_, String>("extra_factors_json")?)?,
        model_blob_sha256: row.get("model_blob_sha256")?,
        folds: serde_json::from_str(&row.get::<_, String>("folds_json")?)?,
        oos_predicted_cells: row.get("oos_predicted_cells")?,
        created_at: row.get("created_at")?,
    })
}

impl FactorService {
    pub fn save_segment_combine_model(&self, rec: &SegmentCombineModelRecord) -> Result<()> {
        self.save_segment_combine_with_slices(rec, &[])
    }

    pub fn save_segment_combine_with_slices(
        &self,
        rec: &SegmentCombineModelRecord,
        slices: &[FactorSetSliceRecord],
    ) -> Result<()> {
        let slices_json = (!slices.is_empty())
            .then(|| serde_json::to_string(slices))
            .transpose()?;
        validate_sha256(&rec.model_blob_sha256)
            .map_err(|e| FactorServiceError::InvalidInput(e.to_string()))?;
        let inputs_json = serde_json::to_string(&rec.input_factors)?;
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
                "INSERT INTO factor_combine_segment_models (
                    factor_id, study_id, segment_seq, input_factors_json, extra_factors_json,
                    model_blob_sha256, folds_json, oos_predicted_cells, created_at, continuation_slices_json
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
                 ON CONFLICT(factor_id, study_id, segment_seq) DO UPDATE SET
                    input_factors_json = excluded.input_factors_json,
                    extra_factors_json = excluded.extra_factors_json,
                    model_blob_sha256 = excluded.model_blob_sha256,
                    folds_json = excluded.folds_json,
                    oos_predicted_cells = excluded.oos_predicted_cells,
                    continuation_slices_json = excluded.continuation_slices_json",
                params![
                    rec.factor_id,
                    rec.study_id,
                    rec.segment_seq,
                    inputs_json,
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

    pub fn get_segment_combine_model(
        &self,
        factor_id: i64,
        study_id: i64,
        segment_seq: i32,
    ) -> Result<Option<SegmentCombineModelRecord>> {
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(None);
        };
        let mut stmt = conn.prepare(
            "SELECT * FROM factor_combine_segment_models
             WHERE factor_id = ?1 AND study_id = ?2 AND segment_seq = ?3",
        )?;
        let mut rows = stmt.query(params![factor_id, study_id, segment_seq])?;
        rows.next()?.map(read_segment_combine_model).transpose()
    }

    pub fn latest_segment_combine_model_up_to(
        &self,
        factor_id: i64,
        study_id: i64,
        max_segment_seq: i32,
    ) -> Result<Option<SegmentCombineModelRecord>> {
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(None);
        };
        let mut stmt = conn.prepare(
            "SELECT * FROM factor_combine_segment_models
             WHERE factor_id = ?1 AND study_id = ?2 AND segment_seq <= ?3
             ORDER BY segment_seq DESC LIMIT 1",
        )?;
        let mut rows = stmt.query(params![factor_id, study_id, max_segment_seq])?;
        rows.next()?.map(read_segment_combine_model).transpose()
    }

    pub fn factor_combine_train_segment_seq(
        &self,
        study_id: i64,
        factor_id: i64,
    ) -> Result<Option<i32>> {
        let Some(conn) = self.open_ro_if_exists()? else {
            return Ok(None);
        };
        let from_run: Option<i32> = conn
            .query_row(
                "SELECT r.segment_seq FROM study_combine_runs r
                 JOIN tasks t ON t.task_id = r.task_id
                 WHERE r.study_id = ?1 AND r.result_factor_id = ?2 AND t.status = 'completed'
                 ORDER BY r.segment_seq ASC, r.task_id ASC LIMIT 1",
                params![study_id, factor_id],
                |r| r.get(0),
            )
            .optional()?;
        if from_run.is_some() {
            return Ok(from_run);
        }
        Ok(conn
            .query_row(
                "SELECT MIN(segment_seq) FROM study_segment_evals
                 WHERE study_id = ?1 AND factor_id = ?2",
                params![study_id, factor_id],
                |r| r.get::<_, Option<i32>>(0),
            )?
            .filter(|&seq| seq >= 1))
    }
}

#[cfg(test)]
mod tests {
    use super::param_changes;
    use qsuite_factor_types::combine::{CombineConfig, LinearMethod, LinearTrainParams};

    #[test]
    fn param_changes_reports_statistical_linear_diffs() {
        let base = CombineConfig {
            linear: Some(LinearTrainParams {
                method: LinearMethod::WinsorZscore,
                clip_sigma: Some(2.5),
                ..Default::default()
            }),
            ..Default::default()
        };
        let current = CombineConfig {
            linear: Some(LinearTrainParams {
                method: LinearMethod::IcIrLinear,
                shrinkage: Some(0.3),
                non_negative: Some(false),
                ..Default::default()
            }),
            ..Default::default()
        };
        let changes = param_changes(&base, &current);
        let find = |path: &str| {
            changes
                .iter()
                .find(|c| c.field == path)
                .unwrap_or_else(|| panic!("missing diff for {path}: {changes:?}"))
        };
        assert_eq!(find("linear.method").before, "winsor_zscore");
        assert_eq!(find("linear.method").after, "ic_ir_linear");
        assert_eq!(find("linear.clip_sigma").before, "2.5");
        assert_eq!(find("linear.clip_sigma").after, "默认");
        assert_eq!(find("linear.shrinkage").before, "默认");
        assert_eq!(find("linear.shrinkage").after, "0.3");
        assert!(changes.iter().all(|c| c.field != "linear.non_negative"));

        let default_icir = CombineConfig {
            linear: Some(LinearTrainParams {
                method: LinearMethod::IcIrLinear,
                ..Default::default()
            }),
            ..Default::default()
        };
        let default_changes = param_changes(&base, &default_icir);
        let nn = default_changes
            .iter()
            .find(|c| c.field == "linear.non_negative")
            .unwrap();
        assert_eq!(nn.before, "false");
        assert_eq!(nn.after, "true");
    }

    #[test]
    fn lgbm_spec_warmup_checked_context_and_param_changes() {
        use super::{LgbmFactorSpec, LgbmInputFactorSnapshot};
        use qsuite_factor_types::combine::TrainParams;

        let make_snap =
            |id: i64, name: &str, expr: &str, warmup_days: usize| LgbmInputFactorSnapshot {
                id: Some(id),
                name: name.into(),
                expr_hash: format!("hash_{id}"),
                warmup_days,
                expr_toml: expr.into(),
            };
        let input_a = make_snap(1, "fa", "[steps]\noutput = 'close / open - 1'", 5);
        let ctx_a = make_snap(2, "ca", "[steps]\noutput = 'ts_std(close, 5)'", 10);

        let mut spec = LgbmFactorSpec {
            selection_universe: None,
            factor_set_id: None,
            factor_set_name: None,
            base_factor_id: None,
            combine_diff: None,
            train_universe: "all_stock".into(),
            train_benchmark: "000300.SH".into(),
            train_min_list_days: 60,
            train_start_date: "2020-01-02".into(),
            train_end_date: "2024-12-31".into(),
            combine_config: CombineConfig::default(),
            input_factors: vec![input_a],
            extra_factors: vec![],
            model_blob_sha256: "0".repeat(64),
            folds: vec![],
            feature_importance: vec![],
            oos_predicted_cells: 0,
        };
        assert_eq!(spec.warmup_days(), 5);
        assert_eq!(spec.checked_inputs().unwrap().len(), 1);
        assert!(spec.checked_extra_inputs().unwrap().is_empty());

        spec.extra_factors = vec![ctx_a];
        spec.combine_config.ts_zscore_factor_ids = Some(vec![2]);
        assert_eq!(spec.warmup_days(), 10 + 240 - 1);
        spec.combine_config.ts_norm_window = Some(60);
        assert_eq!(spec.warmup_days(), 10 + 60 - 1);
        assert_eq!(spec.checked_extra_inputs().unwrap().len(), 1);
        assert_eq!(spec.ts_zscore_col_indices(), vec![1]);

        let base = CombineConfig::default();
        let current = CombineConfig {
            extra_factor_ids: Some(vec![2]),
            ts_zscore_factor_ids: Some(vec![2]),
            ts_norm_window: Some(60),
            monotone_by_factor: Some([(1, 1)].into_iter().collect()),
            lgbm: TrainParams {
                monotone_constraints: Some(vec![1]),
                ..Default::default()
            },
            ..Default::default()
        };
        let changes = param_changes(&base, &current);
        let find = |path: &str| {
            changes
                .iter()
                .find(|c| c.field == path)
                .unwrap_or_else(|| panic!("missing diff for {path}: {changes:?}"))
        };
        assert_eq!(find("extra_factor_ids").before, "关闭");
        assert_eq!(find("extra_factor_ids").after, "[2]");
        assert_eq!(find("ts_zscore_factor_ids").before, "关闭");
        assert_eq!(find("ts_zscore_factor_ids").after, "[2]");
        assert_eq!(find("ts_norm_window").before, "默认");
        assert_eq!(find("ts_norm_window").after, "60");
        assert_eq!(find("lgbm.monotone_constraints").before, "关闭");
        assert_eq!(find("lgbm.monotone_constraints").after, "[1]");
        assert_eq!(find("monotone_by_factor").before, "关闭");
        assert_eq!(find("monotone_by_factor").after, "{1: 1}");

        let pn_cfg = qsuite_factor_types::combine::PostNeutralizeConfig {
            style: qsuite_factor_types::combine::PostNeutralizeStyle::Vol,
            lookback_days: 60,
            strength: 0.5,
            controls: qsuite_factor_types::combine::PostNeutralizeControls::SectorSize,
        };
        spec.combine_config.ts_zscore_factor_ids = None;
        spec.combine_config.post_neutralize = Some(pn_cfg.clone());
        assert_eq!(spec.warmup_days(), 60);

        let with_pn = CombineConfig {
            post_neutralize: Some(pn_cfg),
            ..Default::default()
        };
        let pn_changes = param_changes(&base, &with_pn);
        let pn_diff = pn_changes
            .iter()
            .find(|c| c.field == "post_neutralize")
            .unwrap();
        assert_eq!(pn_diff.before, "关闭");
        assert_eq!(
            pn_diff.after,
            "vol(lookback=60, strength=0.5, controls=sector_size)"
        );
    }
}
