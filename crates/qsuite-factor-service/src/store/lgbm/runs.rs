use super::plan::{FrozenPlan, Inputs};
use super::*;
use crate::Cne5Archive;
use FactorServiceError::{Conflict, InvalidInput, StudyBoundaryViolation};
use qsuite_core::TradeDate;
use qsuite_factor_types::combine::CombineReport;

use qsuite_storage::tasks::{TaskKind, TaskPriority, TaskStatus, TaskStore};
use std::sync::atomic::{AtomicBool, Ordering};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentEvalTaskRecord {
    pub task_id: i64,
    pub study_id: i64,
    pub segment_seq: i32,
    pub after_combine_task_id: i64,
    pub factor_ids: Vec<i64>,
    pub consecutive_failures: usize,
    pub status: TaskStatus,
    pub error_message: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

const RUN_SELECT: &str = "SELECT r.task_id,r.study_id,r.segment_seq,
 CASE t.status WHEN 'pausing' THEN 'running' WHEN 'paused' THEN 'running' WHEN 'cancelling' THEN 'running' ELSE t.status END AS status,
 r.target_name,r.description,r.tags_json,r.archived_at,r.base_factor_id,
 r.input_factor_ids_json,r.combine_config_json,
 CASE WHEN json_extract(r.combine_config_json,'$.scope_universe') IS NOT NULL
   THEN coalesce(json_extract(r.training_plan_json,'$.scope.selection_scope'),'all-stock')
 END AS selection_universe,
 t.progress_done AS done_folds,coalesce(t.progress_total,0) AS total_folds,
 r.result_factor_id,f.name AS result_factor_name,t.error_message,r.consecutive_failures,
 t.created_at,t.started_at,t.updated_at,t.finished_at,r.factor_set_id,s.name AS factor_set_name
 FROM study_combine_runs r
 INNER JOIN tasks t ON t.task_id=r.task_id
 LEFT JOIN study_factor_sets s ON s.id=r.factor_set_id
 LEFT JOIN factors f ON f.id=r.result_factor_id";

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
    let task_id: i64 = r.get("task_id")?;
    Ok(StudyCombineRunRecord {
        selection_universe: r.get("selection_universe")?,
        factor_set_id: r.get("factor_set_id")?,
        factor_set_name: r.get("factor_set_name")?,
        id: task_id,
        task_id,
        study_id: r.get("study_id")?,
        segment_seq: r.get("segment_seq")?,
        status: parse_stored(r.get("status")?)?,
        target_name: r.get("target_name")?,
        description: r.get("description")?,
        tags: r
            .get::<_, Option<String>>("tags_json")
            .unwrap_or(None)
            .and_then(|raw| serde_json::from_str::<Vec<String>>(&raw).ok())
            .unwrap_or_default(),
        archived_at: r.get("archived_at").unwrap_or(None),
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
pub(super) fn run_record(db: &Connection, id: i64) -> Result<StudyCombineRunRecord> {
    let mut stmt = db.prepare(&format!("{RUN_SELECT} WHERE r.task_id=?"))?;
    let mut rows = stmt.query([id])?;
    read_run(
        db,
        rows.next()?
            .ok_or_else(|| FactorServiceError::NotFound(format!("combine run #{id}")))?,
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

pub(in crate::store) fn cancel_runs(
    tx: &Transaction<'_>,
    study_id: i64,
    id: Option<i64>,
    reason: Option<&str>,
) -> Result<()> {
    let ids = tx
        .prepare(
            "SELECT r.task_id FROM study_combine_runs r
             INNER JOIN tasks t ON t.task_id = r.task_id
             WHERE r.study_id=?1 AND (?2 IS NULL OR r.task_id=?2)
               AND t.status IN ('queued','running','pausing','paused')",
        )?
        .query_map(params![study_id, id], |r| r.get(0))?
        .collect::<rusqlite::Result<Vec<i64>>>()?;
    let stamp = now();
    for tid in ids {
        TaskStore::cancel_task_in(tx, tid, None, reason, Some("cancelled"), &stamp)?;
    }
    Ok(())
}

fn meta_combine_depth_in(
    db: &Connection,
    factor_id: i64,
    visiting: &mut BTreeSet<i64>,
) -> Result<usize> {
    use qsuite_factor_types::combine::MAX_COMBINE_DEPTH;
    if !visiting.insert(factor_id) {
        return Err(InvalidInput(format!(
            "circular meta-combine dependency detected involving factor #{factor_id}"
        )));
    }
    let result = (|| -> Result<usize> {
        let kind: Option<String> = db
            .query_row("SELECT kind FROM factors WHERE id = ?1", [factor_id], |r| {
                r.get(0)
            })
            .optional()?;
        if !matches!(kind.as_deref(), Some("lgbm" | "linear")) {
            return Ok(0);
        }
        let raw_inputs: Option<String> = db
            .query_row(
                "SELECT input_factors_json FROM factor_combine_specs WHERE factor_id = ?1",
                [factor_id],
                |r| r.get(0),
            )
            .optional()?;
        let Some(raw_inputs) = raw_inputs else {
            return Ok(0);
        };
        let inputs: Vec<LgbmInputFactorSnapshot> = serde_json::from_str(&raw_inputs)?;
        if !inputs.iter().any(|f| f.expr_toml.trim().is_empty()) {
            return Ok(0);
        }
        let mut max_child = 0usize;
        for leg in &inputs {
            if let Some(leg_id) = leg.id {
                let d = meta_combine_depth_in(db, leg_id, visiting)?;
                max_child = max_child.max(d);
            }
        }
        let depth = 1 + max_child;
        if depth > MAX_COMBINE_DEPTH {
            return Err(InvalidInput(format!(
                "meta-combine nesting depth ({depth}) exceeds maximum supported depth ({MAX_COMBINE_DEPTH})"
            )));
        }
        Ok(depth)
    })();
    visiting.remove(&factor_id);
    result
}

#[derive(Clone, Copy)]
enum CombineInputSource {
    Submission,
    // Retry and restart must resolve the saved columns, even after a status change.
    Frozen,
}

// The worker resolves every slice against the union of primary and extra columns,
// even when the fold schedule skips a slice. Keep each slice's published order.
fn validate_slice_inputs(
    db: &Connection,
    study: &StudyRecord,
    slices: &[FactorSetSliceRecord],
    ids: &[i64],
    config: &CombineConfig,
    source: CombineInputSource,
) -> Result<()> {
    let Some(first) = slices.first() else {
        return Ok(());
    };
    let set_id = first.set_id;
    let available: BTreeSet<_> = ids
        .iter()
        .chain(config.extra_factor_ids.iter().flatten())
        .collect();
    let mut checked = BTreeSet::new();
    let mut visible = db.prepare_cached(
        "SELECT ids.value, sf.status FROM json_each(?1) ids
         LEFT JOIN factors f ON f.id=ids.value AND f.market=?2 AND f.kind='expr'
         LEFT JOIN study_factors sf ON sf.study_id=?3 AND sf.factor_id=f.id
         ORDER BY ids.key",
    )?;
    let mut missing = Vec::new();
    for slice in slices {
        let seq = slice.slice_seq;
        let references = &slice.factor_ids;
        // Resolve each distinct ID only on first use. Scope the diagnostic to
        // visible expressions without loading formulas or evaluation reports.
        let new_ids: Vec<_> = references
            .iter()
            .copied()
            .filter(|id| checked.insert(*id))
            .collect();
        if new_ids.is_empty() {
            continue;
        }
        let mut members = visible.query(params![
            serde_json::to_string(&new_ids)?,
            study.market,
            study.id
        ])?;
        while let Some(member) = members.next()? {
            let id: i64 = member.get(0)?;
            let status: Option<String> = member.get(1)?;
            let reason = match (source, status.as_deref()) {
                (_, None) => "references an expression unavailable in this study".to_owned(),
                (CombineInputSource::Submission, Some(status))
                    if !matches!(status, "evaluated" | "accepted") =>
                {
                    format!(
                        "references factor #{id} with status '{status}', expected evaluated or accepted"
                    )
                }
                _ if available.contains(&id) => continue,
                (CombineInputSource::Submission, _) => format!(
                    "references factor #{id} missing from input_factor_ids and extra_factor_ids"
                ),
                (CombineInputSource::Frozen, _) => {
                    format!("references factor #{id} missing from the frozen combine inputs")
                }
            };
            missing.push(format!("slice #{seq} {reason}"));
        }
    }
    if !missing.is_empty() {
        let message = format!("rolling factor set #{set_id} {}", missing.join(", "));
        return Err(match source {
            CombineInputSource::Submission => InvalidInput(message),
            CombineInputSource::Frozen => Conflict(format!(
                "{message}。请研究员按原意补全输入列并换名新建组合。"
            )),
        });
    }
    Ok(())
}

pub(super) fn validate_frozen_inputs(
    db: &Connection,
    run: &StudyCombineRunRecord,
    slices: &[FactorSetSliceRecord],
    study: &StudyRecord,
) -> Result<()> {
    validate_slice_inputs(
        db,
        study,
        slices,
        &run.input_factor_ids,
        &run.combine_config,
        CombineInputSource::Frozen,
    )
}

fn validated_inputs(
    db: &Connection,
    study: &StudyRecord,
    input: &CreateStudyCombineRunInput,
    config: &mut CombineConfig,
    slices: &[FactorSetSliceRecord],
) -> Result<Vec<i64>> {
    let requested = input.input_factor_ids.as_deref();
    let set_id = input.factor_set_id;
    let monotone = input.combine_config.lgbm.monotone_constraints.as_deref();
    let fixed_weights = config
        .linear
        .as_ref()
        .filter(|l| l.method == qsuite_factor_types::combine::LinearMethod::FixedWeights)
        .and_then(|l| l.weights.as_ref());
    if let Some(weights) = fixed_weights {
        if set_id.is_some() {
            return Err(InvalidInput(
                "linear.method=fixed_weights does not use factor_set_id; specify input_factor_ids / linear.weights directly"
                    .into(),
            ));
        }
        let weight_ids: Vec<i64> = weights.keys().copied().collect();
        let ids = if let Some(raw_ids) = requested {
            let mut sorted = raw_ids.to_vec();
            sorted.sort_unstable();
            if sorted.windows(2).any(|w| w[0] == w[1]) {
                return Err(InvalidInput(
                    "duplicate factor id in input_factor_ids is not allowed for fixed_weights"
                        .into(),
                ));
            }
            if sorted != weight_ids {
                return Err(InvalidInput(
                    "input_factor_ids must exactly match linear.weights keys for fixed_weights"
                        .into(),
                ));
            }
            sorted
        } else {
            weight_ids
        };
        if ids.len() < 2 {
            return Err(InvalidInput(
                "at least two factors are required for fixed_weights".into(),
            ));
        }
        let allowed = db
            .prepare(
                "SELECT f.id FROM study_factors sf JOIN factors f ON f.id=sf.factor_id
                 WHERE sf.study_id=?1 AND sf.status IN ('evaluated','accepted')
                   AND f.market=?2 AND f.kind IN ('expr','lgbm','linear','gru')
                 ORDER BY f.id",
            )?
            .query_map(params![study.id, study.market], |r| r.get(0))?
            .collect::<rusqlite::Result<Vec<i64>>>()?;
        let mut max_child_depth = 0usize;
        for &id in &ids {
            if allowed.binary_search(&id).is_err() {
                return Err(InvalidInput(format!(
                    "factor #{id} is not an evaluated or accepted factor/model in this study"
                )));
            }
            let mut visiting = BTreeSet::new();
            let depth = meta_combine_depth_in(db, id, &mut visiting)?;
            max_child_depth = max_child_depth.max(depth);
            // Validate leg source availability on current segment (catches missing rolling continuation).
            let _ = eval::load_factor_source_spec_in(
                db,
                id,
                Some((study.id, study.current_segment_seq)),
            )?;
        }
        if 1 + max_child_depth > qsuite_factor_types::combine::MAX_COMBINE_DEPTH {
            return Err(InvalidInput(format!(
                "meta-combine nesting depth ({}) exceeds maximum supported depth ({})",
                1 + max_child_depth,
                qsuite_factor_types::combine::MAX_COMBINE_DEPTH
            )));
        }
        return Ok(ids);
    }
    let accepted = db
        .prepare(
            "SELECT f.id FROM study_factors sf JOIN factors f ON f.id=sf.factor_id
 WHERE sf.study_id=?1 AND (sf.status='accepted' OR (?3 AND sf.status='evaluated')) AND f.kind='expr' AND (?2 IS NULL OR f.id IN (SELECT factor_id FROM study_factor_set_current_items WHERE set_id=?2)) ORDER BY f.id",
        )?
        .query_map(
            params![study.id, set_id.filter(|_| requested.is_none()), requested.is_some() || set_id.is_some()],
            |r| r.get(0),
        )?
        .collect::<rusqlite::Result<Vec<i64>>>()?;
    validate_slice_inputs(
        db,
        study,
        slices,
        requested.unwrap_or(&accepted),
        &input.combine_config,
        CombineInputSource::Submission,
    )?;
    let (ids, sorted_monotone) = if let Some(raw_ids) = requested {
        if let Some(mc) = monotone {
            if raw_ids.len() != mc.len() {
                return Err(InvalidInput(format!(
                    "monotone_constraints length ({}) must equal input_factor_ids length ({})",
                    mc.len(),
                    raw_ids.len()
                )));
            }
            let mut pairs: Vec<(i64, i8)> =
                raw_ids.iter().copied().zip(mc.iter().copied()).collect();
            pairs.sort_unstable_by_key(|(id, _)| *id);
            for w in pairs.windows(2) {
                if w[0].0 == w[1].0 {
                    return Err(InvalidInput(format!(
                        "duplicate input_factor_id #{} is not allowed when monotone_constraints is specified",
                        w[0].0
                    )));
                }
            }
            let ids: Vec<i64> = pairs.iter().map(|(id, _)| *id).collect();
            let mc_sorted: Vec<i8> = pairs.iter().map(|(_, c)| *c).collect();
            if let Some(id) = ids.iter().find(|id| accepted.binary_search(id).is_err()) {
                return Err(InvalidInput(format!(
                    "factor #{id} is not an evaluated or accepted expression in this study"
                )));
            }
            (ids, Some(mc_sorted))
        } else {
            let mut ids = raw_ids.to_vec();
            ids.sort_unstable();
            ids.dedup();
            if let Some(id) = ids.iter().find(|id| accepted.binary_search(id).is_err()) {
                return Err(InvalidInput(format!(
                    "factor #{id} is not an evaluated or accepted expression in this study"
                )));
            }
            (ids, None)
        }
    } else if let Some(mc) = monotone {
        if accepted.len() != mc.len() {
            return Err(InvalidInput(format!(
                "monotone_constraints length ({}) must equal input factor count ({})",
                mc.len(),
                accepted.len()
            )));
        }
        (accepted, Some(mc.to_vec()))
    } else {
        (accepted, None)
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
    validated_extra_and_column_configs(db, study, &ids, !slices.is_empty(), config)?;
    config.lgbm.monotone_constraints = sorted_monotone;
    Ok(ids)
}

fn validated_extra_and_column_configs(
    db: &Connection,
    study: &StudyRecord,
    input_ids: &[i64],
    is_rolling_set: bool,
    config: &mut CombineConfig,
) -> Result<()> {
    if is_rolling_set && config.lgbm.monotone_constraints.is_some() {
        return Err(InvalidInput(
            "rolling factor set requires monotone_by_factor instead of lgbm.monotone_constraints"
                .into(),
        ));
    }
    if let Some(raw_ids) = config.extra_factor_ids.as_deref() {
        let allowed = db
            .prepare(
                "SELECT f.id FROM study_factors sf JOIN factors f ON f.id=sf.factor_id
                 WHERE sf.study_id=?1 AND sf.status IN ('evaluated','accepted') AND f.kind='expr'
                 ORDER BY f.id",
            )?
            .query_map([study.id], |r| r.get(0))?
            .collect::<rusqlite::Result<Vec<i64>>>()?;
        let mut ids = raw_ids.to_vec();
        ids.sort_unstable();
        ids.dedup();
        if let Some(id) = ids.iter().find(|id| allowed.binary_search(id).is_err()) {
            return Err(InvalidInput(format!(
                "extra factor #{id} is not an evaluated or accepted expression in this study"
            )));
        }
        config.extra_factor_ids = Some(ids);
    }
    let mut union_ids: BTreeSet<i64> = input_ids.iter().copied().collect();
    if let Some(extra) = config.extra_factor_ids.as_deref() {
        union_ids.extend(extra.iter().copied());
    }
    if let Some(raw_ts) = config.ts_zscore_factor_ids.as_deref() {
        let mut ids = raw_ts.to_vec();
        ids.sort_unstable();
        ids.dedup();
        if let Some(id) = ids.iter().find(|id| !union_ids.contains(id)) {
            return Err(InvalidInput(format!(
                "ts_zscore factor #{id} must be in input_factor_ids or extra_factor_ids"
            )));
        }
        config.ts_zscore_factor_ids = Some(ids);
    }
    if let Some(monotone_map) = &config.monotone_by_factor {
        for (&id, &dir) in monotone_map {
            if !(-1..=1).contains(&dir) {
                return Err(InvalidInput(format!(
                    "monotone_by_factor[#{id}] must be -1, 0, or 1"
                )));
            }
            if is_rolling_set {
                let exists_expr: bool = db.query_row(
                    "SELECT EXISTS(SELECT 1 FROM factors WHERE id=?1 AND market=?2 AND kind='expr')",
                    params![id, study.market],
                    |r| r.get(0),
                )?;
                if !exists_expr {
                    return Err(InvalidInput(format!(
                        "monotone_by_factor factor #{id} is not an expression factor in market {}",
                        study.market
                    )));
                }
            } else if !union_ids.contains(&id) {
                return Err(InvalidInput(format!(
                    "monotone_by_factor factor #{id} must be in input_factor_ids or extra_factor_ids"
                )));
            }
        }
    }
    Ok(())
}

struct Admission<'a> {
    name: Option<&'a str>,
    ids: Vec<i64>,
    config: CombineConfig,
    plan: FrozenPlan,
    reuse: Option<i64>,
}

fn admit<'a>(
    tx: &Connection,
    study: &StudyRecord,
    input: &'a CreateStudyCombineRunInput,
    dates: Option<&[TradeDate]>,
) -> Result<Admission<'a>> {
    if study.market == "crypto"
        && input
            .combine_config
            .sample_filter
            .as_ref()
            .is_some_and(|f| f.ownership_types.is_some())
    {
        return Err(InvalidInput(
            "sample_filter.ownership_types is only supported on market cn_a (not crypto)".into(),
        ));
    }
    if study.market != "cn_a" && input.combine_config.feature_neutralize.is_some() {
        return Err(InvalidInput(format!(
            "feature_neutralize is only supported on market cn_a (got {})",
            study.market
        )));
    }
    if study.market == "crypto" && input.combine_config.post_neutralize.is_some() {
        return Err(InvalidInput(
            "post_neutralize is only supported on market cn_a (not crypto)".into(),
        ));
    }
    if study.market == "crypto" && input.combine_config.is_fixed_weights() {
        return Err(InvalidInput(
            "linear.method=fixed_weights is only supported on market cn_a (not crypto)".into(),
        ));
    }
    let mut normalized_config = input.combine_config.clone();
    normalized_config.scope_universe = FactorService::resolve_model_scope_in(
        tx,
        study,
        input.factor_set_id,
        normalized_config.scope_universe.as_deref(),
    )?;
    if normalized_config.scope_universe.is_some() {
        normalized_config.predict_scope = Some(normalized_config.predict_scope.unwrap_or_default());
    }
    if study.universe == "all-etf" {
        normalized_config.validate_for_universe(&qsuite_factor_types::eval::UniverseSpec::AllEtf)
    } else {
        normalized_config.validate()
    }
    .map_err(|e| InvalidInput(e.to_string()))?;
    require_phase(study, PhaseKind::FactorCombine)?;
    let name = input
        .target_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if let Some(name) = name {
        validate_factor_name(name)?;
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
    if input.combine_config.is_fixed_weights() && input.factor_set_id.is_some() {
        return Err(InvalidInput(
            "linear.method=fixed_weights does not use factor_set_id; specify input_factor_ids / linear.weights directly"
                .into(),
        ));
    }
    let source = plan::submission_source(tx, study, input.factor_set_id)?;
    let ids = validated_inputs(
        tx,
        study,
        input,
        &mut normalized_config,
        plan::slices(&source),
    )?;
    let inputs = Inputs {
        study,
        ids: &ids,
        config: &normalized_config,
        dates,
    };
    let plan = inputs.resolve(source, InvalidInput)?;
    let reuse = inputs.reserve(tx, &plan, name, None)?;
    Ok(Admission {
        name,
        ids,
        config: normalized_config,
        plan,
        reuse,
    })
}

impl FactorService {
    pub fn dry_run_study_combine(
        &self,
        study_target: Option<&str>,
        input: &CreateStudyCombineRunInput,
    ) -> Result<serde_json::Value> {
        let (snapshot, dates) = self.combine_calendar_snapshot();
        let mut conn = self.initialized_reader()?;
        let tx = conn.transaction()?;
        let study = load_study(&tx, Some(study::resolve_id(&tx, study_target)?))?;
        let Admission {
            ids,
            config: normalized_config,
            plan,
            ..
        } = admit(&tx, &study, input, dates.as_deref())?;
        qsuite_core::meta::normalize_tags(&input.tags).map_err(InvalidInput)?;
        qsuite_core::meta::normalize_note(input.description.as_deref()).map_err(InvalidInput)?;
        let selection = Self::resolve_model_scope_in(&tx, &study, input.factor_set_id, None)?;
        let train = normalized_config
            .scope_universe
            .as_ref()
            .unwrap_or(&study.universe);
        let predict = if normalized_config.predict_scope
            == Some(qsuite_factor_types::combine::PredictScope::All)
        {
            &study.universe
        } else {
            train
        };
        let mut output = serde_json::json!({
            "valid": true,
            "selection_universe": selection.as_ref().unwrap_or(&study.universe),
            "train_universe": train,
            "predict_universe": predict,
            "study_id": study.id,
            "segment_seq": study.current_segment_seq,
            "factor_set_id": input.factor_set_id,
            "input_factor_ids": ids,
            "factor_count": ids.len(),
            "model_kind": normalized_config.model_kind().to_string(),
            "resolved_config": normalized_config,
        });
        let history = feature::nested_history(&tx, &study, &ids, &normalized_config)?;
        if normalized_config.feature_neutralize.is_some() {
            let warnings = feature::broadcast_warnings(&tx, &ids, &normalized_config)?;
            output["warnings"] = serde_json::json!(warnings);
        }
        drop(tx);
        drop(conn);
        let revision =
            self.feature_revision(&plan, history, snapshot.as_deref(), dates.as_deref())?;
        if normalized_config.feature_neutralize.is_some() || history.is_some() {
            output["feature_requirements"] = serde_json::json!({
                "folds":plan.folds,
                "circ_cap":normalized_config.feature_neutralize.as_ref().is_some_and(|c| !c.is_cne5()),
                "cne5_observation_digest":revision,
            });
        }
        Ok(output)
    }

    pub fn prepare_combine_retry_in(
        tx: &Transaction<'_>,
        task_id: i64,
        dates: Option<&[TradeDate]>,
    ) -> Result<(Option<String>, String, Option<i64>)> {
        let run = run_record(tx, task_id)?;
        let study = load_study(tx, Some(run.study_id))?;
        if run.combine_config.is_fixed_weights() {
            let mut max_child_depth = 0usize;
            for &id in &run.input_factor_ids {
                let mut visiting = BTreeSet::new();
                let depth = meta_combine_depth_in(tx, id, &mut visiting)
                    .map_err(|e| Conflict(e.to_string()))?;
                max_child_depth = max_child_depth.max(depth);
                let _ = eval::load_factor_source_spec_in(tx, id, Some((study.id, run.segment_seq)))
                    .map_err(|e| Conflict(e.to_string()))?;
            }
            if 1 + max_child_depth > qsuite_factor_types::combine::MAX_COMBINE_DEPTH {
                return Err(Conflict(format!(
                    "meta-combine nesting depth ({}) exceeds maximum supported depth ({})",
                    1 + max_child_depth,
                    qsuite_factor_types::combine::MAX_COMBINE_DEPTH
                )));
            }
        }
        let inputs = Inputs {
            study: &study,
            ids: &run.input_factor_ids,
            config: &run.combine_config,
            dates,
        };
        if let Some(id) = tx.query_row(
            "SELECT reuse_factor_id FROM study_combine_runs WHERE task_id=?",
            [task_id],
            |r| r.get::<_, Option<i64>>(0),
        )? {
            Self::require_combine_inputs_in(tx, id)?;
        }
        let plan = inputs.restore(tx, &run)?;
        let reuse = inputs.reserve(tx, &plan, None, None)?;
        // A retry is a fresh task. Do not rewrite the failed parent's
        // checkpoint, accounting or missing legacy evidence.
        let pending: bool = tx.query_row(
            "SELECT json_type(training_plan_json,'$.folds') IS 'null' FROM study_combine_runs WHERE task_id=?",
            [task_id], |row| row.get(0),
        )?;
        let plan = if pending || plan.cne5_observation_digest.is_some() {
            plan.pending()
        } else {
            plan
        };
        Ok((run.target_name, serde_json::to_string(&plan)?, reuse))
    }

    pub fn create_study_combine_run(
        &self,
        study_target: Option<&str>,
        input: &CreateStudyCombineRunInput,
    ) -> Result<StudyCombineRunRecord> {
        self.create_study_combine_run_with_submitter(study_target, input, None)
    }

    pub fn create_study_combine_run_with_submitter(
        &self,
        study_target: Option<&str>,
        input: &CreateStudyCombineRunInput,
        submitted_by: Option<&str>,
    ) -> Result<StudyCombineRunRecord> {
        let (snapshot, dates) = self.combine_calendar_snapshot();
        // Check immutable manifest metadata without holding the SQLite writer.
        let preview = if input
            .combine_config
            .feature_neutralize
            .as_ref()
            .is_some_and(|c| c.is_cne5())
            || input.combine_config.is_fixed_weights()
        {
            let mut conn = self.initialized_reader()?;
            let tx = conn.transaction()?;
            let study = load_study(&tx, Some(study::resolve_id(&tx, study_target)?))?;
            let admission = admit(&tx, &study, input, dates.as_deref())?;
            let history = feature::nested_history(&tx, &study, &admission.ids, &admission.config)?;
            drop(tx);
            drop(conn);
            self.feature_revision(
                &admission.plan,
                history,
                snapshot.as_deref(),
                dates.as_deref(),
            )?;
            Some(admission.plan.key)
        } else {
            None
        };
        self.write_tx(|tx| {
            let study = load_study(tx, Some(study::resolve_id(tx, study_target)?))?;
            let Admission { name, ids, config: normalized_config, plan, reuse } =
                admit(tx, &study, input, dates.as_deref())?;
            if preview.as_ref().is_some_and(|key| key != &plan.key) {
                return Err(Conflict("combine plan changed during feature_neutralize preflight".into()));
            }
            let stamp = now();
            let task_id = TaskStore::create_task_with_submitter_in(
                tx,
                TaskKind::Combine,
                name.unwrap_or("因子组合"),
                Some(study.id),
                TaskPriority::Normal,
                None,
                submitted_by,
                &stamp,
            )?;
            tx.execute(
                "UPDATE tasks SET progress_unit='折', updated_at=?1 WHERE task_id=?2",
                params![stamp, task_id],
            )?;
            let norm_tags = qsuite_core::meta::normalize_tags(&input.tags).map_err(InvalidInput)?;
            let norm_desc = qsuite_core::meta::normalize_note(input.description.as_deref())
                .map_err(InvalidInput)?;
            tx.execute(
                "INSERT INTO study_combine_runs(
                task_id,study_id,segment_seq,target_name,description,tags_json,base_factor_id,
                input_factor_ids_json,combine_config_json,factor_set_id,training_plan_json,reuse_factor_id
             ) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",
                params![
                    task_id,
                    study.id,
                    study.current_segment_seq,
                    name,
                    norm_desc,
                    serde_json::to_string(&norm_tags)?,
                    input.base_factor_id,
                    serde_json::to_string(&ids)?,
                    serde_json::to_string(&normalized_config)?,
                    input.factor_set_id,
                    serde_json::to_string(&plan.pending())?,
                    reuse,
                ],
            )?;
            run_record(tx, task_id)
        })
    }

    pub fn list_study_combine_runs(
        &self,
        study_id: i64,
        status: Option<StudyCombineRunStatus>,
        limit: usize,
    ) -> Result<Vec<StudyCombineRunRecord>> {
        self.list_study_combine_runs_filtered(study_id, status, None, limit, 0)
    }

    pub fn list_study_combine_runs_filtered(
        &self,
        study_id: i64,
        status: Option<StudyCombineRunStatus>,
        search: Option<&str>,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<StudyCombineRunRecord>> {
        self.list_combine_runs(study_id, status, false, search, &[], true, limit, offset)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn list_study_combine_runs_with_meta(
        &self,
        study_id: i64,
        status: Option<StudyCombineRunStatus>,
        search: Option<&str>,
        tags: &[String],
        include_archived: bool,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<StudyCombineRunRecord>> {
        let norm_tags = qsuite_core::meta::normalize_tags(tags).map_err(InvalidInput)?;
        self.list_combine_runs(
            study_id,
            status,
            false,
            search,
            &norm_tags,
            include_archived,
            limit,
            offset,
        )
    }

    pub fn list_ended_study_combine_runs(
        &self,
        study_id: i64,
        limit: usize,
    ) -> Result<Vec<StudyCombineRunRecord>> {
        self.list_combine_runs(study_id, None, true, None, &[], true, limit, 0)
    }

    pub fn update_study_combine_run_meta(
        &self,
        target: Option<&str>,
        run_id: i64,
        input: &UpdateAssetMetaInput,
    ) -> Result<StudyCombineRunRecord> {
        let norm_note = match &input.note {
            Some(opt) => {
                Some(qsuite_core::meta::normalize_note(opt.as_deref()).map_err(InvalidInput)?)
            }
            None => None,
        };
        self.write_tx(|tx| {
            let study = load_study(tx, Some(study::resolve_id(tx, target)?))?;
            study::require_active_study(&study)?;
            let existing = run_record(tx, run_id)?;
            if existing.study_id != study.id {
                return Err(FactorServiceError::NotFound(format!("combine run #{run_id}")));
            }
            let next_tags = qsuite_core::meta::apply_tag_delta(
                &existing.tags,
                &input.add_tags,
                &input.remove_tags,
            )
            .map_err(InvalidInput)?;
            let next_desc = match &norm_note {
                Some(n) => n.clone(),
                None => existing.description.clone(),
            };
            let next_archived = match input.archived {
                Some(true) => existing.archived_at.clone().or_else(|| Some(now())),
                Some(false) => None,
                None => existing.archived_at.clone(),
            };
            tx.execute(
                "UPDATE study_combine_runs SET tags_json=?1, description=?2, archived_at=?3 WHERE task_id=?4",
                params![serde_json::to_string(&next_tags)?, next_desc, next_archived, run_id],
            )?;
            run_record(tx, run_id)
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn list_combine_runs(
        &self,
        study_id: i64,
        status: Option<StudyCombineRunStatus>,
        ended: bool,
        search: Option<&str>,
        tags: &[String],
        include_archived: bool,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<StudyCombineRunRecord>> {
        let Some(db) = self.open_ro_if_exists()? else {
            return Ok(vec![]);
        };
        let search = search.map(str::trim).filter(|s| !s.is_empty());
        let mut stmt = db.prepare(&format!(
            "{RUN_SELECT} WHERE r.study_id=?1
            AND (?2 IS NULL OR CASE t.status WHEN 'pausing' THEN 'running' WHEN 'paused' THEN 'running' WHEN 'cancelling' THEN 'running' ELSE t.status END = ?2)
            AND (NOT ?3 OR t.status IN ('completed','cancelled','failed'))
            AND (?4 = 1 OR r.archived_at IS NULL)
            AND (?5 IS NULL
                 OR CAST(r.task_id AS TEXT) = ?5
                 OR instr(lower(coalesce(r.target_name,'')), lower(?5)) > 0
                 OR instr(lower(coalesce(r.description,'')), lower(?5)) > 0
                 OR instr(lower(coalesce(s.name,'')), lower(?5)) > 0
                 OR instr(lower(coalesce(f.name,'')), lower(?5)) > 0)
            ORDER BY r.task_id DESC"
        ))?;
        let mut rows = stmt.query(params![
            study_id,
            status.map(|s| s.to_string()),
            ended,
            i32::from(include_archived),
            search,
        ])?;
        let mut runs = vec![];
        while let Some(row) = rows.next()? {
            let run = read_run(&db, row)?;
            if !tags.is_empty() && !tags.iter().all(|t| run.tags.contains(t)) {
                continue;
            }
            runs.push(run);
        }
        Ok(runs.into_iter().skip(offset).take(limit).collect())
    }
    pub fn get_study_combine_run(&self, id: i64) -> Result<StudyCombineRunDetail> {
        let mut db = self
            .open_ro_if_exists()?
            .ok_or_else(|| FactorServiceError::NotFound(format!("combine run #{id}")))?;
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
            "{RUN_SELECT} WHERE t.status IN ('queued','running')
            AND r.task_id NOT IN (SELECT value FROM json_each(?1))
            ORDER BY CASE t.status WHEN 'running' THEN 0 ELSE 1 END,r.task_id ASC LIMIT 1"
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
            cancel_runs(tx, study_id, Some(run_id), None)?;
            let run = run_record(tx, run_id)?;
            if run.study_id != study_id {
                return Err(FactorServiceError::NotFound(format!(
                    "combine run #{run_id}"
                )));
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
            let Some(task) = TaskStore::get_task_in(tx, run_id)? else {
                return Err(FactorServiceError::NotFound(format!(
                    "combine run #{run_id}"
                )));
            };
            let stamp = now();
            if task.status == TaskStatus::Cancelling {
                if terminal {
                    TaskStore::transition_task_state_in(
                        tx,
                        run_id,
                        task.state_version,
                        TaskStatus::Cancelled,
                        &stamp,
                    )?;
                }
                return run_record(tx, run_id);
            }
            if matches!(
                task.status,
                TaskStatus::Queued | TaskStatus::Running | TaskStatus::Pausing
            ) {
                tx.execute(
                    "UPDATE study_combine_runs SET consecutive_failures=consecutive_failures+1,
                        log_text=log_text||?1||char(10)
                     WHERE task_id=?2",
                    params![error, run_id],
                )?;
                if terminal {
                    if task.status == TaskStatus::Queued {
                        tx.execute(
                            "UPDATE tasks SET status='failed', state_version=state_version+1,
                             finished_at=?1, updated_at=?1, error_message=?2
                             WHERE task_id=?3 AND status='queued'",
                            params![stamp, error, run_id],
                        )?;
                    } else {
                        TaskStore::transition_task_state_in(
                            tx,
                            run_id,
                            task.state_version,
                            TaskStatus::Failed,
                            &stamp,
                        )?;
                        tx.execute(
                            "UPDATE tasks SET error_message=?1, updated_at=?2 WHERE task_id=?3",
                            params![error, stamp, run_id],
                        )?;
                    }
                } else if task.status == TaskStatus::Queued {
                    tx.execute(
                        "UPDATE tasks SET status='running', state_version=state_version+1,
                         run_epoch=run_epoch+1, started_at=coalesce(started_at,?1),
                         error_message=?2, updated_at=?1
                         WHERE task_id=?3 AND status='queued'",
                        params![stamp, error, run_id],
                    )?;
                } else {
                    tx.execute(
                        "UPDATE tasks SET error_message=?1, updated_at=?2 WHERE task_id=?3",
                        params![error, stamp, run_id],
                    )?;
                }
            }
            run_record(tx, run_id)
        })
    }
}

fn generated_name(db: &Connection, run: &StudyCombineRunRecord) -> Result<String> {
    let prefix = run
        .combine_config
        .auto_name_base(run.input_factor_ids.len());
    let mut stmt = db.prepare("SELECT EXISTS(SELECT 1 FROM factors WHERE name=?1) OR EXISTS(SELECT 1 FROM study_combine_runs r INNER JOIN tasks t ON t.task_id=r.task_id WHERE r.target_name=?1 AND t.status IN ('running','queued','pausing','paused'))")?;
    for seq in 1.. {
        let name = format!("{prefix}{seq}");
        if !stmt.query_row([&name], |r| r.get::<_, bool>(0))? {
            return Ok(name);
        }
    }
    unreachable!()
}

impl FactorService {
    pub fn list_active_study_combine_runs(&self) -> Result<Vec<StudyCombineRunRecord>> {
        let Some(db) = self.open_ro_if_exists()? else {
            return Ok(Vec::new());
        };
        let mut stmt = db.prepare(&format!(
            "{RUN_SELECT} WHERE t.status IN ('queued','running','pausing','paused','cancelling')
            ORDER BY CASE t.status WHEN 'running' THEN 0 ELSE 1 END, r.task_id"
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
            let stamp = now();
            let task = TaskStore::get_task_in(tx, run_id)?
                .ok_or_else(|| FactorServiceError::NotFound(format!("combine run #{run_id}")))?;
            let has_shard_checkpoint: bool = tx
                .prepare_cached(
                    "SELECT 1 FROM task_checkpoints
                     WHERE task_id = ?1 AND json_extract(cursor_json, '$.shard_checkpoint') IS NOT NULL",
                )?
                .exists([run_id])?;
            if task.status == TaskStatus::Queued {
                if has_shard_checkpoint {
                    tx.execute(
                        "UPDATE tasks SET status='running', state_version=state_version+1,
                         run_epoch=run_epoch+1, started_at=coalesce(started_at,?1),
                         error_message=NULL, progress_unit='折',
                         updated_at=?1
                         WHERE task_id=?2 AND status='queued'",
                        params![stamp, run_id],
                    )?;
                } else {
                    tx.execute(
                        "UPDATE tasks SET status='running', state_version=state_version+1,
                         run_epoch=run_epoch+1, started_at=coalesce(started_at,?1),
                         error_message=NULL, progress_done=0, progress_total=0, progress_unit='折',
                         updated_at=?1
                         WHERE task_id=?2 AND status='queued'",
                        params![stamp, run_id],
                    )?;
                }
            } else if has_shard_checkpoint {
                tx.execute(
                    "UPDATE tasks SET error_message=NULL, progress_unit='折', updated_at=?1 WHERE task_id=?2",
                    params![stamp, run_id],
                )?;
            } else {
                tx.execute(
                    "UPDATE tasks SET error_message=NULL, progress_done=0, progress_total=0, progress_unit='折', updated_at=?1 WHERE task_id=?2",
                    params![stamp, run_id],
                )?;
            }
            run_record(tx, run_id)
        })
    }

    pub fn study_combine_inputs(
        &self,
        run: &StudyCombineRunRecord,
    ) -> Result<(StudyRecord, Vec<FactorRecord>)> {
        let execution = self.resolve_execution(run, false)?;
        Ok((execution.study, execution.factors))
    }

    pub fn combine_execution(&self, run: &StudyCombineRunRecord) -> Result<CombineExecution> {
        self.resolve_execution(run, true)
    }

    fn resolve_execution(
        &self,
        run: &StudyCombineRunRecord,
        persist: bool,
    ) -> Result<CombineExecution> {
        let (snapshot, dates) = self.combine_execution_dates(run)?;
        let mut db = self.initialized_reader()?;
        let tx = db.transaction()?;
        let study = load_study(&tx, Some(run.study_id))?;
        let inputs = Inputs {
            study: &study,
            ids: &run.input_factor_ids,
            config: &run.combine_config,
            dates: dates.as_deref(),
        };
        let mut plan = inputs.restore(&tx, run)?;
        let history =
            feature::nested_history(&tx, &study, &run.input_factor_ids, &run.combine_config)?;
        let factors = run
            .input_factor_ids
            .iter()
            .map(|&id| record(&tx, study.id, id))
            .collect::<Result<_>>()?;
        let (reuse, needs_plan, epoch): (Option<i64>, bool, i64) = tx.query_row(
            "SELECT reuse_factor_id,json_type(training_plan_json,'$.key_version') IS NULL
                    OR json_type(training_plan_json,'$.folds')='null',run_epoch
             FROM study_combine_runs JOIN tasks USING(task_id) WHERE task_id=?",
            [run.id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        if let Some(id) = reuse {
            Self::require_combine_inputs_in(&tx, id)?;
        }
        drop(tx);
        drop(db);
        if persist {
            let revision =
                self.feature_revision(&plan, history, snapshot.as_deref(), dates.as_deref())?;
            if !needs_plan && plan.cne5_observation_digest != revision {
                return Err(Conflict(format!(
                    "feature_neutralize: CNE5 observations changed for snapshot {snapshot:?}"
                )));
            }
            plan.cne5_observation_digest = revision;
        }
        let reuse = if persist && needs_plan {
            let raw = serde_json::to_string(&plan)?;
            self.write_tx(|tx| {
                let reuse = inputs.reserve(tx, &plan, run.target_name.as_deref(), Some(run.id))?;
                if tx.execute("UPDATE study_combine_runs SET training_plan_json=?1,reuse_factor_id=?2 WHERE task_id=?3
                    AND EXISTS(SELECT 1 FROM tasks WHERE task_id=?3 AND run_epoch=?4 AND status='running')
                    AND (json_type(training_plan_json,'$.key_version') IS NULL OR json_type(training_plan_json,'$.folds')='null')",
                    params![raw, reuse, run.id, epoch])? != 1 {
                    return Err(FactorServiceError::Interrupted("combine task state changed".into()));
                }
                Ok(reuse)
            })?
        } else {
            reuse
        };
        Ok(CombineExecution {
            study,
            factors,
            slices: plan.slices().to_vec(),
            reuse,
        })
    }

    pub fn study_combine_extra_inputs(
        &self,
        run: &StudyCombineRunRecord,
    ) -> Result<Vec<FactorRecord>> {
        let Some(ids) = run.combine_config.extra_factor_ids.as_deref() else {
            return Ok(Vec::new());
        };
        let mut db = self.initialized_reader()?;
        let tx = db.transaction()?;
        let study = load_study(&tx, Some(run.study_id))?;
        ids.iter().map(|&id| record(&tx, study.id, id)).collect()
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
                "UPDATE study_combine_runs SET log_text=log_text||?1
                 WHERE task_id=?2
                   AND EXISTS(SELECT 1 FROM tasks t WHERE t.task_id=?2 AND t.status='running')",
                params![line, run_id],
            )?;
            // Log-only notifications (waiting for a worker, reconnecting)
            // carry no fold counts. Keep the checkpoint's progress and stage.
            if changed == 1 && (total > 0 || done > 0) {
                let next_stage = if total > 0 && done >= total {
                    Some("评估")
                } else if done > 0 || line.contains("滚动训练") {
                    Some("训练")
                } else if total > 0 {
                    Some("样本准备")
                } else {
                    None
                };
                if let Some(stage) = next_stage {
                    tx.execute(
                        "UPDATE tasks SET progress_done=?1, progress_total=?2, progress_unit='折',
                         stage=?3, updated_at=?4
                         WHERE task_id=?5 AND status='running'",
                        params![done as i64, total as i64, stage, &stamp, run_id],
                    )?;
                } else {
                    tx.execute(
                        "UPDATE tasks SET progress_done=?1, progress_total=?2, progress_unit='折',
                         updated_at=?3
                         WHERE task_id=?4 AND status='running'",
                        params![done as i64, total as i64, &stamp, run_id],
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
        self.complete_study_combine_run_with_extra(
            run_id,
            report,
            input_factors,
            &[],
            model_blob_sha256,
            stop,
        )
    }

    pub fn complete_study_combine_run_with_extra(
        &self,
        run_id: i64,
        report: &CombineReport,
        input_factors: &[LgbmInputFactorSnapshot],
        extra_factors: &[LgbmInputFactorSnapshot],
        model_blob_sha256: &str,
        stop: Option<&AtomicBool>,
    ) -> Result<Option<StudyCombineRunRecord>> {
        self.complete_study_combine_run_with_cne5(
            run_id,
            report,
            input_factors,
            extra_factors,
            model_blob_sha256,
            None,
            stop,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the optional diagnostic and both feature lists belong to the same model commit"
    )]
    pub fn complete_study_combine_run_with_cne5(
        &self,
        run_id: i64,
        report: &CombineReport,
        input_factors: &[LgbmInputFactorSnapshot],
        extra_factors: &[LgbmInputFactorSnapshot],
        model_blob_sha256: &str,
        cne5: Option<&Cne5Archive>,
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
            let (raw, reuse): (String, Option<i64>) = tx.query_row(
                "SELECT training_plan_json,reuse_factor_id FROM study_combine_runs WHERE task_id=?",
                [run_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            let plan: FrozenPlan = serde_json::from_str(&raw)?;
            plan.check_feature(&run.combine_config)?;
            plan.check_report(&report.folds)?;
            if !input_factors.iter().map(|f| f.id).eq(run
                .input_factor_ids
                .iter()
                .copied()
                .map(Some))
                || !extra_factors
                    .iter()
                    .map(|f| f.id)
                    .eq(plan::extra_ids_in_feature_order(
                        &run.input_factor_ids,
                        &run.combine_config,
                    )?
                    .into_iter()
                    .map(Some))
                || report.combine_config.canonical_dedup_key()?
                    != run.combine_config.canonical_dedup_key()?
            {
                return Err(Conflict("训练结果与冻结的输入列或配置不一致".into()));
            }
            // The worker hashes the kernel request, which cannot see the
            // future selection policy. Bind the report to its logical model.
            let hash = if let Some(id) = reuse {
                record(tx, study.id, id)?.expr_hash
            } else {
                let snapshot: Option<String> = tx
                    .query_row(
                        "SELECT snapshot_ref FROM task_checkpoints WHERE task_id=?",
                        [run_id],
                        |row| row.get(0),
                    )
                    .optional()?
                    .flatten();
                plan.model_hash(snapshot.as_deref().unwrap_or_default())?
            };
            let name = match &run.target_name {
                Some(name) => name.clone(),
                None => generated_name(tx, &run)?,
            };
            let mut parent_ids = run.input_factor_ids.clone();
            if let Some(extra_ids) = run.combine_config.extra_factor_ids.as_deref() {
                parent_ids.extend_from_slice(extra_ids);
            }
            parent_ids.sort_unstable();
            parent_ids.dedup();
            let (factor, _) = register(
                tx,
                run.study_id,
                CreateLgbmFactorInput {
                    name: Some(&name),
                    description: run.description.as_deref(),
                    base_factor_id: run.base_factor_id,
                    factor_set_id: run.factor_set_id,
                    parent_ids: &parent_ids,
                    train_min_list_days: study.min_list_days,
                    input_factors,
                    extra_factors,
                    model_blob_sha256,
                    report,
                },
                Some(&plan),
                Some(&hash),
            )?;
            Self::finish_combine_in(tx, &run, factor.id, report.folds.len() as i64, cne5, stop)
        })
    }

    pub fn complete_combine_reevaluation(
        &self,
        run_id: i64,
        id: i64,
        eval: &qsuite_factor_types::eval::FactorEvalReport,
        cne5: Option<&Cne5Archive>,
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
            let bound = tx
                .prepare_cached(
                    "SELECT 1 FROM study_combine_runs WHERE task_id=? AND reuse_factor_id=?",
                )?
                .exists(params![run.id, id])?;
            if study.current_segment_seq != run.segment_seq || !bound {
                return Err(Conflict(
                    "combination segment or reuse target changed".into(),
                ));
            }
            let factor = record(tx, study.id, id)?;
            if reusable_combine(
                tx,
                &study,
                &factor.expr_hash,
                factor.kind,
                eval.config.fee_bps,
            )? != Some((id, true))
            {
                return Err(Conflict("combination reuse target changed".into()));
            }
            eval::archive_eval(tx, &study, run.segment_seq, &factor, eval)?;
            let folds = tx.query_row(
                "SELECT json_array_length(folds_json) FROM factor_combine_specs WHERE factor_id=?",
                [id],
                |r| r.get(0),
            )?;
            Self::finish_combine_in(tx, &run, id, folds, cne5, stop)
        })
    }

    fn finish_combine_in(
        tx: &Transaction<'_>,
        run: &StudyCombineRunRecord,
        factor_id: i64,
        folds: i64,
        cne5: Option<&Cne5Archive>,
        stop: Option<&AtomicBool>,
    ) -> Result<Option<StudyCombineRunRecord>> {
        if let Some(input) = cne5 {
            if input.study_id != run.study_id || input.segment_seq != run.segment_seq {
                return Err(Conflict(
                    "CNE5 diagnostic does not match combination segment".into(),
                ));
            }
            Self::archive_factor_cne5_in(tx, factor_id, input)?;
        }
        let run_id = run.id;
        let stamp = now();
        let task = TaskStore::get_task_in(tx, run_id)?
            .ok_or_else(|| FactorServiceError::NotFound(format!("combine run #{run_id}")))?;
        tx.execute(
                "UPDATE study_combine_runs SET result_factor_id=?1, consecutive_failures=0 WHERE task_id=?2",
                params![factor_id, run_id],
            )?;
        TaskStore::transition_task_state_in(
            tx,
            run_id,
            task.state_version,
            TaskStatus::Completed,
            &stamp,
        )?;
        tx.execute(
                "UPDATE tasks
                 SET stage='归档', progress_done=?1, progress_total=?1, progress_unit='折', error_message=NULL, updated_at=?2
                 WHERE task_id=?3",
                params![folds, &stamp, run_id],
            )?;
        tx.execute(
                "UPDATE task_checkpoints
                 SET cursor_json = json_remove(cursor_json, '$.shard_checkpoint'), updated_at = ?1
                 WHERE task_id = ?2 AND json_extract(cursor_json, '$.shard_checkpoint') IS NOT NULL",
                params![&stamp, run_id],
            )?;
        let saved = run_record(tx, run_id)?;
        if stop.is_some_and(|s| s.load(Ordering::Acquire)) {
            return Err(FactorServiceError::Interrupted(
                "combination interrupted".into(),
            ));
        }
        Ok(Some(saved))
    }

    pub fn study_single_factor_benchmark(
        &self,
        study_id: i64,
        segment_seq: Option<i32>,
    ) -> Result<Option<SingleFactorBenchmark>> {
        let mut db = self
            .open_ro_if_exists()?
            .ok_or_else(|| FactorServiceError::StudyNotFound(study_id.to_string()))?;
        let tx = db.transaction()?;
        let study = load_study(&tx, Some(study_id))?;
        let seq = segment_seq.unwrap_or(study.current_segment_seq);
        eval::check_seq(&study, seq)?;
        let fee_bps = qsuite_factor_types::eval::normalize_fee_bps(study.fee_bps);
        Ok(tx
            .query_row(
                "SELECT f.id,f.name,e.ir,e.fitness,e.rank_ic_ir,e.ann_excess_return
 FROM study_factors sf JOIN factors f ON f.id=sf.factor_id
 JOIN study_segment_evals a ON a.study_id=sf.study_id AND a.factor_id=f.id
 JOIN factor_evals e ON e.id=a.eval_id
 WHERE sf.study_id=?1 AND a.segment_seq=?2 AND sf.status IN ('evaluated','accepted') AND f.kind='expr'
   AND COALESCE(e.fee_bps, 0.0)=?3
 ORDER BY e.ir DESC NULLS LAST,e.fitness DESC NULLS LAST,f.id ASC LIMIT 1",
                params![study_id, seq, fee_bps],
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
            .ok_or_else(|| FactorServiceError::StudyNotFound(study_id.to_string()))?;
        let db = conn.transaction()?;
        let study = load_study(&db, Some(study_id))?;
        eval::check_seq(&study, segment_seq)?;
        let fee_bps = qsuite_factor_types::eval::normalize_fee_bps(study.fee_bps);
        let ids = db
            .prepare(
                "SELECT f.id FROM study_factors sf JOIN factors f ON f.id=sf.factor_id
             WHERE sf.study_id=?1 AND sf.status='accepted' AND f.kind IN ('lgbm','linear')
             AND NOT EXISTS(
                SELECT 1 FROM study_segment_evals sse
                JOIN factor_evals fe ON fe.id=sse.eval_id
                WHERE sse.study_id=?1 AND sse.factor_id=f.id AND sse.segment_seq=?2
                  AND COALESCE(fe.fee_bps, 0.0)=?3
             ) ORDER BY f.id",
            )?
            .query_map(params![study_id, segment_seq, fee_bps], |r| r.get(0))?
            .collect::<rusqlite::Result<Vec<i64>>>()?;
        let models = ids
            .into_iter()
            .map(|id| Ok((record(&db, study_id, id)?, load_spec(&db, study_id, id)?)))
            .collect::<Result<Vec<_>>>()?;
        Ok((study, models))
    }

    pub fn pending_gru_evaluations(
        &self,
        study_id: i64,
        segment_seq: i32,
    ) -> Result<(StudyRecord, Vec<(FactorRecord, FactorGruSpec)>)> {
        let conn = self
            .open_ro_if_exists()?
            .ok_or_else(|| FactorServiceError::StudyNotFound(study_id.to_string()))?;
        let db = conn.unchecked_transaction()?;
        let study = load_study(&db, Some(study_id))?;
        eval::check_seq(&study, segment_seq)?;
        let fee_bps = qsuite_factor_types::eval::normalize_fee_bps(study.fee_bps);
        let ids = db
            .prepare(
                "SELECT f.id FROM study_factors sf
                 JOIN factors f ON f.id = sf.factor_id
                 JOIN factor_gru_specs g ON g.factor_id = f.id
                 WHERE sf.study_id=?1 AND sf.status='accepted'
                   AND f.kind='gru'
                   AND NOT EXISTS(
                       SELECT 1 FROM study_segment_evals sse
                       JOIN factor_evals fe ON fe.id = sse.eval_id
                       WHERE sse.study_id=?1 AND sse.factor_id=f.id AND sse.segment_seq=?2
                         AND COALESCE(fe.fee_bps, 0.0)=?3
                   ) ORDER BY f.id",
            )?
            .query_map(params![study_id, segment_seq, fee_bps], |r| r.get(0))?
            .collect::<rusqlite::Result<Vec<i64>>>()?;
        let models = ids
            .into_iter()
            .map(|id| Ok((record(&db, study_id, id)?, gru::load_spec(&db, id)?)))
            .collect::<Result<Vec<_>>>()?;
        Ok((study, models))
    }

    pub fn get_segment_eval_task(&self, task_id: i64) -> Result<SegmentEvalTaskRecord> {
        let conn = self
            .open_ro_if_exists()?
            .ok_or_else(|| FactorServiceError::NotFound(format!("segment eval task #{task_id}")))?;
        let mut stmt = conn.prepare(
            "SELECT se.task_id, se.study_id, se.segment_seq, se.after_combine_task_id,
                    se.factor_ids_json, se.consecutive_failures,
                    t.status, t.error_message, t.created_at, t.updated_at
             FROM study_segment_eval_tasks se
             INNER JOIN tasks t ON t.task_id = se.task_id
             WHERE se.task_id = ?1",
        )?;
        stmt.query_row([task_id], |r| {
            let raw_ids: String = r.get(4)?;
            let factor_ids: Vec<i64> = serde_json::from_str(&raw_ids).map_err(|e| {
                rusqlite::Error::FromSqlConversionFailure(
                    4,
                    rusqlite::types::Type::Text,
                    Box::new(e),
                )
            })?;
            Ok(SegmentEvalTaskRecord {
                task_id: r.get(0)?,
                study_id: r.get(1)?,
                segment_seq: r.get(2)?,
                after_combine_task_id: r.get(3)?,
                factor_ids,
                consecutive_failures: r.get(5)?,
                status: r.get(6)?,
                error_message: r.get(7)?,
                created_at: r.get(8)?,
                updated_at: r.get(9)?,
            })
        })
        .optional()?
        .ok_or_else(|| FactorServiceError::NotFound(format!("segment eval task #{task_id}")))
    }

    pub fn record_segment_eval_failure(&self, task_id: i64, error: &str) -> Result<usize> {
        self.write_tx(|tx| {
            let stamp = now();
            let count: usize = tx.query_row(
                "UPDATE study_segment_eval_tasks
                 SET consecutive_failures = consecutive_failures + 1
                 WHERE task_id = ?1
                 RETURNING consecutive_failures",
                [task_id],
                |r| r.get(0),
            )?;
            tx.execute(
                "UPDATE tasks SET error_message=?1, updated_at=?2 WHERE task_id=?3",
                params![error, stamp, task_id],
            )?;
            Ok(count)
        })
    }

    pub fn enqueue_study_segment_eval(
        &self,
        study_id: i64,
        segment_seq: i32,
    ) -> Result<Option<i64>> {
        self.write_tx(|tx| enqueue_segment_eval_in(tx, study_id, segment_seq))
    }

    pub fn enqueue_study_segment_eval_in(
        tx: &Transaction<'_>,
        study_id: i64,
        segment_seq: i32,
    ) -> Result<Option<i64>> {
        enqueue_segment_eval_in(tx, study_id, segment_seq)
    }

    pub fn pending_accepted_single_factors(
        &self,
        study_id: i64,
        segment_seq: i32,
    ) -> Result<Vec<FactorRecord>> {
        let conn = self
            .open_ro_if_exists()?
            .ok_or_else(|| FactorServiceError::StudyNotFound(study_id.to_string()))?;
        let db = conn.unchecked_transaction()?;
        let study = load_study(&db, Some(study_id))?;
        eval::check_seq(&study, segment_seq)?;
        let has_eval_tasks = db
            .prepare_cached(
                "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='factor_eval_tasks'",
            )?
            .exists([])?;
        let active_guard = if has_eval_tasks {
            "AND NOT EXISTS (
                SELECT 1 FROM factor_eval_tasks fe
                INNER JOIN tasks tk ON tk.task_id = fe.task_id
                WHERE fe.study_id = ?1 AND fe.segment_seq = ?2 AND fe.factor_id = f.id
                  AND tk.status IN ('queued','running','pausing','paused','cancelling')
            )"
        } else {
            ""
        };
        let fee_bps = qsuite_factor_types::eval::normalize_fee_bps(study.fee_bps);
        let sql = format!(
            "SELECT f.id
             FROM study_factors sf
             JOIN factors f ON f.id = sf.factor_id
             WHERE sf.study_id = ?1
               AND sf.status = 'accepted'
               AND f.kind = 'expr'
               AND NOT EXISTS (
                   SELECT 1 FROM study_segment_evals sse
                   JOIN factor_evals fe ON fe.id = sse.eval_id
                   WHERE sse.study_id = ?1 AND sse.factor_id = f.id AND sse.segment_seq = ?2
                     AND COALESCE(fe.fee_bps, 0.0) = ?3
               )
               {active_guard}
             ORDER BY f.id"
        );
        let ids: Vec<i64> = db
            .prepare(&sql)?
            .query_map(params![study_id, segment_seq, fee_bps], |r| r.get(0))?
            .collect::<rusqlite::Result<Vec<i64>>>()?;
        ids.into_iter()
            .map(|id| record(&db, study_id, id))
            .collect()
    }
}

pub(crate) fn enqueue_segment_eval_in(
    tx: &Transaction<'_>,
    study_id: i64,
    segment_seq: i32,
) -> Result<Option<i64>> {
    let study = load_study(tx, Some(study_id))?;
    study::require_writable_segment(&study, segment_seq)?;
    let existing: Option<i64> = tx
        .query_row(
            "SELECT se.task_id FROM study_segment_eval_tasks se
             INNER JOIN tasks t ON t.task_id = se.task_id
             WHERE se.study_id = ?1 AND se.segment_seq = ?2
               AND t.status IN ('queued','running','pausing','paused','cancelling')
             LIMIT 1",
            params![study_id, segment_seq],
            |r| r.get(0),
        )
        .optional()?;
    if existing.is_some() {
        return Ok(existing);
    }
    let fee_bps = qsuite_factor_types::eval::normalize_fee_bps(study.fee_bps);
    let factor_ids: Vec<i64> = tx
        .prepare(
            "SELECT f.id FROM study_factors sf
             JOIN factors f ON f.id = sf.factor_id
             WHERE sf.study_id = ?1
               AND sf.status = 'accepted'
               AND f.kind IN ('lgbm', 'linear', 'gru')
               AND NOT EXISTS(
                   SELECT 1 FROM study_segment_evals sse
                   JOIN factor_evals fe ON fe.id = sse.eval_id
                   WHERE sse.study_id = ?1 AND sse.factor_id = f.id AND sse.segment_seq = ?2
                     AND COALESCE(fe.fee_bps, 0.0) = ?3
               )
             ORDER BY f.id",
        )?
        .query_map(params![study_id, segment_seq, fee_bps], |r| r.get(0))?
        .collect::<rusqlite::Result<Vec<i64>>>()?;
    if factor_ids.is_empty() {
        return Ok(None);
    }
    for &id in &factor_ids {
        FactorService::require_combine_inputs_in(tx, id)?;
    }
    let after_combine_task_id: i64 = tx.query_row(
        "SELECT coalesce(max(task_id), 0) FROM study_combine_runs WHERE study_id = ?1",
        [study_id],
        |r| r.get(0),
    )?;
    let stamp = now();
    let task_id = TaskStore::create_task_in(
        tx,
        TaskKind::SegmentEval,
        &format!("样本段 #{segment_seq} 组合模型补评"),
        Some(study_id),
        TaskPriority::Normal,
        None,
        &stamp,
    )?;
    tx.execute(
        "UPDATE tasks SET stage='样本段补评', progress_total=?1, progress_unit='模型', updated_at=?2
         WHERE task_id=?3",
        params![factor_ids.len() as i64, stamp, task_id],
    )?;
    tx.execute(
        "INSERT INTO study_segment_eval_tasks(
            task_id, study_id, segment_seq, after_combine_task_id, factor_ids_json, consecutive_failures
         ) VALUES(?1, ?2, ?3, ?4, ?5, 0)",
        params![
            task_id,
            study_id,
            segment_seq,
            after_combine_task_id,
            serde_json::to_string(&factor_ids)?
        ],
    )?;
    Ok(Some(task_id))
}
