use super::*;
use qsuite_factor_types::FactorSourceSpec;
use std::collections::{BTreeMap, HashMap};

impl FactorService {
    /// The caller resolves the visible risk snapshot before opening the
    /// SQLite transaction. This binding only lives on the request's handle.
    pub fn with_cne5_window(mut self, window: Cne5Window) -> Self {
        self.cne5_window = Some(window);
        self
    }
}

pub(in crate::store) fn validate(
    study: &StudyRecord,
    filter: &Cne5Filter,
    sort: bool,
) -> Result<()> {
    filter.validate(sort).map_err(|e| InvalidInput(e.into()))?;
    if (sort || !filter.is_empty())
        && (study.market != "cn_a"
            || !matches!(
                study.universe.parse::<UniverseSpec>(),
                Ok(UniverseSpec::AllStock | UniverseSpec::Index(_))
            ))
    {
        return Err(InvalidInput("CNE5 requires a cn_a stock study".into()));
    }
    Ok(())
}

pub(in crate::store) fn load(
    db: &Connection,
    study: &StudyRecord,
    seq: i32,
    kind: Cne5ReturnKind,
    window: Option<&Cne5Window>,
    ids: &[i64],
) -> Result<HashMap<i64, Cne5Metrics>> {
    let w = window
        .filter(|w| w.study_id == study.id && w.segment == seq && w.ret_kind == kind)
        .ok_or_else(|| FactorServiceError::Conflict("missing or mismatched CNE5 window".into()))?;
    eval::check_end(study, seq, &w.end.to_string())?;
    let prefix = window_prefix(study, seq)?;
    let holdout = study.phase_segment_seq(PhaseKind::HoldoutAudit) == Some(seq);
    let mut found = HashMap::with_capacity(ids.len());
    let mut stmt = db.prepare_cached(
        "SELECT f.id,f.kind,f.expr_hash,f.expr_toml,d.window_hash,
                d.r2_total_mean,d.r2_style_mean,d.pure_rank_ic_ann_ir_5d,d.ic_retention_5d
         FROM factors f JOIN factor_cne5_evals d INDEXED BY idx_factor_cne5_spec_factor
           ON d.factor_id=f.id
         WHERE d.cne5_spec_hash=?1 AND d.cne5_spec_version=?2
           AND d.factor_id IN (SELECT value FROM json_each(?3))",
    )?;
    // IDs come exclusively from the study-scoped selection in this same
    // transaction. Keep the expression fast path free of per-ID SQL queries.
    for chunk in ids.chunks(500) {
        let mut rows = stmt.query(params![
            w.spec_hash,
            SPEC_VERSION,
            serde_json::to_string(chunk)?
        ])?;
        let mut previous = None;
        let mut expected = String::new();
        while let Some(r) = rows.next()? {
            let id: i64 = r.get(0)?;
            if previous != Some(id) {
                previous = Some(id);
                expected = if !holdout && r.get_ref(1)?.as_str().is_ok_and(|s| s == "expr") {
                    let source = FactorSourceSpec::Expr {
                        factor_id: id,
                        expr_toml: r.get(3)?,
                    };
                    hash_source(&prefix, None, &r.get::<_, String>(2)?, &source)?
                } else {
                    load_inputs(db, study, seq, id, Some(w.end))?.window_hash
                };
            }
            if r.get_ref(4)?.as_str().is_ok_and(|s| s == expected) {
                let metric = |i: usize| -> rusqlite::Result<Option<f64>> {
                    Ok(r.get::<_, Option<f64>>(i)?.filter(|x| x.is_finite()))
                };
                found.insert(
                    id,
                    Cne5Metrics {
                        r2_total_mean: metric(5)?,
                        r2_style_mean: metric(6)?,
                        pure_rank_ic_ann_ir_5d: metric(7)?,
                        ic_retention_5d: metric(8)?,
                    },
                );
            }
        }
    }
    if found.len() != ids.len() {
        let mut missing: Vec<_> = ids
            .iter()
            .copied()
            .filter(|id| !found.contains_key(id))
            .collect();
        missing.sort_unstable();
        let missing_count = missing.len();
        missing.truncate(100);
        if study.status != StudyStatus::Active {
            return Err(FactorServiceError::Conflict(format!(
                "read-only study lacks {missing_count} CNE5 diagnostics"
            )));
        }
        return Err(FactorServiceError::Cne5Pending(Cne5Pending {
            study_id: study.id,
            segment: seq,
            ret_kind: kind,
            factor_ids: missing,
            missing_count,
        }));
    }
    Ok(found)
}

pub(in crate::store) fn screen_set(
    db: &Connection,
    study: &StudyRecord,
    spec: &FactorSetFilterSpec,
    window: Option<&Cne5Window>,
    items: &mut Vec<FactorSetItemSummary>,
    explicit: bool,
) -> Result<Option<Cne5Selection>> {
    if !spec.uses_cne5() {
        return Ok(None);
    }
    let kind = spec.cne5.effective_ret_kind();
    let ids: Vec<_> = items.iter().map(|i| i.factor_id).collect();
    let mut metrics = load(db, study, study.current_segment_seq, kind, window, &ids)?;
    let included: BTreeSet<_> = spec.include_ids.iter().copied().collect();
    let mut invalid = 0;
    let mut members = BTreeMap::new();
    for item in items.iter_mut() {
        item.cne5 = metrics.remove(&item.factor_id);
        let sortable = spec.cne5_sortable(item);
        let mandatory = included.contains(&item.factor_id);
        if !sortable || (!mandatory && !spec.cne5.available(item.cne5.as_ref(), false)) {
            invalid += 1;
        }
        if sortable && (mandatory || spec.cne5.matches(item.cne5.as_ref(), false)) {
            if let Some(m) = item.cne5 {
                members.insert(item.factor_id, m);
            }
        } else if explicit {
            return Err(InvalidInput(format!(
                "factor_ids member #{} violates CNE5 screening",
                item.factor_id
            )));
        }
    }
    items.retain(|item| members.contains_key(&item.factor_id));
    Ok(Some(Cne5Selection::new(kind, ids.len(), invalid, members)))
}

pub(in crate::store) fn selected_json(
    selection: &Cne5Selection,
    ids: impl Iterator<Item = i64>,
) -> Result<String> {
    let mut members = BTreeMap::new();
    for id in ids {
        let metrics = selection.members.get(&id).ok_or_else(|| {
            FactorServiceError::Conflict(format!("missing CNE5 selection for factor #{id}"))
        })?;
        members.insert(id, *metrics);
    }
    let c = selection.coverage;
    Ok(serde_json::to_string(&Cne5Selection::new(
        c.ret_kind,
        c.candidate_count,
        c.invalid_count,
        members,
    ))?)
}
