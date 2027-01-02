//! A rolling build pins its fixed parent's version before the task becomes visible.
use super::*;

pub(in crate::store) fn snapshot_version(db: &Connection, id: i64) -> Result<Option<i64>> {
    Ok(db
        .prepare_cached("SELECT MAX(version) FROM study_factor_set_arena_versions WHERE set_id=?")?
        .query_row([id], |r| r.get(0))?)
}

pub(in crate::store) fn snapshot_members(
    db: &Connection,
    id: i64,
    version: i64,
) -> Result<Vec<ArenaSnapshotMember>> {
    let mut stmt = db.prepare_cached(
        "SELECT m.factor_id, m.discovery_end_date, m.expr_hash, f.expr_hash
         FROM study_factor_set_arena_members m LEFT JOIN factors f ON f.id=m.factor_id AND f.kind='expr'
         WHERE m.set_id=? AND m.version=? ORDER BY m.factor_id",
    )?;
    let mut rows = stmt.query(params![id, version])?;
    let mut members = Vec::new();
    while let Some(r) = rows.next()? {
        let member = ArenaSnapshotMember {
            factor_id: r.get(0)?,
            discovery_end_date: r.get(1)?,
            expr_hash: r.get(2)?,
        };
        if r.get::<_, Option<String>>(3)?.as_ref() != Some(&member.expr_hash) {
            return Err(Conflict(format!(
                "snapshot #{id} v{version} factor #{} is missing or changed",
                member.factor_id
            )));
        }
        members.push(member);
    }
    if members.is_empty() {
        return Err(Conflict(format!(
            "missing members for snapshot #{id} v{version}"
        )));
    }
    Ok(members)
}

fn require_rolling_market(study: &StudyRecord) -> Result<()> {
    if study.market != "cn_a" {
        return Err(InvalidInput(format!(
            "rolling from arena snapshots requires cn_a, got {}; fixed import is supported",
            study.market
        )));
    }
    Ok(())
}

fn validate_includes(
    spec: &FactorSetFilterSpec,
    id: i64,
    version: i64,
    members: &[ArenaSnapshotMember],
) -> Result<()> {
    if let Some(fid) = spec
        .include_ids
        .iter()
        .find(|&&fid| members.binary_search_by_key(&fid, |m| m.factor_id).is_err())
    {
        return Err(InvalidInput(format!(
            "include_ids factor #{fid} is not in snapshot #{id} v{version}"
        )));
    }
    Ok(())
}

pub(super) fn bind_parent(
    db: &Connection,
    study: &StudyRecord,
    spec: &mut FactorSetFilterSpec,
) -> Result<()> {
    if spec.parent_snapshot_version.is_some() {
        return Err(InvalidInput(
            "parent_snapshot_version is assigned by the server".into(),
        ));
    }
    if !spec.is_rolling() {
        return Ok(());
    }
    if let Some(id) = spec.parent_set_id
        && let Some(version) = snapshot_version(db, id)?
    {
        validate_link(db, study.id, Some(id))?;
        require_rolling_market(study)?;
        if spec.is_point_in_time() {
            return Err(InvalidInput(
                "rolling snapshot cannot specify eval_start or eval_end".into(),
            ));
        }
        let members = snapshot_members(db, id, version)?;
        validate_includes(spec, id, version, &members)?;
        spec.parent_snapshot_version = Some(version);
        if let Some(rule) = spec.rolling.as_mut() {
            rule.watermark_mode
                .get_or_insert(RollingWatermarkMode::SliceEnd);
        }
    }
    // An exclusion must not grow when its source is re-imported.
    let mut expanded = false;
    for id in std::mem::take(&mut spec.exclude_set_ids) {
        if let Some(version) = snapshot_version(db, id)? {
            validate_link(db, study.id, Some(id))?;
            spec.exclude_ids.extend(
                snapshot_members(db, id, version)?
                    .into_iter()
                    .map(|m| m.factor_id),
            );
            expanded = true;
        } else {
            spec.exclude_set_ids.push(id);
        }
    }
    if expanded {
        spec.exclude_ids.sort_unstable();
        spec.exclude_ids.dedup();
    }
    Ok(())
}

pub(super) fn guard_delete(db: &Connection, study: i64, id: i64) -> Result<()> {
    let linked = db
        .prepare_cached(
            "SELECT 1 FROM study_factor_sets p WHERE p.id=?1 AND p.study_id=?2 AND (
           (EXISTS (SELECT 1 FROM study_factor_set_arena_versions WHERE set_id=p.id)
            AND EXISTS (SELECT 1 FROM study_factor_sets WHERE parent_set_id=p.id))
           OR (json_type(p.spec_json,'$.parent_snapshot_version')='integer'
            AND EXISTS (SELECT 1 FROM factor_gru_specs WHERE factor_set_id=p.id)))",
        )?
        .exists(params![id, study])?;
    if linked {
        return Err(Conflict(format!(
            "factor set #{id} has snapshot dependents; archive it instead"
        )));
    }
    Ok(())
}

pub(super) fn rebuild_snapshot_children_in(
    tx: &Transaction<'_>,
    study: &StudyRecord,
    set_id: i64,
    version: i64,
    rebuild_set_ids: &[i64],
    submitted_by: Option<&str>,
    preview_members: Option<&[ArenaSnapshotMember]>,
) -> Result<Vec<StudyFactorSetDetail>> {
    require_rolling_market(study)?;
    let mut created = Vec::new();
    for &id in rebuild_set_ids {
        let (name, raw, description, tags): (String, String, Option<String>, String) = tx
            .query_row(
                "SELECT name,spec_json,description,tags_json FROM study_factor_sets
             WHERE id=? AND parent_set_id=? AND study_id=? AND archived_at IS NULL",
                params![id, set_id, study.id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()?
            .ok_or_else(|| {
                InvalidInput(format!("rebuild_set_ids #{id} is not a child of #{set_id}"))
            })?;
        let mut spec: FactorSetFilterSpec = serde_json::from_str(&raw)?;
        if !spec.is_rolling()
            || spec.parent_set_id != Some(set_id)
            || spec.parent_snapshot_version.take().is_none()
        {
            return Err(InvalidInput(format!(
                "rebuild_set_ids #{id} requires a snapshot rolling set"
            )));
        }
        let suffix = format!(" · #{id} v{version}");
        let prefix: String = name
            .chars()
            .take(80usize.saturating_sub(suffix.chars().count()))
            .collect();
        let name = check_name(tx, study.id, &format!("{prefix}{suffix}"), 0)?;
        if let Some(members) = preview_members {
            validate_includes(&spec, set_id, version, members)?;
        } else {
            let input = CreateStudyFactorSetInput {
                name,
                spec,
                description,
                tags: serde_json::from_str(&tags)?,
                source_kind: FactorSetSourceKind::Derived,
                source_model_id: None,
                factor_ids: None,
            };
            created.push(FactorService::create_set_in(
                tx,
                study.clone(),
                &input,
                submitted_by,
                None,
            )?);
        }
    }
    Ok(created)
}

// Both building and publication use this query. Detached models supply the
// pinned rows themselves, even after deletion of the original sets.
struct Candidate {
    id: i64,
    expression: Option<String>,
    date: TradeDate,
    groups: Vec<FieldGroup>,
}

fn eligible(
    db: &Connection,
    study: &StudyRecord,
    spec: &FactorSetFilterSpec,
    frozen: Option<&CombineRollingPlan>,
    selected: Option<&BTreeSet<i64>>,
) -> Result<Vec<Candidate>> {
    let version = spec
        .parent_snapshot_version
        .ok_or_else(|| Conflict("missing parent snapshot version".into()))?;
    let (source, metadata) = if let Some(plan) = frozen {
        let members = plan
            .parent_snapshot
            .as_deref()
            .filter(|m| !m.is_empty())
            .ok_or_else(|| Conflict("missing snapshot in training plan".into()))?;
        ("SELECT json_extract(value,'$.factor_id') factor_id,json_extract(value,'$.expr_hash') expr_hash,
            json_extract(value,'$.discovery_end_date') discovery_end_date FROM json_each(?1)",
         serde_json::to_string(members)?)
    } else {
        let parent = spec
            .parent_set_id
            .ok_or_else(|| Conflict("missing snapshot parent".into()))?;
        ("SELECT m.factor_id, m.expr_hash,m.discovery_end_date FROM study_factor_set_arena_members m
          JOIN study_factor_sets s ON s.id=m.set_id AND s.study_id=?3
          WHERE m.set_id=?1 AND m.version=?2",parent.to_string())
    };
    let sql = format!(
        "WITH m AS ({source})
        SELECT m.factor_id,m.expr_hash=f.expr_hash AND f.market=?4 AND f.kind='expr',
         max(m.discovery_end_date,f.discovery_end_date),f.source,f.field_groups_json,
         ((coalesce(sf.status,'') NOT IN ('draft','rejected') AND (NOT ?5 OR sf.status='accepted'))
          AND (c.factor_id IS NULL OR c.asset_scope IN ('universal',?6))
          AND COALESCE(c.manual_override,'') != 'force_skip'
          AND (c.factor_id IS NULL OR c.manual_override='force_keep' OR c.verdict='keep')) IS TRUE,
         CASE WHEN ?7 IS NULL THEN f.expr_toml END
        FROM m LEFT JOIN factors f ON f.id=m.factor_id
        LEFT JOIN study_factors sf ON sf.factor_id=m.factor_id AND sf.study_id=?3
        LEFT JOIN factor_curations c ON c.factor_id=m.factor_id
        WHERE ?7 IS NULL OR m.factor_id IN (SELECT value FROM json_each(?7))
        ORDER BY m.factor_id"
    );
    let mut stmt = db.prepare_cached(&sql)?;
    let mut rows = stmt.query(params![
        metadata,
        version,
        study.id,
        study.market,
        spec.accepted_only,
        scope(study),
        selected.map(serde_json::to_string).transpose()?
    ])?;
    let excluded = expand_excluded_ids(db, spec)?;
    let mut candidates = Vec::new();
    let mut has_member = false;
    while let Some(r) = rows.next()? {
        has_member = true;
        let id = r.get(0)?;
        if r.get::<_, Option<bool>>(1)? != Some(true) {
            return Err(Conflict(format!(
                "snapshot factor #{id} is missing or changed"
            )));
        }
        let Some(date) = r.get::<_, Option<String>>(2)? else {
            continue;
        };
        if !r.get::<_, bool>(5)?
            || excluded.contains(&id)
            || !spec.allows_source(parse_stored(r.get(3)?)?)
        {
            continue;
        }
        let groups = parse_field_groups_json(r.get(4)?)?;
        if spec.allows_field_groups(&groups) {
            candidates.push(Candidate {
                id,
                date: parse_stored(date)?,
                groups,
                expression: r.get(6)?,
            });
        }
    }
    if !has_member {
        return Err(Conflict(format!(
            "no members found for parent snapshot v{version}"
        )));
    }
    Ok(candidates)
}

pub(super) fn candidates(
    db: &Connection,
    study: &StudyRecord,
    spec: &FactorSetFilterSpec,
    frozen: Option<&CombineRollingPlan>,
    cutoff: Option<TradeDate>,
) -> Result<Vec<FactorSetBuildCandidate>> {
    let cutoff = cutoff.ok_or_else(|| Conflict("missing snapshot discovery cutoff".into()))?;
    eligible(db, study, spec, frozen, None)?
        .into_iter()
        .filter(|c| c.date <= cutoff)
        .map(|c| {
            Ok(FactorSetBuildCandidate {
                factor_id: c.id,
                expr_toml: c.expression.ok_or_else(|| {
                    Conflict(format!("missing expression for snapshot factor #{}", c.id))
                })?,
                field_groups: c.groups,
            })
        })
        .collect()
}

pub(super) fn validate_new(
    db: &Connection,
    study: &StudyRecord,
    set_id: i64,
    slices: &[FactorSetSliceRecord],
    frozen: Option<&CombineRollingPlan>,
) -> Result<()> {
    if slices.is_empty() {
        return Ok(());
    }
    let saved: FactorSetFilterSpec;
    let (spec, build_segment_seq) = if let Some(plan) = frozen {
        if plan.parent_snapshot.is_none() && plan.spec.parent_snapshot_version.is_none() {
            return Ok(());
        }
        (&plan.spec, plan.slices[0].segment_seq)
    } else {
        let Some((raw, seq)) = db.query_row(
            "SELECT spec_json, (SELECT min(segment_seq) FROM study_factor_set_slices WHERE set_id=?1)
             FROM study_factor_sets s WHERE id=?1 AND study_id=?2
             AND (json_type(spec_json,'$.parent_snapshot_version')='integer'
                  OR EXISTS (SELECT 1 FROM study_factor_set_arena_versions WHERE set_id=s.parent_set_id))",
            params![set_id,study.id],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<i32>>(1)?)),
        ).optional()? else {
            return Ok(());
        };
        saved = serde_json::from_str(&raw)?;
        (&saved, seq.unwrap_or(slices[0].segment_seq))
    };
    if spec.parent_snapshot_version.is_none() {
        return Err(Conflict("missing parent snapshot version".into()));
    }
    let selected = slices
        .iter()
        .flat_map(|s| s.factor_ids.iter().copied())
        .collect::<BTreeSet<_>>();
    if selected.is_empty() {
        return Ok(());
    }
    let dates: BTreeMap<_, _> = eligible(db, study, spec, frozen, Some(&selected))?
        .into_iter()
        .map(|c| (c.id, c.date))
        .collect();
    for slice in slices {
        if slice.segment_seq != study.current_segment_seq || slice.set_id != set_id {
            return Err(StudyBoundaryViolation(format!(
                "snapshot slice #{} does not belong to this build",
                slice.slice_seq
            )));
        }
        let scope = RollingSliceScope {
            study_id: study.id,
            segment_seq: slice.segment_seq,
            build_segment_seq,
            window_end: parse_stored(slice.window_end.clone())?,
            // For an open segment the resolved end was checked before dispatch.
            resolved_segment_end: TradeDate::from_ymd(9999, 12, 31).expect("valid date"),
            holdout_unlocked_at: None,
        };
        let limit = resolve_rolling_watermark_cutoff(study, spec, &scope, frozen.is_some())?;
        for id in &slice.factor_ids {
            if !dates
                .get(id)
                .zip(limit)
                .is_some_and(|(&date, end)| date <= end)
            {
                return Err(StudyBoundaryViolation(format!(
                    "factor #{id} is not eligible for snapshot slice #{}",
                    slice.slice_seq
                )));
            }
        }
    }
    Ok(())
}
