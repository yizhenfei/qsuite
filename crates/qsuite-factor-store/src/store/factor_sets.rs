#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]
use super::*;
use FactorStoreError::{Conflict, InvalidInput, NotFound, StudyBoundaryViolation};
use std::collections::BTreeMap;

type Pool = BTreeMap<i64, FactorSetItemSummary>;

fn resolve(db: &Connection, target: Option<&str>) -> Result<StudyRecord> {
    load_study(db, Some(study::resolve_id(db, target)?))
}

fn editable(db: &Connection, target: Option<&str>) -> Result<StudyRecord> {
    let s = resolve(db, target)?;
    if s.status != StudyStatus::Active
        || ![PhaseKind::FactorMining, PhaseKind::FactorCombine]
            .into_iter()
            .any(|k| {
                s.phase_segment_seq(k)
                    .is_some_and(|seq| seq >= s.current_segment_seq)
            })
    {
        return Err(StudyBoundaryViolation(
            "factor sets are read-only in this study phase".into(),
        ));
    }
    Ok(s)
}

fn exists(db: &Connection, sid: i64, id: i64) -> Result<bool> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM study_factor_sets WHERE study_id=? AND id=?)",
        [sid, id],
        |r| r.get(0),
    )?)
}
pub(super) fn validate_link(db: &Connection, sid: i64, id: Option<i64>) -> Result<()> {
    if let Some(id) = id
        && !exists(db, sid, id)?
    {
        return Err(InvalidInput(format!(
            "invalid factor set #{id} for this study"
        )));
    }
    Ok(())
}

fn check_name(db: &Connection, sid: i64, name: &str, id: i64) -> Result<String> {
    let name = name.trim();
    if name.is_empty() || name.chars().count() > 80 || name.chars().any(char::is_control) {
        return Err(InvalidInput(
            "factor set name must contain 1–80 printable characters".into(),
        ));
    }
    if db.query_row(
        "SELECT EXISTS(SELECT 1 FROM study_factor_sets WHERE study_id=? AND name=? AND id<>?)",
        params![sid, name, id],
        |r| r.get::<_, bool>(0),
    )? {
        return Err(Conflict(format!("duplicate factor set name {name}")));
    }
    Ok(name.into())
}

fn validate(db: &Connection, sid: i64, s: &FactorSetFilterSpec) -> Result<()> {
    for id in [s.parent_set_id, s.secondary_set_id].into_iter().flatten() {
        if !exists(db, sid, id)? {
            return Err(NotFound(format!("set #{id}")));
        }
    }
    if [
        s.min_ir,
        s.min_fitness,
        s.min_abs_rank_ic,
        s.max_two_sided_turnover,
        s.min_two_sided_turnover,
        s.min_autocorr,
        s.max_autocorr,
        s.min_positive_year_ratio,
        s.max_abs_rank_corr,
    ]
    .into_iter()
    .flatten()
    .any(|x| !x.is_finite())
        || s.max_abs_rank_corr.is_some_and(|x| x <= 0. || x > 1.)
        || [s.min_two_sided_turnover, s.max_two_sided_turnover]
            .into_iter()
            .flatten()
            .any(|x| x < 0.)
        || s.min_two_sided_turnover
            .zip(s.max_two_sided_turnover)
            .is_some_and(|(a, b)| a > b)
        || s.min_autocorr
            .zip(s.max_autocorr)
            .is_some_and(|(a, b)| a > b)
        || s.min_positive_year_ratio
            .is_some_and(|x| !(0.0..=1.0).contains(&x))
    {
        return Err(InvalidInput("invalid factor set filter bounds".into()));
    }
    Ok(())
}

fn pool(
    db: &Connection,
    s: &StudyRecord,
    eligible_pool: bool,
    set_id: Option<i64>,
) -> Result<Pool> {
    let mut stmt = db.prepare("SELECT f.id,f.name,f.description,e.ir,e.fitness,e.rank_ic_mean,e.rank_ic_ir,e.ann_excess_return,e.two_sided_turnover,c.rank_autocorr_1d,
 CASE WHEN ?5 OR ?6 IS NOT NULL THEN (SELECT avg(CASE WHEN j.value->>'$.ann_excess_return'>0 THEN 1.0 ELSE 0.0 END)
 FROM json_each(CASE WHEN json_valid(e.detail_json) THEN e.detail_json END,'$.yearly_breakdown') j WHERE j.value->>'$.trading_days'>0) END,
 EXISTS(SELECT 1 FROM factor_fingerprints fp WHERE fp.factor_id=f.id AND fp.universe=?4)
 FROM study_factors sf JOIN factors f ON f.id=sf.factor_id
 LEFT JOIN factor_curations c ON c.factor_id=f.id
 LEFT JOIN factor_evals e ON e.id=(
 SELECT a.eval_id FROM study_segment_evals a JOIN factor_evals v ON v.id=a.eval_id
 WHERE a.study_id=sf.study_id AND a.factor_id=f.id AND a.segment_seq<=?2 AND (?3 IS NULL OR v.end_date<=?3)
 ORDER BY a.segment_seq IN (SELECT segment_seq FROM study_phases WHERE study_id=?1 AND phase_kind IN ('factor_mining','factor_combine')) DESC,a.segment_seq DESC LIMIT 1)
 WHERE sf.study_id=?1 AND f.kind='expr' AND ((?5 AND sf.status IN ('evaluated','accepted')) OR
 (NOT ?5 AND f.id IN (SELECT i.factor_id FROM study_factor_set_items i JOIN study_factor_sets fs
 ON fs.id=i.set_id WHERE fs.study_id=?1 AND (?6 IS NULL OR i.set_id=?6))))")?;
    Ok(stmt
        .query_map(
            params![
                s.id,
                s.current_segment_seq,
                s.current_segment().and_then(|v| v.end_date.as_deref()),
                s.universe,
                eligible_pool,
                set_id
            ],
            |r| {
                let factor_id = r.get(0)?;
                Ok((
                    factor_id,
                    FactorSetItemSummary {
                        factor_id,
                        name: r.get(1)?,
                        description: r.get(2)?,
                        ir: r.get(3)?,
                        fitness: r.get(4)?,
                        rank_ic_mean: r.get(5)?,
                        rank_ic_ir: r.get(6)?,
                        ann_excess_return: r.get(7)?,
                        two_sided_turnover: r.get(8)?,
                        rank_autocorr_1d: r.get(9)?,
                        positive_year_ratio: r.get(10)?,
                        folded_count: 0,
                        has_fingerprint: r.get(11)?,
                    },
                ))
            },
        )?
        .collect::<rusqlite::Result<_>>()?)
}

fn passes(i: &FactorSetItemSummary, s: &FactorSetFilterSpec) -> bool {
    [
        (i.ir, s.min_ir),
        (i.fitness, s.min_fitness),
        (i.rank_ic_mean.map(f64::abs), s.min_abs_rank_ic),
        (i.two_sided_turnover, s.min_two_sided_turnover),
        (i.rank_autocorr_1d, s.min_autocorr),
        (i.positive_year_ratio, s.min_positive_year_ratio),
    ]
    .into_iter()
    .all(|(value, min)| value >= min)
        && s.max_two_sided_turnover
            .is_none_or(|max| i.two_sided_turnover.is_some_and(|x| x <= max))
        && s.max_autocorr
            .is_none_or(|max| i.rank_autocorr_1d.is_some_and(|x| x <= max))
}

fn sort(items: &mut [FactorSetItemSummary], priority: FactorSetPriority) {
    let score = |i: &FactorSetItemSummary| match priority {
        FactorSetPriority::Fitness => i.fitness,
        FactorSetPriority::Ir => i.ir,
        FactorSetPriority::AbsRankIcIr => i.rank_ic_ir.map(f64::abs),
        FactorSetPriority::LowTurnover => i.two_sided_turnover.map(|x| -x),
    };
    items.sort_unstable_by(|a, b| {
        score(b)
            .partial_cmp(&score(a))
            .unwrap_or(std::cmp::Ordering::Equal)
            .then(a.factor_id.cmp(&b.factor_id))
    });
}

fn mean(
    items: &[FactorSetItemSummary],
    f: fn(&FactorSetItemSummary) -> Option<f64>,
) -> Option<f64> {
    let (sum, n) = items
        .iter()
        .filter_map(f)
        .fold((0., 0usize), |(sum, n), x| (sum + x, n + 1));
    (n > 0).then(|| sum / n as f64)
}

fn dot(a: &[i8], b: &[i8]) -> i64 {
    a.chunks(4096)
        .zip(b.chunks(4096))
        .map(|(a, b)| {
            i64::from(
                a.iter()
                    .zip(b)
                    .map(|(&x, &y)| i32::from(x) * i32::from(y))
                    .sum::<i32>(),
            )
        })
        .sum()
}
struct Signal {
    data: Vec<i8>,
    norms: Vec<i64>,
}
impl Signal {
    fn corr(&self, b: &Self, width: usize) -> f64 {
        let mut sum = 0.;
        let mut days = 0;
        for ((x, y), (&xx, &yy)) in self
            .data
            .chunks_exact(width)
            .zip(b.data.chunks_exact(width))
            .zip(self.norms.iter().zip(&b.norms))
        {
            if xx > 0 && yy > 0 {
                sum += dot(x, y) as f64 / (xx as f64 * yy as f64).sqrt();
                days += 1;
            }
        }
        if days == 0 {
            0.
        } else {
            (sum / f64::from(days)).abs().min(1.)
        }
    }
}

fn cluster(
    db: &Connection,
    universe: &str,
    items: &mut Vec<FactorSetItemSummary>,
    limit: f64,
) -> Result<usize> {
    let ids = items.iter().map(|i| i.factor_id).collect::<Vec<_>>();
    let group=db.query_row(
 "SELECT fp_config_hash,sample_days,security_count FROM factor_fingerprints
 WHERE universe=?1 AND factor_id IN (SELECT value FROM json_each(?2)) AND sample_days>0 AND security_count>0
 GROUP BY fp_config_hash,sample_days,security_count ORDER BY count(*) DESC,max(data_latest_date) DESC,fp_config_hash,sample_days,security_count LIMIT 1",
 params![universe,serde_json::to_string(&ids)?],|r|Ok((r.get::<_,String>(0)?,r.get::<_,usize>(1)?,r.get::<_,usize>(2)?)),
 ).optional()?;
    let Some((hash, days, width)) = group else {
        for item in items.iter_mut() {
            item.has_fingerprint = false;
        }
        return Ok(items.len());
    };
    let mut stmt = db.prepare(
        "SELECT * FROM factor_fingerprints WHERE factor_id=? AND universe=?
 AND fp_config_hash=? AND sample_days=? AND security_count=?",
    )?;
    let mut reps: Vec<(usize, Signal)> = Vec::new();
    let mut missing = 0;
    for mut item in std::mem::take(items) {
        let mut rows = stmt.query(params![item.factor_id, universe, hash, days, width])?;
        let Some(row) = rows.next()? else {
            missing += 1;
            item.has_fingerprint = false;
            items.push(item);
            continue;
        };
        let data = fingerprint::read_fingerprint(row)?.data;
        let signal = Signal {
            norms: data.chunks_exact(width).map(|v| dot(v, v)).collect(),
            data,
        };
        let mut best = limit;
        let mut target = None;
        for (idx, rep) in &reps {
            let corr = signal.corr(rep, width);
            if corr > best {
                best = corr;
                target = Some(*idx)
            }
        }
        if let Some(idx) = target {
            items[idx].folded_count += 1;
        } else {
            reps.push((items.len(), signal));
            items.push(item);
        }
    }
    Ok(missing)
}

fn preview(
    db: &Connection,
    study: &StudyRecord,
    s: &FactorSetFilterSpec,
    all: &Pool,
) -> Result<FactorSetPreview> {
    let members = |id: Option<i64>| -> Result<BTreeSet<i64>> {
        let Some(id) = id else {
            if s.accepted_only {
                return Ok(db.prepare("SELECT factor_id FROM study_factors WHERE study_id=? AND status='accepted'")?.query_map([study.id],|r|r.get(0))?.collect::<rusqlite::Result<_>>()?);
            }
            return Ok(all.keys().copied().collect());
        };
        Ok(db
            .prepare("SELECT factor_id FROM study_factor_set_items WHERE set_id=?")?
            .query_map([id], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?)
    };
    let mut ids = members(s.parent_set_id)?;
    if s.secondary_set_id.is_some() {
        let b = members(s.secondary_set_id)?;
        use FactorSetCombineOp::*;
        match s.combine_op.unwrap_or(Union) {
            Union => ids.extend(b),
            Intersect => ids.retain(|id| b.contains(id)),
            Subtract => ids.retain(|id| !b.contains(id)),
        }
    }
    let mut items: Vec<_> = ids.iter().filter_map(|id| all.get(id).cloned()).collect();
    let source_count = items.len();
    items.retain(|i| passes(i, s));
    let metric_passed_count = items.len();
    sort(&mut items, s.priority);
    let missing_fingerprint_count = if let Some(limit) = s.max_abs_rank_corr {
        cluster(db, &study.universe, &mut items, limit)?
    } else {
        0
    };
    let corr_folded_count = metric_passed_count - items.len();
    let excluded: BTreeSet<_> = s.exclude_ids.iter().copied().collect();
    items.retain(|i| !excluded.contains(&i.factor_id));
    let mut seen: BTreeSet<_> = items.iter().map(|i| i.factor_id).collect();
    for id in &s.include_ids {
        if seen.insert(*id)
            && let Some(i) = all.get(id)
        {
            items.push(i.clone())
        }
    }
    sort(&mut items, s.priority);
    Ok(FactorSetPreview {
        source_count,
        metric_passed_count,
        missing_fingerprint_count,
        corr_folded_count,
        selected_count: items.len(),
        mean_ir: mean(&items, |i| i.ir),
        mean_fitness: mean(&items, |i| i.fitness),
        mean_turnover: mean(&items, |i| i.two_sided_turnover),
        mean_autocorr: mean(&items, |i| i.rank_autocorr_1d),
        items,
    })
}

fn save_items(db: &Connection, id: i64, items: impl Iterator<Item = (i64, usize)>) -> Result<()> {
    let mut stmt = db.prepare_cached(
        "INSERT INTO study_factor_set_items(set_id,factor_id,folded_count) VALUES(?,?,?)",
    )?;
    for (fid, count) in items {
        stmt.execute(params![id, fid, count])?;
    }
    Ok(())
}
fn records(
    db: &Connection,
    study: &StudyRecord,
    id: Option<i64>,
) -> Result<Vec<StudyFactorSetDetail>> {
    let mut stmt = db.prepare("SELECT s.*,p.name AS parent_name,b.name AS secondary_name,m.name AS model_name FROM study_factor_sets s
 LEFT JOIN study_factor_sets p ON p.id=s.parent_set_id LEFT JOIN study_factor_sets b ON b.id=s.secondary_set_id
 LEFT JOIN factors m ON m.id=s.source_model_id WHERE s.study_id=?1 AND (?2 IS NULL OR s.id=?2) ORDER BY s.id DESC")?;
    let mut rows = stmt.query(params![study.id, id])?;
    let mut result = Vec::new();
    let all = pool(db, study, false, id)?;
    let mut members =
        db.prepare("SELECT factor_id,folded_count FROM study_factor_set_items WHERE set_id=?")?;
    while let Some(r) = rows.next()? {
        let include_items = id.is_some();
        let id: i64 = r.get("id")?;
        let mut spec: FactorSetFilterSpec =
            serde_json::from_str(&r.get::<_, String>("spec_json")?)?;
        spec.parent_set_id = r.get("parent_set_id")?;
        spec.secondary_set_id = r.get("secondary_set_id")?;
        let mut items = Vec::new();
        let mut entries = members.query([id])?;
        while let Some(entry) = entries.next()? {
            if let Some(mut item) = all.get(&entry.get::<_, i64>(0)?).cloned() {
                item.folded_count = entry.get(1)?;
                items.push(item);
            }
        }
        if include_items {
            sort(&mut items, spec.priority);
        }
        let set = StudyFactorSetRecord {
            id,
            study_id: study.id,
            name: r.get("name")?,
            description: r.get("description")?,
            source_kind: parse_stored(r.get("source_kind")?)?,
            parent_set_id: spec.parent_set_id,
            secondary_set_id: spec.secondary_set_id,
            parent_set_name: r.get("parent_name")?,
            secondary_set_name: r.get("secondary_name")?,
            source_seed_run_id: r.get("source_seed_run_id")?,
            source_model_id: r.get("source_model_id")?,
            source_model_name: r.get("model_name")?,
            spec,
            factor_count: items.len(),
            mean_ir: mean(&items, |i| i.ir),
            mean_fitness: mean(&items, |i| i.fitness),
            mean_turnover: mean(&items, |i| i.two_sided_turnover),
            mean_autocorr: mean(&items, |i| i.rank_autocorr_1d),
            created_at: r.get("created_at")?,
            updated_at: r.get("updated_at")?,
        };
        if !include_items {
            items = Vec::new();
        }
        result.push(StudyFactorSetDetail {
            set,
            factor_ids: items.iter().map(|i| i.factor_id).collect(),
            items,
        });
    }
    Ok(result)
}

pub(super) fn detail(
    db: &Connection,
    study: &StudyRecord,
    id: i64,
) -> Result<StudyFactorSetDetail> {
    records(db, study, Some(id))?
        .pop()
        .ok_or_else(|| NotFound(format!("set #{id}")))
}
impl FactorStore {
    pub fn preview_study_factor_set(
        &self,
        target: Option<&str>,
        spec: &FactorSetFilterSpec,
    ) -> Result<FactorSetPreview> {
        let mut db = self.initialized_reader()?;
        let tx = db.transaction()?;
        let study = resolve(&tx, target)?;
        validate(&tx, study.id, spec)?;
        preview(&tx, &study, spec, &pool(&tx, &study, true, None)?)
    }
    pub fn accept_study_factor_set(&self, target: Option<&str>, set_id: i64) -> Result<usize> {
        self.write_tx(|db| {
            let study = resolve(db, target)?;
            if study.status != StudyStatus::Active
                || !study.is_phase_active(PhaseKind::FactorMining)
            {
                return Err(StudyBoundaryViolation(
                    "factor mining phase is locked or inactive".into(),
                ));
            }
            if !exists(db, study.id, set_id)? {
                return Err(NotFound(format!("set #{set_id}")));
            }
            Ok(db.execute(
                "UPDATE study_factors SET status='accepted', updated_at=?1 WHERE
                study_id=?2 AND status='evaluated' AND factor_id IN (SELECT
                i.factor_id FROM study_factor_set_items i JOIN factors f ON
                f.id=i.factor_id WHERE i.set_id=?3 AND f.kind='expr')",
                params![now(), study.id, set_id],
            )?)
        })
    }
    pub fn list_study_factor_sets(&self, study_id: i64) -> Result<Vec<StudyFactorSetRecord>> {
        let mut db = self.initialized_reader()?;
        let tx = db.transaction()?;
        Ok(records(&tx, &load_study(&tx, Some(study_id))?, None)?
            .into_iter()
            .map(|d| d.set)
            .collect())
    }
    pub fn get_study_factor_set(
        &self,
        target: Option<&str>,
        id: i64,
    ) -> Result<StudyFactorSetDetail> {
        let mut db = self.initialized_reader()?;
        let tx = db.transaction()?;
        detail(&tx, &resolve(&tx, target)?, id)
    }
    pub fn create_study_factor_set(
        &self,
        target: Option<&str>,
        input: &CreateStudyFactorSetInput,
    ) -> Result<StudyFactorSetDetail> {
        self.write_tx(|db| {
            let study = editable(db, target)?;
            let sid = study.id;
            let name = check_name(db, sid, &input.name, 0)?;
            let spec = &input.spec;
            validate(db, sid, spec)?;
            if let Some(mid) = input.source_model_id {
                let valid = db
                    .prepare(
                        "SELECT 1 FROM study_factors sf JOIN factors f ON f.id=sf.factor_id
                WHERE sf.study_id=? AND f.id=? AND f.kind='lgbm'",
                    )?
                    .exists([sid, mid])?;
                if !valid {
                    return Err(InvalidInput(format!("invalid source model #{mid}")));
                }
            }
            let all = pool(db, &study, true, None)?;
            let mut counts = BTreeMap::new();
            if input.factor_ids.is_none() || input.source_kind == FactorSetSourceKind::Derived {
                counts.extend(
                    preview(db, &study, spec, &all)?
                        .items
                        .into_iter()
                        .map(|i| (i.factor_id, i.folded_count)),
                );
            }
            if let Some(ids) = &input.factor_ids {
                counts = ids
                    .iter()
                    .map(|&id| {
                        if !all.contains_key(&id) {
                            return Err(InvalidInput(format!(
                                "factor #{id} is not an evaluated or accepted expression in this study"
                            )));
                        }
                        Ok((id, counts.get(&id).copied().unwrap_or_default()))
                    })
                    .collect::<Result<_>>()?;
            }
            if counts.is_empty() {
                return Err(InvalidInput(
                    "factor set must contain at least one factor".into(),
                ));
            }
            db.execute(
                "INSERT INTO study_factor_sets(study_id, name, description,
                source_kind,   parent_set_id, secondary_set_id, source_model_id,
                spec_json, factor_count, created_at, updated_at)  VALUES(?1, ?2,
                ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?10)",
                params![
                    sid,
                    name,
                    input.description,
                    input.source_kind.to_string(),
                    spec.parent_set_id,
                    spec.secondary_set_id,
                    input.source_model_id,
                    serde_json::to_string(spec)?,
                    counts.len(),
                    now()
                ],
            )?;
            let id = db.last_insert_rowid();
            save_items(db, id, counts.into_iter())?;
            detail(db, &study, id)
        })
    }
    pub fn update_study_factor_set(
        &self,
        target: Option<&str>,
        id: i64,
        input: &UpdateStudyFactorSetInput,
    ) -> Result<StudyFactorSetDetail> {
        self.write_tx(|db| {
            let study = editable(db, target)?;
            if !exists(db, study.id, id)? {
                return Err(NotFound(format!("set #{id}")));
            }
            let name = input
                .name
                .as_deref()
                .map(|name| check_name(db, study.id, name, id))
                .transpose()?;
            db.execute(
                "UPDATE study_factor_sets SET name=coalesce(?, name),
                description=coalesce(?, description), updated_at=? WHERE id=?",
                params![name, input.description, now(), id],
            )?;
            detail(db, &study, id)
        })
    }
    pub fn delete_study_factor_set(&self, target: Option<&str>, id: i64) -> Result<bool> {
        self.write_tx(|db| {
            let study = editable(db, target)?;
            if db.execute(
                "DELETE FROM study_factor_sets WHERE id=? AND study_id=?",
                [id, study.id],
            )? == 0
            {
                return Err(NotFound(format!("set #{id}")));
            }
            Ok(true)
        })
    }
}
