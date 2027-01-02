#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]
use super::cne5::screening;
use super::*;
use FactorServiceError::{Conflict, Interrupted, InvalidInput, NotFound, StudyBoundaryViolation};
use qsuite_core::TradeDate;
use qsuite_storage::tasks::{
    TaskCheckpoint, TaskKind, TaskPriority, TaskRecord, TaskStatus, TaskStore,
};
use serde::Deserialize;
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    sync::atomic::{AtomicBool, Ordering},
};

const PREVIEW_ITEMS_LIMIT: usize = 500;
const SQL_BATCH_SIZE: usize = 500;

pub(crate) mod arena;
mod snapshot;
use snapshot::rebuild_snapshot_children_in;
pub(super) use snapshot::{snapshot_members, snapshot_version};
mod dispatch;
mod publication;
pub use dispatch::StudyDispatchGuard;
pub(super) use publication::BuildClock;

#[derive(Clone)]
struct PoolEntry {
    item: FactorSetItemSummary,
    eval_id: Option<i64>,
    attached: bool,
    accepted: bool,
    source: FactorSource,
    discovery_end_date: Option<String>,
}

#[derive(Debug, Clone, Copy)]
pub struct RollingSliceScope<'a> {
    pub study_id: i64,
    pub segment_seq: i32,
    pub build_segment_seq: i32,
    pub window_end: TradeDate,
    pub resolved_segment_end: TradeDate,
    pub holdout_unlocked_at: Option<&'a str>,
}

const fn is_expr_source(src: FactorSource) -> bool {
    matches!(
        src,
        FactorSource::Manual | FactorSource::Llm | FactorSource::Gp
    )
}

fn passes_max_watermark(discovery_end_date: Option<&str>, max_wm: Option<&str>) -> bool {
    max_wm.is_none_or(|cutoff| discovery_end_date.is_some_and(|d| d <= cutoff))
}

fn entry_passes_filters(e: &PoolEntry, s: &FactorSetFilterSpec, max_wm: Option<&str>) -> bool {
    entry_filter_violation(e, s, max_wm).is_none()
}

fn entry_filter_violation(
    e: &PoolEntry,
    s: &FactorSetFilterSpec,
    max_wm: Option<&str>,
) -> Option<&'static str> {
    if s.accepted_only && !e.accepted {
        return Some("accepted_only");
    }
    if !s.allows_source(e.source) {
        return Some(if s.exclude_sources.contains(&e.source) {
            "exclude_sources"
        } else {
            "sources"
        });
    }
    if !s.allows_field_groups(&e.item.field_groups) {
        let excluded = e
            .item
            .field_groups
            .iter()
            .any(|g| s.exclude_field_groups.contains(g));
        return Some(if excluded {
            "exclude_field_groups"
        } else {
            "include_field_groups"
        });
    }
    (!passes_max_watermark(e.discovery_end_date.as_deref(), max_wm))
        .then_some("max_discovery_end_date")
}

fn parse_shortfalls_json(raw: Option<String>) -> Result<Vec<FieldGroupQuotaShortfall>> {
    match raw {
        None => Ok(Vec::new()),
        Some(text) => Ok(serde_json::from_str(&text)?),
    }
}

fn serialize_shortfalls_json(shortfalls: &[FieldGroupQuotaShortfall]) -> Result<Option<String>> {
    if shortfalls.is_empty() {
        Ok(None)
    } else {
        Ok(Some(serde_json::to_string(shortfalls)?))
    }
}

fn load_factor_field_groups_map_in(
    db: &Connection,
    factor_ids: &[i64],
) -> Result<HashMap<i64, Vec<FieldGroup>>> {
    let mut out = HashMap::new();
    if factor_ids.is_empty() {
        return Ok(out);
    }
    let mut unique: Vec<i64> = factor_ids.to_vec();
    unique.sort_unstable();
    unique.dedup();
    for chunk in unique.chunks(SQL_BATCH_SIZE) {
        let placeholders = vec!["?"; chunk.len()].join(",");
        let mut stmt = db.prepare_cached(&format!(
            "SELECT id, field_groups_json FROM factors WHERE id IN ({placeholders})"
        ))?;
        for (idx, fid) in chunk.iter().enumerate() {
            stmt.raw_bind_parameter(idx + 1, fid)?;
        }
        let mut rows = stmt.raw_query();
        while let Some(r) = rows.next()? {
            let fid: i64 = r.get(0)?;
            out.insert(fid, parse_field_groups_json(r.get(1)?)?);
        }
    }
    Ok(out)
}

fn resolve_rolling_watermark_cutoff(
    study: &StudyRecord,
    spec: &FactorSetFilterSpec,
    scope: &RollingSliceScope<'_>,
    frozen: bool,
) -> Result<Option<TradeDate>> {
    let mode = spec.rolling.as_ref().and_then(|r| r.watermark_mode);
    let auto_cutoff = match mode {
        Some(RollingWatermarkMode::SliceEnd) => Some(scope.window_end),
        Some(RollingWatermarkMode::SegmentEnd) => {
            let build_seg_end = study
                .segment(scope.build_segment_seq)
                .and_then(|seg| seg.end_date.as_deref())
                .map(|raw| study::segment_end_trade_date(&study.market, raw))
                .transpose()?;
            if scope.segment_seq > scope.build_segment_seq {
                Some(
                    build_seg_end.map_or(scope.window_end, |seg_end| seg_end.max(scope.window_end)),
                )
            } else {
                Some(build_seg_end.unwrap_or(scope.resolved_segment_end))
            }
        }
        // Frozen plans materialize SliceEnd explicitly. A remaining None
        // means ignore the automatic cutoff, even if the study later changes.
        None => (!frozen && !study.ignore_discovery_watermark).then_some(scope.window_end),
    };
    if spec.parent_snapshot_version.is_some() {
        // Snapshot inputs always have a discovery date, even for studies
        // that disable automatic discovery checks for ordinary parents.
        let segment_end = study
            .segment(scope.segment_seq)
            .and_then(|seg| seg.end_date.as_deref())
            .map(|raw| study::segment_end_trade_date(&study.market, raw))
            .transpose()?
            .unwrap_or(scope.resolved_segment_end);
        return Ok(
            [auto_cutoff, spec.max_discovery_end_date, Some(segment_end)]
                .into_iter()
                .flatten()
                .min(),
        );
    }
    Ok(match (auto_cutoff, spec.max_discovery_end_date) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    })
}

type Pool = BTreeMap<i64, PoolEntry>;

#[derive(Clone, Copy)]
struct EvalScalar {
    margin_bps: Option<f64>,
    research: ResearchMetrics,
    eval_id: i64,
    ir: Option<f64>,
    fitness: Option<f64>,
    rank_ic_mean: Option<f64>,
    rank_ic_ir: Option<f64>,
    ann_excess_return: Option<f64>,
    two_sided_turnover: Option<f64>,
}

#[derive(Deserialize)]
struct YearlyDetailSlice {
    #[serde(default)]
    yearly_breakdown: Vec<YearlyRowSlice>,
}

#[derive(Deserialize)]
struct YearlyRowSlice {
    #[serde(default)]
    trading_days: usize,
    #[serde(default)]
    ann_excess_return: f64,
}

fn check_stop(stop: Option<&AtomicBool>) -> Result<()> {
    if stop.is_some_and(|flag| flag.load(Ordering::Acquire)) {
        return Err(Interrupted("preview_cancelled".into()));
    }
    Ok(())
}

fn resolve(db: &Connection, target: Option<&str>) -> Result<StudyRecord> {
    load_study(db, Some(study::resolve_id(db, target)?))
}

fn editable(db: &Connection, target: Option<&str>) -> Result<StudyRecord> {
    let s = resolve(db, target)?;
    ensure_editable(&s)?;
    Ok(s)
}

fn ensure_editable(s: &StudyRecord) -> Result<()> {
    if s.status != StudyStatus::Active {
        return Err(StudyBoundaryViolation(format!(
            "study {} is {} and read-only",
            s.name, s.status
        )));
    }
    if !is_editable_study(s) {
        return Err(StudyBoundaryViolation(
            "factor sets are read-only in this study phase".into(),
        ));
    }
    Ok(())
}

pub fn is_editable_study(s: &StudyRecord) -> bool {
    s.status == StudyStatus::Active
        && [PhaseKind::FactorScreening, PhaseKind::FactorCombine]
            .into_iter()
            .any(|k| {
                s.phase_segment_seq(k)
                    .is_some_and(|seq| seq >= s.current_segment_seq)
            })
}

pub(super) const ELIGIBLE: &str = "f.kind='expr' AND (sf.status='accepted' OR
    (sf.status='evaluated' AND (c.factor_id IS NULL OR c.asset_scope IN ('universal', ?3))
     AND COALESCE(c.manual_override,'') != 'force_skip'
     AND (c.factor_id IS NULL OR c.manual_override='force_keep' OR c.verdict='keep')))";

// A study may tighten its policy after sync. Apply its current segment to new
// selections, independently of the PIT price window and the optional NULL-rejecting cap.
fn study_discovery_end(study: &StudyRecord) -> Result<Option<TradeDate>> {
    if study.ignore_discovery_watermark {
        return Ok(None);
    }
    study
        .current_segment()
        .and_then(|seg| seg.end_date.as_deref())
        .map(|raw| study::segment_end_trade_date(&study.market, raw))
        .transpose()
}

fn static_eligible_sql(bound: &str) -> String {
    format!(
        "{ELIGIBLE} AND ({bound} IS NULL OR f.discovery_end_date IS NULL OR f.discovery_end_date <= {bound})"
    )
}

fn validate_discovery_cap(
    study: &StudyRecord,
    spec: &FactorSetFilterSpec,
) -> Result<Option<TradeDate>> {
    let end = study_discovery_end(study)?;
    if let (Some(max_wm), Some(seg_end)) = (spec.max_discovery_end_date, end)
        && max_wm > seg_end
    {
        return Err(InvalidInput(format!(
            "max_discovery_end_date {max_wm} exceeds current segment end {seg_end} in strict watermark study"
        )));
    }
    Ok(end)
}

pub(super) fn scope(s: &StudyRecord) -> &'static str {
    if s.universe == "all-etf" {
        "etf_only"
    } else {
        "stock_only"
    }
}

fn readiness(status: Option<TaskStatus>) -> FactorSetStatus {
    use TaskStatus::*;
    match status {
        None | Some(Completed) => FactorSetStatus::Ready,
        Some(Queued) => FactorSetStatus::Queued,
        Some(Running | Pausing | Paused | Cancelling) => FactorSetStatus::Running,
        Some(Cancelled) => FactorSetStatus::Cancelled,
        Some(Failed) => FactorSetStatus::Failed,
    }
}

fn set_status(db: &Connection, id: i64) -> Result<FactorSetStatus> {
    Ok(readiness(
        db.query_row(
            "SELECT t.status FROM study_factor_set_tasks fst JOIN tasks t USING(task_id)
        WHERE fst.set_id=? ORDER BY fst.task_id DESC LIMIT 1",
            [id],
            |r| r.get(0),
        )
        .optional()?,
    ))
}

fn require_ready(db: &Connection, id: i64) -> Result<()> {
    if set_status(db, id)? != FactorSetStatus::Ready {
        return Err(Conflict(format!("factor set #{id} is not ready")));
    }
    Ok(())
}

fn exists(db: &Connection, sid: i64, id: i64) -> Result<bool> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM study_factor_sets WHERE study_id=? AND id=?)",
        [sid, id],
        |r| r.get(0),
    )?)
}

pub(super) fn validate_link(db: &Connection, sid: i64, id: Option<i64>) -> Result<()> {
    if let Some(id) = id {
        let archived: Option<Option<String>> = db
            .query_row(
                "SELECT archived_at FROM study_factor_sets WHERE study_id=? AND id=?",
                [sid, id],
                |r| r.get(0),
            )
            .optional()?;
        match archived {
            None => {
                return Err(InvalidInput(format!(
                    "invalid factor set #{id} for this study"
                )));
            }
            Some(Some(_)) => {
                return Err(InvalidInput(format!(
                    "factor set #{id} is archived and cannot be referenced by new runs"
                )));
            }
            Some(None) => {}
        }
        require_ready(db, id)?;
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

fn resolve_pit_window(
    study: &StudyRecord,
    spec: &FactorSetFilterSpec,
) -> Result<Option<(TradeDate, Option<TradeDate>)>> {
    if !spec.is_point_in_time() {
        return Ok(None);
    }
    if study.market != "cn_a" {
        return Err(InvalidInput(
            "eval_start/eval_end are only supported for cn_a studies".into(),
        ));
    }
    let cur = study
        .current_segment()
        .ok_or_else(|| InvalidInput("missing current segment".into()))?;
    let earliest_start: TradeDate = study
        .segments
        .first()
        .ok_or_else(|| InvalidInput("missing study segments".into()))?
        .start_date
        .parse()
        .map_err(|_| InvalidInput("invalid study start_date".into()))?;
    let cur_start: TradeDate = cur
        .start_date
        .parse()
        .map_err(|_| InvalidInput("invalid current segment start_date".into()))?;
    let cur_end: Option<TradeDate> = cur
        .end_date
        .as_deref()
        .map(|d| {
            d.parse()
                .map_err(|_| InvalidInput("invalid current segment end_date".into()))
        })
        .transpose()?;
    let start = spec.eval_start.unwrap_or(cur_start);
    let end = spec.eval_end.or(cur_end);
    if start < earliest_start {
        return Err(InvalidInput(format!(
            "eval_start {start} precedes earliest unlocked segment start {earliest_start}"
        )));
    }
    if let Some(ce) = cur_end {
        if start >= ce {
            return Err(InvalidInput(format!(
                "eval_start {start} must precede current segment end {ce}"
            )));
        }
        if let Some(ee) = end
            && ee > ce
        {
            return Err(InvalidInput(format!(
                "eval_end {ee} exceeds current segment end {ce}"
            )));
        }
    }
    if let Some(ee) = end
        && start >= ee
    {
        return Err(InvalidInput(format!(
            "eval_start {start} must be strictly earlier than eval_end {ee}"
        )));
    }
    Ok(Some((start, end)))
}

fn effective_neutralize_override(
    study: &StudyRecord,
    spec: &FactorSetFilterSpec,
) -> Option<qsuite_factor_types::eval::NeutralizeMode> {
    spec.neutralize
        .filter(|mode| mode.to_string() != study.neutralize)
}

fn validate_neutralize_for_study(study: &StudyRecord, spec: &FactorSetFilterSpec) -> Result<()> {
    if let Some(mode) = spec.neutralize {
        if study.market == "crypto" && mode != qsuite_factor_types::eval::NeutralizeMode::None {
            return Err(InvalidInput(format!(
                "neutralize mode {mode} is not supported for crypto studies; must be 'none'"
            )));
        }
        if study.universe == "all-etf" && mode.requires_stock_universe() {
            return Err(InvalidInput(format!(
                "neutralize mode {mode} is not supported for all-etf studies"
            )));
        }
    }
    Ok(())
}

// Check the fixed list before resolving derived set references or loading the study pool.
fn validate_explicit_ids(
    study: &StudyRecord,
    s: &FactorSetFilterSpec,
    ids: &[i64],
) -> Result<BTreeSet<i64>> {
    let unsupported: Vec<_> = [
        ("rolling", s.is_rolling()),
        ("scope_universe", s.scope_universe.is_some()),
        ("eval_start", s.eval_start.is_some()),
        ("eval_end", s.eval_end.is_some()),
        (
            "neutralize",
            effective_neutralize_override(study, s).is_some(),
        ),
        ("max_abs_rank_corr", s.max_abs_rank_corr.is_some()),
        ("exact_orthogonal", s.exact_orthogonal),
        ("parent_set_id", s.parent_set_id.is_some()),
        ("secondary_set_id", s.secondary_set_id.is_some()),
        ("combine_op", s.combine_op.is_some()),
        ("include_ids", !s.include_ids.is_empty()),
        ("exclude_ids", !s.exclude_ids.is_empty()),
        ("exclude_set_ids", !s.exclude_set_ids.is_empty()),
    ]
    .into_iter()
    .filter_map(|(name, enabled)| enabled.then_some(name))
    .collect();
    if !unsupported.is_empty() {
        return Err(InvalidInput(format!(
            "factor_ids cannot be combined with these spec fields: {}",
            unsupported.join(", ")
        )));
    }
    let unique: BTreeSet<_> = ids.iter().copied().collect();
    if let Some(cap) = s.max_factors
        && unique.len() > cap
    {
        return Err(InvalidInput(format!(
            "factor_ids count ({}) exceeds max_factors ({cap})",
            unique.len()
        )));
    }
    Ok(unique)
}

fn validate(db: &Connection, study: &StudyRecord, s: &FactorSetFilterSpec) -> Result<()> {
    screening::validate(study, &s.cne5, s.sort_by.requires_cne5())?;
    let sid = study.id;
    FactorService::validate_scope_universe(study, s.scope_universe.as_deref())?;
    if s.scope_universe.is_some() && !s.is_point_in_time() && !s.is_rolling() {
        return Err(InvalidInput(
            "spec.scope_universe requires rolling or an evaluation window (eval_start/eval_end)"
                .into(),
        ));
    }
    s.research.validate()?;
    let _ = resolve_pit_window(study, s)?;
    for id in [s.parent_set_id, s.secondary_set_id]
        .into_iter()
        .flatten()
        .chain(s.exclude_set_ids.iter().copied())
    {
        if id <= 0 {
            return Err(InvalidInput("set ids must be positive integers".into()));
        }
        if !exists(db, sid, id)? {
            return Err(NotFound(format!("set #{id}")));
        }
        require_ready(db, id)?;
    }
    validate_neutralize_for_study(study, s)?;
    if effective_neutralize_override(study, s).is_some() && !s.is_point_in_time() && !s.is_rolling()
    {
        return Err(InvalidInput(
            "neutralize override requires a point-in-time window (eval_start/eval_end) or rolling spec".into(),
        ));
    }
    if let Some(r) = &s.rolling {
        if r.step_bars < 1
            || r.window_bars < 20
            || r.eval_horizon < 1
            || r.eval_horizon >= r.window_bars
            || !r.head_quantile.is_finite()
            || r.head_quantile <= 0.0
            || r.head_quantile > 0.5
        {
            return Err(InvalidInput("invalid rolling factor set parameters".into()));
        }
        if s.secondary_set_id.is_some() || s.combine_op.is_some() {
            return Err(InvalidInput(
                "rolling factor set cannot specify secondary_set_id or combine_op".into(),
            ));
        }
        if s.parent_set_id.is_some() && r.auto_import_global {
            return Err(InvalidInput(
                "rolling factor set with parent_set_id requires auto_import_global=false".into(),
            ));
        }
    }
    if s.max_factors == Some(0) {
        return Err(InvalidInput("max_factors must be positive".into()));
    }
    if s.include_ids
        .iter()
        .chain(s.exclude_ids.iter())
        .any(|&id| id <= 0)
    {
        return Err(InvalidInput(
            "include_ids and exclude_ids must be positive integers".into(),
        ));
    }
    if let Some(src) = s
        .sources
        .iter()
        .chain(s.exclude_sources.iter())
        .copied()
        .find(|&src| !is_expr_source(src))
    {
        return Err(InvalidInput(format!(
            "factor set source filter only supports expr sources (manual, llm, gp), got '{src}'"
        )));
    }
    if s.sources.iter().any(|src| s.exclude_sources.contains(src)) {
        return Err(InvalidInput(
            "sources and exclude_sources cannot overlap".into(),
        ));
    }
    if s.sources.is_empty()
        && [FactorSource::Manual, FactorSource::Llm, FactorSource::Gp]
            .iter()
            .all(|src| s.exclude_sources.contains(src))
    {
        return Err(InvalidInput(
            "exclude_sources cannot exclude all expr factor sources".into(),
        ));
    }
    if s.include_field_groups
        .iter()
        .any(|g| s.exclude_field_groups.contains(g))
    {
        return Err(InvalidInput(
            "include_field_groups and exclude_field_groups cannot overlap".into(),
        ));
    }
    let resolved_quotas = s.resolved_field_group_quotas().map_err(InvalidInput)?;
    for (&group, quota) in &resolved_quotas {
        if quota.min > 0 && s.exclude_field_groups.contains(&group) {
            return Err(InvalidInput(format!(
                "field_group_quotas.{group} requires min={} but '{group}' is in exclude_field_groups",
                quota.min
            )));
        }
    }
    let study_end = validate_discovery_cap(study, s)?
        .filter(|_| !s.is_rolling())
        .map(|d| d.to_string());
    if s.is_rolling()
        && let Some(cap) = s.max_factors
    {
        let unique_includes: HashSet<i64> = s.include_ids.iter().copied().collect();
        if unique_includes.len() > cap {
            return Err(InvalidInput(format!(
                "rolling include_ids count ({}) exceeds max_factors ({cap})",
                unique_includes.len()
            )));
        }
    }
    if !s.include_ids.is_empty()
        && (study_end.is_some()
            || !s.sources.is_empty()
            || !s.exclude_sources.is_empty()
            || s.max_discovery_end_date.is_some()
            || !s.include_field_groups.is_empty()
            || !s.exclude_field_groups.is_empty()
            || !resolved_quotas.is_empty())
    {
        let max_wm_str = s.max_discovery_end_date.map(|d| d.to_string());
        // Static members must be visible before reporting their source, watermark or groups.
        let static_study =
            (!s.is_rolling() && !s.is_point_in_time() && s.max_abs_rank_corr.is_none())
                .then_some(sid);
        let mut stmt = db.prepare_cached(&format!(
            "SELECT f.source, f.discovery_end_date, f.field_groups_json FROM factors f
             WHERE f.id = ?1 AND (?2 IS NULL OR EXISTS (
                SELECT 1 FROM study_factors sf LEFT JOIN factor_curations c ON c.factor_id=sf.factor_id
                WHERE sf.study_id=?2 AND sf.factor_id=f.id AND {ELIGIBLE}))"
        ))?;
        let mut seen_includes = HashSet::new();
        let mut include_group_counts: BTreeMap<FieldGroup, usize> = BTreeMap::new();
        for &id in &s.include_ids {
            if !seen_includes.insert(id) {
                continue;
            }
            if let Some((raw_source, disc, fg_raw)) = stmt
                .query_row(params![id, static_study, scope(study)], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, Option<String>>(1)?,
                        r.get::<_, Option<String>>(2)?,
                    ))
                })
                .optional()?
            {
                let source: FactorSource = parse_stored(raw_source)?;
                if !s.allows_source(source) {
                    return Err(InvalidInput(format!(
                        "include_ids factor #{id} source '{source}' conflicts with factor set source filter"
                    )));
                }
                if !passes_max_watermark(disc.as_deref(), max_wm_str.as_deref()) {
                    return Err(InvalidInput(format!(
                        "include_ids factor #{id} violates max_discovery_end_date {}",
                        s.max_discovery_end_date.unwrap()
                    )));
                }
                if let (Some(end), Some(date)) = (&study_end, &disc)
                    && date > end
                {
                    return Err(InvalidInput(format!(
                        "include_ids factor #{id} discovery_end_date {date} exceeds current segment end {end}"
                    )));
                }
                let groups = parse_field_groups_json(fg_raw)?;
                if !s.allows_field_groups(&groups) {
                    return Err(InvalidInput(format!(
                        "include_ids factor #{id} field_groups {groups:?} conflicts with factor set field group filter"
                    )));
                }
                let mut seen_groups = 0u32;
                for &g in &groups {
                    let bit = 1u32 << (g as u8);
                    if seen_groups & bit != 0 {
                        continue;
                    }
                    seen_groups |= bit;
                    let count = include_group_counts.entry(g).or_insert(0);
                    *count = count.saturating_add(1);
                    if let Some(max) = resolved_quotas.get(&g).and_then(|q| q.max)
                        && *count > max
                    {
                        return Err(InvalidInput(format!(
                            "include_ids exceed field_group_quotas.{g} max ({max})"
                        )));
                    }
                }
            }
        }
    }
    if !s.include_ids.is_empty() && (!s.exclude_ids.is_empty() || !s.exclude_set_ids.is_empty()) {
        let excluded = expand_excluded_ids(db, s)?;
        let overlap: Vec<i64> = s
            .include_ids
            .iter()
            .copied()
            .filter(|id| excluded.contains(id))
            .collect();
        if !overlap.is_empty() {
            return Err(InvalidInput(format!(
                "include_ids conflicts with excluded factor IDs: {overlap:?}"
            )));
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
        s.round_trip_cost_bps,
        s.min_net_top5_excess_5d,
        s.min_net_top5_excess_10d,
    ]
    .into_iter()
    .flatten()
    .any(|x| !x.is_finite())
        || s.round_trip_cost_bps
            .is_some_and(|x| !(0.0..=1000.0).contains(&x))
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

fn load_best_evals(
    db: &Connection,
    s: &StudyRecord,
    eligible_pool: bool,
    discovery_end: Option<&str>,
    set_id: Option<i64>,
    stop: Option<&AtomicBool>,
) -> Result<HashMap<i64, EvalScalar>> {
    let preferred: Vec<i32> = [PhaseKind::FactorScreening, PhaseKind::FactorCombine]
        .into_iter()
        .filter_map(|k| s.phase_segment_seq(k))
        .collect();
    let end_bound = s.current_segment().and_then(|v| v.end_date.as_deref());
    let filter = if eligible_pool {
        format!(
            "AND a.factor_id IN (SELECT sf.factor_id FROM study_factors sf
            JOIN factors f ON f.id=sf.factor_id LEFT JOIN factor_curations c ON c.factor_id=f.id
            WHERE sf.study_id=?1 AND {})",
            static_eligible_sql("?6")
        )
    } else {
        "AND a.factor_id IN (SELECT factor_id FROM study_factor_set_current_items
            WHERE set_id IN (SELECT id FROM study_factor_sets WHERE study_id=?1 AND (?3 IS NULL OR id=?3)))".into()
    };
    let fee_bps = qsuite_factor_types::eval::normalize_fee_bps(s.fee_bps);
    let mut stmt = db.prepare(&format!(
        "SELECT a.factor_id, a.segment_seq, v.id, v.ir, v.fitness, v.rank_ic_mean, v.rank_ic_ir,
                v.ann_excess_return, v.two_sided_turnover, v.margin_bps, json_extract(v.detail_json, '$.research')
         FROM study_segment_evals a JOIN factor_evals v ON v.id=a.eval_id
         WHERE a.study_id=?1 AND a.segment_seq<=?4 AND (?2 IS NULL OR v.end_date<=?2)
           AND COALESCE(v.fee_bps, 0.0)=?5 {filter}"
    ))?;
    let mut rows = if eligible_pool {
        stmt.query(params![
            s.id,
            end_bound,
            scope(s),
            s.current_segment_seq,
            fee_bps,
            discovery_end
        ])?
    } else {
        stmt.query(params![
            s.id,
            end_bound,
            set_id,
            s.current_segment_seq,
            fee_bps
        ])?
    };
    let mut best: HashMap<i64, ((bool, i32), EvalScalar)> = HashMap::new();
    let mut n = 0usize;
    while let Some(r) = rows.next()? {
        if n.is_multiple_of(1024) {
            check_stop(stop)?;
        }
        n += 1;
        let fid: i64 = r.get(0)?;
        let seq: i32 = r.get(1)?;
        let rank = (preferred.contains(&seq), seq);
        let scalar = EvalScalar {
            eval_id: r.get(2)?,
            ir: r.get(3)?,
            fitness: r.get(4)?,
            rank_ic_mean: r.get(5)?,
            rank_ic_ir: r.get(6)?,
            ann_excess_return: r.get(7)?,
            two_sided_turnover: r.get(8)?,
            margin_bps: r.get(9)?,
            research: r
                .get::<_, Option<String>>(10)?
                .as_deref()
                .map(serde_json::from_str)
                .transpose()?
                .unwrap_or_default(),
        };
        match best.get_mut(&fid) {
            Some((prev_rank, prev_val)) if rank > *prev_rank => {
                *prev_rank = rank;
                *prev_val = scalar;
            }
            None => {
                best.insert(fid, (rank, scalar));
            }
            _ => {}
        }
    }
    Ok(best.into_iter().map(|(k, (_, v))| (k, v)).collect())
}

fn pool(
    db: &Connection,
    s: &StudyRecord,
    eligible_pool: bool,
    set_id: Option<i64>,
    stop: Option<&AtomicBool>,
) -> Result<Pool> {
    let discovery_end = if eligible_pool {
        study_discovery_end(s)?.map(|d| d.to_string())
    } else {
        None
    };
    let evals = load_best_evals(db, s, eligible_pool, discovery_end.as_deref(), set_id, stop)?;
    let filter = if eligible_pool {
        static_eligible_sql("?2")
    } else {
        "f.id IN (SELECT factor_id FROM study_factor_set_current_items
            WHERE set_id IN (SELECT id FROM study_factor_sets WHERE study_id=?1 AND (?2 IS NULL OR id=?2)))".to_owned()
    };
    let members = if eligible_pool {
        "study_factors sf JOIN factors f ON f.id=sf.factor_id AND sf.study_id=?1"
    } else {
        "factors f LEFT JOIN study_factors sf ON sf.factor_id=f.id AND sf.study_id=?1"
    };
    let mut stmt = db.prepare(&format!(
        "SELECT f.id,f.name,f.description,sf.status='accepted',c.rank_autocorr_1d,f.source,f.discovery_end_date,f.field_groups_json
        FROM {members} LEFT JOIN factor_curations c ON c.factor_id=f.id WHERE {filter}"
    ))?;
    let mut rows = if eligible_pool {
        stmt.query(params![s.id, discovery_end, scope(s)])?
    } else {
        stmt.query(params![s.id, set_id])?
    };
    let mut out = BTreeMap::new();
    let mut n = 0usize;
    while let Some(r) = rows.next()? {
        if n.is_multiple_of(1024) {
            check_stop(stop)?;
        }
        n += 1;
        let factor_id: i64 = r.get(0)?;
        let ev = evals.get(&factor_id).copied();
        let accepted: Option<bool> = r.get(3)?;
        let field_groups = parse_field_groups_json(r.get(7)?)?;
        out.insert(
            factor_id,
            PoolEntry {
                item: FactorSetItemSummary {
                    cne5: None,
                    factor_id,
                    name: r.get(1)?,
                    description: r.get(2)?,
                    field_groups,
                    research: ev.map(|e| e.research).unwrap_or_default(),
                    margin_bps: ev.and_then(|e| e.margin_bps),
                    ir: ev.and_then(|e| e.ir),
                    fitness: ev.and_then(|e| e.fitness),
                    rank_ic_mean: ev.and_then(|e| e.rank_ic_mean),
                    rank_ic_ir: ev.and_then(|e| e.rank_ic_ir),
                    ann_excess_return: ev.and_then(|e| e.ann_excess_return),
                    two_sided_turnover: ev.and_then(|e| e.two_sided_turnover),
                    rank_autocorr_1d: r.get(4)?,
                    positive_year_ratio: None,
                    folded_count: 0,
                    has_fingerprint: false,
                    active_slices: 0,
                    total_slices: 0,
                },
                eval_id: ev.map(|e| e.eval_id),
                attached: accepted.is_some(),
                accepted: accepted.unwrap_or(false),
                source: parse_stored(r.get(5)?)?,
                discovery_end_date: r.get(6)?,
            },
        );
    }
    Ok(out)
}

fn parse_positive_year_ratio(raw: &str) -> Option<f64> {
    let parsed: YearlyDetailSlice = serde_json::from_str(raw).ok()?;
    let mut total = 0usize;
    let mut positive = 0usize;
    for row in parsed.yearly_breakdown {
        if row.trading_days > 0 {
            total += 1;
            if row.ann_excess_return > 0.0 {
                positive += 1;
            }
        }
    }
    (total > 0).then_some(positive as f64 / total as f64)
}

fn load_positive_year_ratios(
    db: &Connection,
    mut eval_ids: Vec<i64>,
    stop: Option<&AtomicBool>,
) -> Result<HashMap<i64, f64>> {
    eval_ids.sort_unstable();
    eval_ids.dedup();
    let mut ratios = HashMap::with_capacity(eval_ids.len());
    for chunk in eval_ids.chunks(SQL_BATCH_SIZE) {
        check_stop(stop)?;
        let placeholders = vec!["?"; chunk.len()].join(",");
        let mut stmt = db.prepare_cached(&format!(
            "SELECT id, detail_json FROM factor_evals WHERE id IN ({placeholders})"
        ))?;
        for (idx, eid) in chunk.iter().enumerate() {
            stmt.raw_bind_parameter(idx + 1, eid)?;
        }
        let mut rows = stmt.raw_query();
        while let Some(r) = rows.next()? {
            let eid: i64 = r.get(0)?;
            let raw: String = r.get(1)?;
            if let Some(ratio) = parse_positive_year_ratio(&raw) {
                ratios.insert(eid, ratio);
            }
        }
    }
    Ok(ratios)
}

fn populate_positive_year_ratios(
    db: &Connection,
    items: &mut [FactorSetItemSummary],
    all: &Pool,
    stop: Option<&AtomicBool>,
) -> Result<()> {
    let eval_ids: Vec<i64> = items
        .iter()
        .filter(|i| i.positive_year_ratio.is_none())
        .filter_map(|i| all.get(&i.factor_id).and_then(|e| e.eval_id))
        .collect();
    if eval_ids.is_empty() {
        return Ok(());
    }
    let ratios = load_positive_year_ratios(db, eval_ids, stop)?;
    for item in items.iter_mut() {
        if item.positive_year_ratio.is_none()
            && let Some(eid) = all.get(&item.factor_id).and_then(|e| e.eval_id)
        {
            item.positive_year_ratio = ratios.get(&eid).copied();
        }
    }
    Ok(())
}

fn study_fingerprint_bounds(study: &StudyRecord) -> (&str, Option<&str>) {
    let min_start = study
        .segments
        .first()
        .map_or("", |seg| seg.start_date.as_str());
    let max_end = study
        .current_segment()
        .and_then(|seg| seg.end_date.as_deref());
    (min_start, max_end)
}

fn static_eligible_pool(
    db: &Connection,
    s: &StudyRecord,
    spec: &FactorSetFilterSpec,
    stop: Option<&AtomicBool>,
) -> Result<BTreeMap<i64, bool>> {
    let max_wm = spec.max_discovery_end_date.map(|d| d.to_string());
    let mut stmt = db.prepare(&format!(
        "SELECT f.id, sf.status='accepted', f.source, f.discovery_end_date, f.field_groups_json
        FROM study_factors sf JOIN factors f ON f.id=sf.factor_id
        LEFT JOIN factor_curations c ON c.factor_id=f.id WHERE sf.study_id=?1 AND {}",
        static_eligible_sql("?2")
    ))?;
    let discovery_end = study_discovery_end(s)?.map(|d| d.to_string());
    let mut rows = stmt.query(params![s.id, discovery_end, scope(s)])?;
    let mut out = BTreeMap::new();
    let mut n = 0usize;
    while let Some(r) = rows.next()? {
        if n.is_multiple_of(1024) {
            check_stop(stop)?;
        }
        n += 1;
        let source: FactorSource = parse_stored(r.get(2)?)?;
        let disc: Option<String> = r.get(3)?;
        let groups = parse_field_groups_json(r.get(4)?)?;
        if !spec.allows_source(source)
            || !spec.allows_field_groups(&groups)
            || !passes_max_watermark(disc.as_deref(), max_wm.as_deref())
        {
            continue;
        }
        out.insert(r.get(0)?, r.get(1)?);
    }
    Ok(out)
}

fn static_candidate_ids(
    db: &Connection,
    s: &FactorSetFilterSpec,
    eligible: &BTreeMap<i64, bool>,
) -> Result<BTreeSet<i64>> {
    let members = |id: Option<i64>| -> Result<BTreeSet<i64>> {
        let Some(id) = id else {
            if s.accepted_only {
                return Ok(eligible
                    .iter()
                    .filter_map(|(&fid, &acc)| acc.then_some(fid))
                    .collect());
            }
            return Ok(eligible.keys().copied().collect());
        };
        Ok(db
            .prepare("SELECT factor_id FROM study_factor_set_current_items WHERE set_id=?")?
            .query_map([id], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?)
    };
    let mut ids = if s.parent_set_id.is_none() && s.secondary_set_id.is_none() {
        eligible
            .iter()
            .filter_map(|(&fid, &acc)| (!s.accepted_only || acc).then_some(fid))
            .collect()
    } else {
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
        ids.retain(|id| eligible.get(id).is_some_and(|&acc| !s.accepted_only || acc));
        ids
    };
    let excluded: HashSet<_> = s.exclude_ids.iter().copied().collect();
    ids.retain(|id| !excluded.contains(id));
    for &id in &s.include_ids {
        if eligible
            .get(&id)
            .is_some_and(|&acc| !s.accepted_only || acc)
        {
            ids.insert(id);
        }
    }
    Ok(ids)
}

fn load_window_evals_by_hash_in(
    db: &Connection,
    eval_config_hash: &str,
    factor_ids: &[i64],
) -> Result<HashMap<i64, FactorSetItemSummary>> {
    if factor_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let mut out = HashMap::with_capacity(factor_ids.len());
    for chunk in factor_ids.chunks(SQL_BATCH_SIZE) {
        let placeholders = vec!["?"; chunk.len()].join(",");
        let mut stmt = db.prepare_cached(&format!(
            "SELECT f.id, f.name, f.description, v.ir, v.fitness, v.rank_ic_mean, v.rank_ic_ir,
                    v.ann_excess_return, v.two_sided_turnover, v.margin_bps, v.detail_json,
                    f.field_groups_json
             FROM factor_evals v JOIN factors f ON f.id=v.factor_id
             WHERE v.eval_config_hash=?1 AND v.factor_id IN ({placeholders})"
        ))?;
        stmt.raw_bind_parameter(1, eval_config_hash)?;
        for (idx, fid) in chunk.iter().enumerate() {
            stmt.raw_bind_parameter(idx + 2, fid)?;
        }
        let mut rows = stmt.raw_query();
        while let Some(r) = rows.next()? {
            let factor_id: i64 = r.get(0)?;
            let raw_detail: String = r.get(10)?;
            let field_groups = parse_field_groups_json(r.get(11)?)?;
            let research: ResearchMetrics = {
                #[derive(Deserialize)]
                struct Slice {
                    research: Option<ResearchMetrics>,
                }
                serde_json::from_str::<Slice>(&raw_detail)
                    .ok()
                    .and_then(|s| s.research)
                    .unwrap_or_default()
            };
            let positive_year_ratio = parse_positive_year_ratio(&raw_detail);
            out.insert(
                factor_id,
                FactorSetItemSummary {
                    cne5: None,
                    factor_id,
                    name: r.get(1)?,
                    description: r.get(2)?,
                    field_groups,
                    rank_autocorr_1d: research.rank_autocorr_1d,
                    research,
                    margin_bps: r.get(9)?,
                    ir: r.get(3)?,
                    fitness: r.get(4)?,
                    rank_ic_mean: r.get(5)?,
                    rank_ic_ir: r.get(6)?,
                    ann_excess_return: r.get(7)?,
                    two_sided_turnover: r.get(8)?,
                    positive_year_ratio,
                    folded_count: 0,
                    has_fingerprint: false,
                    active_slices: 0,
                    total_slices: 0,
                },
            );
        }
    }
    Ok(out)
}

fn scoped_window_fingerprints(
    db: &Connection,
    eval_hash: &str,
    items: &mut [FactorSetItemSummary],
) -> Result<()> {
    if items.is_empty() {
        return Ok(());
    }
    let hash =
        qsuite_factor_types::eval::FingerprintConfig::default().scoped_window_hash(eval_hash);
    let ids = items.iter().map(|item| item.factor_id).collect::<Vec<_>>();
    let mut stmt = db.prepare_cached(
        "SELECT factor_id FROM factor_fingerprints
         WHERE fp_config_hash=?1 AND factor_id IN (SELECT value FROM json_each(?2))
           AND sample_days>0 AND security_count>0",
    )?;
    let matches = stmt
        .query_map(params![hash, serde_json::to_string(&ids)?], |r| r.get(0))?
        .collect::<rusqlite::Result<HashSet<i64>>>()?;
    for item in items {
        item.has_fingerprint = matches.contains(&item.factor_id);
    }
    Ok(())
}

fn populate_has_fingerprint_bounded(
    db: &Connection,
    study: &StudyRecord,
    neutralize: &str,
    min_start: &str,
    max_end: Option<&str>,
    items: &mut [FactorSetItemSummary],
    stop: Option<&AtomicBool>,
) -> Result<()> {
    if items.is_empty() {
        return Ok(());
    }
    let ids: Vec<i64> = items.iter().map(|i| i.factor_id).collect();
    let mut present: HashSet<i64> = HashSet::with_capacity(ids.len());
    for chunk in ids.chunks(SQL_BATCH_SIZE) {
        check_stop(stop)?;
        let placeholders = vec!["?"; chunk.len()].join(",");
        let mut stmt = db.prepare_cached(&format!(
            "SELECT DISTINCT factor_id FROM factor_fingerprints
             WHERE universe = ?1
               AND neutralize = ?2
               AND start_date >= ?3
               AND (?4 IS NULL OR end_date <= ?4)
               AND sample_days > 0
               AND security_count > 0
               AND factor_id IN ({placeholders})"
        ))?;
        stmt.raw_bind_parameter(1, &study.universe)?;
        stmt.raw_bind_parameter(2, neutralize)?;
        stmt.raw_bind_parameter(3, min_start)?;
        stmt.raw_bind_parameter(4, max_end)?;
        for (idx, fid) in chunk.iter().enumerate() {
            stmt.raw_bind_parameter(idx + 5, fid)?;
        }
        let mut rows = stmt.raw_query();
        while let Some(r) = rows.next()? {
            present.insert(r.get(0)?);
        }
    }
    for item in items.iter_mut() {
        item.has_fingerprint = present.contains(&item.factor_id);
    }
    Ok(())
}

fn populate_has_fingerprint(
    db: &Connection,
    study: &StudyRecord,
    neutralize: &str,
    items: &mut [FactorSetItemSummary],
    stop: Option<&AtomicBool>,
) -> Result<()> {
    let (min_start, max_end) = study_fingerprint_bounds(study);
    populate_has_fingerprint_bounded(db, study, neutralize, min_start, max_end, items, stop)
}

pub fn passes_factor_set_scalar_for_study(
    i: &FactorSetItemSummary,
    s: &FactorSetFilterSpec,
    periods_per_year: f64,
    study_fee_bps: f64,
) -> bool {
    scalar_filter_violation(i, s, periods_per_year, study_fee_bps).is_none()
}

fn scalar_filter_violation(
    i: &FactorSetItemSummary,
    s: &FactorSetFilterSpec,
    periods_per_year: f64,
    study_fee_bps: f64,
) -> Option<&'static str> {
    let cost_bps = s.effective_round_trip_cost_bps(study_fee_bps);
    let net_5d = net_head_excess(
        i.research.top5_ann_excess_5d,
        i.research.top5_one_sided_turnover_5d,
        5,
        cost_bps,
        periods_per_year,
    );
    let net_10d = net_head_excess(
        i.research.top5_ann_excess_10d,
        i.research.top5_one_sided_turnover_10d,
        10,
        cost_bps,
        periods_per_year,
    );
    for (key, value, min) in [
        ("min_ir", i.ir, s.min_ir),
        ("min_fitness", i.fitness, s.min_fitness),
        (
            "min_abs_rank_ic",
            i.rank_ic_mean.map(f64::abs),
            s.min_abs_rank_ic,
        ),
        (
            "min_two_sided_turnover",
            i.two_sided_turnover,
            s.min_two_sided_turnover,
        ),
        ("min_autocorr", i.rank_autocorr_1d, s.min_autocorr),
        ("min_net_top5_excess_5d", net_5d, s.min_net_top5_excess_5d),
        (
            "min_net_top5_excess_10d",
            net_10d,
            s.min_net_top5_excess_10d,
        ),
    ] {
        if value >= min {
            continue;
        }
        return Some(key);
    }
    for b in s.research.bounds(&i.research, i.margin_bps) {
        if !b.value.is_some_and(|v| {
            let v = if b.absolute { v.abs() } else { v };
            if b.upper { v <= b.limit } else { v >= b.limit }
        }) {
            return Some(b.key);
        }
    }
    if s.max_two_sided_turnover
        .is_some_and(|max| !i.two_sided_turnover.is_some_and(|x| x <= max))
    {
        return Some("max_two_sided_turnover");
    }
    if s.max_autocorr
        .is_some_and(|max| !i.rank_autocorr_1d.is_some_and(|x| x <= max))
    {
        return Some("max_autocorr");
    }
    None
}

pub fn passes_factor_set_scalar_with_ann(
    i: &FactorSetItemSummary,
    s: &FactorSetFilterSpec,
    periods_per_year: f64,
) -> bool {
    passes_factor_set_scalar_for_study(i, s, periods_per_year, 0.0)
}

pub fn passes_factor_set_scalar(i: &FactorSetItemSummary, s: &FactorSetFilterSpec) -> bool {
    passes_factor_set_scalar_with_ann(i, s, 242.0)
}

/// Data-hygiene and tradability hard constraints applied to incumbent retention.
///
/// Each configured bound is fail-closed: missing or NaN metrics reject the item.
pub fn passes_factor_set_incumbent_hygiene(
    i: &FactorSetItemSummary,
    s: &FactorSetFilterSpec,
) -> bool {
    s.research
        .min_coverage
        .is_none_or(|min| i.research.coverage.is_some_and(|v| v >= min))
        && s.research
            .max_tie_ratio
            .is_none_or(|max| i.research.tie_ratio.is_some_and(|v| v <= max))
        && s.min_two_sided_turnover
            .is_none_or(|min| i.two_sided_turnover.is_some_and(|v| v >= min))
        && s.max_two_sided_turnover
            .is_none_or(|max| i.two_sided_turnover.is_some_and(|v| v <= max))
        && s.min_autocorr
            .is_none_or(|min| i.rank_autocorr_1d.is_some_and(|v| v >= min))
        && s.max_autocorr
            .is_none_or(|max| i.rank_autocorr_1d.is_some_and(|v| v <= max))
        && s.research
            .bounds(&i.research, i.margin_bps)
            .filter(|b| matches!(b.field, "corr_size" | "corr_liq" | "corr_vol"))
            .all(|b| {
                b.value.is_some_and(|v| {
                    let v = if b.absolute { v.abs() } else { v };
                    if b.upper { v <= b.limit } else { v >= b.limit }
                })
            })
}

pub fn sort_factor_set_items_with_ann(
    items: &mut [FactorSetItemSummary],
    priority: FactorSetPriority,
    round_trip_cost_bps: f64,
    periods_per_year: f64,
    custom_horizon: usize,
) {
    let score = |i: &FactorSetItemSummary| {
        let value =
            priority.score_with_ann(i, round_trip_cost_bps, periods_per_year, custom_horizon)?;
        Some(if priority == FactorSetPriority::LowTurnover {
            -value
        } else {
            value
        })
    };
    items.sort_unstable_by(|a, b| {
        score(b)
            .partial_cmp(&score(a))
            .unwrap_or(std::cmp::Ordering::Equal)
            .then(a.factor_id.cmp(&b.factor_id))
    });
}

pub fn sort_factor_set_items(
    items: &mut [FactorSetItemSummary],
    priority: FactorSetPriority,
    round_trip_cost_bps: f64,
) {
    sort_factor_set_items_with_ann(items, priority, round_trip_cost_bps, 242.0, 10);
}

fn sort_for_study(
    items: &mut [FactorSetItemSummary],
    study: &StudyRecord,
    s: &FactorSetFilterSpec,
) {
    let ann = qsuite_factor_types::eval::annualization_periods(
        study
            .market_domain()
            .unwrap_or(qsuite_core::MarketDomain::CnA),
        study
            .bar_interval_typed()
            .unwrap_or(qsuite_core::BarInterval::D1),
    );
    let custom_h = s.rolling.as_ref().map_or(10, |r| r.eval_horizon);
    sort_factor_set_items_with_ann(
        items,
        s.sort_by,
        s.effective_round_trip_cost_bps(study.fee_bps),
        ann,
        custom_h,
    );
}

fn mean(
    items: &[FactorSetItemSummary],
    f: fn(&FactorSetItemSummary) -> Option<f64>,
) -> Option<f64> {
    let (sum, n) = items
        .iter()
        .filter_map(f)
        .fold((0., 0usize), |(sum, n), x| (sum + x, n + 1));
    (n > 0).then_some(sum / n as f64)
}

fn summarize_cycle_mix(items: &[FactorSetItemSummary]) -> Option<String> {
    let mut fast = 0usize;
    let mut mid = 0usize;
    let mut slow = 0usize;
    for item in items {
        if let Some(ac) = item.rank_autocorr_1d {
            if ac >= 0.7 {
                slow += 1;
            } else if ac <= 0.5 {
                fast += 1;
            } else {
                mid += 1;
            }
        } else if let Some(to) = item.two_sided_turnover {
            if to <= 0.4 {
                slow += 1;
            } else if to >= 0.8 {
                fast += 1;
            } else {
                mid += 1;
            }
        }
    }
    (fast + mid + slow > 0).then(|| format!("快 {fast} / 中 {mid} / 慢 {slow}"))
}

fn expand_excluded_ids(db: &Connection, s: &FactorSetFilterSpec) -> Result<HashSet<i64>> {
    let mut excluded: HashSet<i64> = s.exclude_ids.iter().copied().collect();
    if !s.exclude_set_ids.is_empty() {
        let mut stmt = db.prepare_cached(
            "SELECT factor_id FROM study_factor_set_current_items WHERE set_id = ?",
        )?;
        for &set_id in &s.exclude_set_ids {
            let rows = stmt.query_map([set_id], |r| r.get::<_, i64>(0))?;
            for row in rows {
                excluded.insert(row?);
            }
        }
    }
    Ok(excluded)
}

fn study_periods_per_year(study: &StudyRecord) -> Result<f64> {
    Ok(qsuite_factor_types::eval::annualization_periods(
        study.market_domain().map_err(FactorServiceError::Storage)?,
        study
            .bar_interval_typed()
            .map_err(FactorServiceError::Storage)?,
    ))
}

fn scalar_items(
    db: &Connection,
    study: &StudyRecord,
    s: &FactorSetFilterSpec,
    all: &Pool,
    stop: Option<&AtomicBool>,
) -> Result<(usize, Vec<FactorSetItemSummary>)> {
    let ann = study_periods_per_year(study)?;
    let members = |id: Option<i64>| -> Result<BTreeSet<i64>> {
        let Some(id) = id else {
            return Ok(all
                .iter()
                .filter_map(|(&fid, e)| (!s.accepted_only || e.accepted).then_some(fid))
                .collect());
        };
        Ok(db
            .prepare("SELECT factor_id FROM study_factor_set_current_items WHERE set_id=?")?
            .query_map([id], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?)
    };
    check_stop(stop)?;
    let max_wm = s.max_discovery_end_date.map(|d| d.to_string());
    let mut items: Vec<_> = if s.parent_set_id.is_none() && s.secondary_set_id.is_none() {
        all.values()
            .filter(|e| entry_passes_filters(e, s, max_wm.as_deref()))
            .map(|e| e.item.clone())
            .collect()
    } else {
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
        ids.iter()
            .filter_map(|id| {
                all.get(id)
                    .filter(|e| entry_passes_filters(e, s, max_wm.as_deref()))
                    .map(|e| e.item.clone())
            })
            .collect()
    };
    let source_count = items.len();
    items.retain(|i| passes_factor_set_scalar_for_study(i, s, ann, study.fee_bps));
    if let Some(min_pyr) = s.min_positive_year_ratio {
        populate_positive_year_ratios(db, &mut items, all, stop)?;
        items.retain(|i| i.positive_year_ratio.is_some_and(|v| v >= min_pyr));
    }
    Ok((source_count, items))
}

fn rank_static_candidates(
    items: &mut Vec<FactorSetItemSummary>,
    study: &StudyRecord,
    s: &FactorSetFilterSpec,
    all: &Pool,
    excluded: &HashSet<i64>,
    db: &Connection,
    window: Option<&Cne5Window>,
) -> Result<Option<Cne5Selection>> {
    if !excluded.is_empty() {
        items.retain(|i| !excluded.contains(&i.factor_id));
    }
    if !s.include_ids.is_empty() {
        let max_wm = s.max_discovery_end_date.map(|d| d.to_string());
        let mut seen: HashSet<_> = items.iter().map(|i| i.factor_id).collect();
        for id in &s.include_ids {
            if seen.insert(*id)
                && let Some(e) = all
                    .get(id)
                    .filter(|e| entry_passes_filters(e, s, max_wm.as_deref()))
            {
                items.push(e.item.clone());
            }
        }
    }
    let selection = screening::screen_set(db, study, s, window, items, false)?;
    sort_for_study(items, study, s);
    Ok(selection)
}

fn select_static_members(
    items: &[FactorSetItemSummary],
    spec: &FactorSetFilterSpec,
) -> Result<(BTreeSet<i64>, Vec<FieldGroupQuotaShortfall>)> {
    // Exact mode ranks includes with all other candidates. Only eligible, distinct
    // non-exact includes reserve seats, even when there are no group quotas.
    let mut preselected = Vec::new();
    if !spec.exact_orthogonal
        && !spec.include_ids.is_empty()
        && (spec.max_factors.is_some() || !spec.field_group_quotas.is_empty())
    {
        let included: HashSet<_> = spec.include_ids.iter().copied().collect();
        preselected.extend(
            items
                .iter()
                .enumerate()
                .filter_map(|(idx, item)| included.contains(&item.factor_id).then_some(idx)),
        );
        if let Some(cap) = spec.max_factors
            && preselected.len() > cap
        {
            return Err(InvalidInput(format!(
                "include_ids count ({}) exceeds max_factors ({cap})",
                preselected.len()
            )));
        }
    }
    if spec.field_group_quotas.is_empty() && preselected.is_empty() {
        let limit = spec.max_factors.unwrap_or(items.len());
        let ids = items.iter().take(limit).map(|i| i.factor_id).collect();
        return Ok((ids, Vec::new()));
    }
    let (picked, shortfalls) = select_indices_with_quotas(
        items,
        |item| &item.field_groups,
        &preselected,
        spec.resolved_field_group_quotas().map_err(InvalidInput)?,
        spec.max_factors,
    );
    let ids = picked.into_iter().map(|idx| items[idx].factor_id).collect();
    Ok((ids, shortfalls))
}

fn evaluate_set(
    db: &Connection,
    study: &StudyRecord,
    s: &FactorSetFilterSpec,
    all: &Pool,
    stop: Option<&AtomicBool>,
    window: Option<&Cne5Window>,
) -> Result<FactorSetPreview> {
    let (source_count, mut items) = scalar_items(db, study, s, all, stop)?;
    let metric_passed_count = items.len();
    let excluded = expand_excluded_ids(db, s)?;
    let cne5 = rank_static_candidates(&mut items, study, s, all, &excluded, db, window)?;
    let metric_passed_count = if cne5.is_some() {
        items.len()
    } else {
        metric_passed_count
    };

    let selected_count = items.len();
    let field_group_counts = count_field_groups(items.iter().map(|i| i.field_groups.as_slice()));
    let mean_ir = mean(&items, |i| i.ir);
    let mean_fitness = mean(&items, |i| i.fitness);
    let mean_turnover = mean(&items, |i| i.two_sided_turnover);
    let mean_autocorr = mean(&items, |i| i.rank_autocorr_1d);
    let cycle_mix = summarize_cycle_mix(&items);

    let items_truncated = items.len() > PREVIEW_ITEMS_LIMIT;
    items.truncate(PREVIEW_ITEMS_LIMIT);
    populate_positive_year_ratios(db, &mut items, all, stop)?;
    let effective_neutralize = s
        .neutralize
        .map(|m| m.to_string())
        .unwrap_or_else(|| study.neutralize.clone());
    populate_has_fingerprint(db, study, &effective_neutralize, &mut items, stop)?;
    Ok(FactorSetPreview {
        cne5_coverage: cne5.map(|c| c.coverage),
        source_count,
        metric_passed_count,
        missing_fingerprint_count: 0,
        corr_folded_count: 0,
        selected_count,
        items_truncated,
        cycle_mix,
        mean_ir,
        mean_fitness,
        mean_turnover,
        mean_autocorr,
        field_group_counts,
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

enum SetView {
    List,
    Detail(i64),
    GruInputs(i64),
}

fn records(
    db: &Connection,
    study: &StudyRecord,
    view: SetView,
) -> Result<Vec<StudyFactorSetDetail>> {
    let id = match view {
        SetView::List => None,
        SetView::Detail(id) | SetView::GruInputs(id) => Some(id),
    };
    let mut stmt = db.prepare("SELECT s.*,p.name AS parent_name,b.name AS secondary_name,m.name AS model_name,
 t.task_id,t.status,t.stage,t.progress_done,t.progress_total,t.error_message,coalesce(v.segment_seq,fst.segment_seq) AS build_segment_seq,
 v.version AS snapshot_version, json_extract(v.options_json,'$.source_arena_ids') AS source_arena_ids,
 (SELECT COUNT(*) FROM study_factor_set_slices WHERE set_id=s.id) AS slice_count,
 (SELECT eval_config_hash FROM study_factor_set_slices WHERE set_id=s.id ORDER BY slice_seq DESC LIMIT 1) AS last_slice_hash
 FROM study_factor_sets s
 LEFT JOIN study_factor_set_arena_versions v ON v.set_id=s.id AND v.version=(
     SELECT MAX(av.version) FROM study_factor_set_arena_versions av WHERE av.set_id=s.id)
 LEFT JOIN study_factor_set_tasks fst ON fst.task_id=(SELECT task_id FROM study_factor_set_tasks WHERE set_id=s.id ORDER BY task_id DESC LIMIT 1)
 LEFT JOIN tasks t ON t.task_id=fst.task_id
 LEFT JOIN study_factor_sets p ON p.id=s.parent_set_id LEFT JOIN study_factor_sets b ON b.id=s.secondary_set_id
 LEFT JOIN factors m ON m.id=s.source_model_id WHERE s.study_id=?1 AND (?2 IS NULL OR s.id=?2) ORDER BY s.id DESC")?;
    let mut rows = stmt.query(params![study.id, id])?;
    let mut result = Vec::new();
    let all = pool(db, study, false, id, None)?;
    let mut members = db.prepare(
        "SELECT factor_id,folded_count,active_slices,total_slices FROM study_factor_set_current_items WHERE set_id=?",
    )?;
    while let Some(r) = rows.next()? {
        let include_items = id.is_some();
        let id: i64 = r.get("id")?;
        let mut spec: FactorSetFilterSpec =
            serde_json::from_str(&r.get::<_, String>("spec_json")?)?;
        // Older continuations left the set hash at the initial build. Only a
        // published slice can identify the window for the entire rolling union.
        // GRU freezes channel order during the combine phase, before any
        // continuation. Its build hash can include a trailing empty window.
        let eval_hash: Option<String> =
            if spec.is_rolling() && !matches!(view, SetView::GruInputs(_)) {
                r.get("last_slice_hash")?
            } else {
                r.get("eval_config_hash")?
            };
        spec.parent_set_id = r.get("parent_set_id")?;
        spec.secondary_set_id = r.get("secondary_set_id")?;
        let mut member_rows = Vec::new();
        let mut entries = members.query([id])?;
        while let Some(entry) = entries.next()? {
            member_rows.push((
                entry.get::<_, i64>(0)?,
                entry.get::<_, usize>(1)?,
                entry.get::<_, usize>(2)?,
                entry.get::<_, usize>(3)?,
            ));
        }
        let mut items = Vec::with_capacity(member_rows.len());
        let snapshot_version: Option<i64> = r.get("snapshot_version")?;
        let mut unattached_ids = Vec::new();
        if let Some(ref hash) = eval_hash {
            let member_ids: Vec<i64> = member_rows.iter().map(|&(fid, _, _, _)| fid).collect();
            let window_map = load_window_evals_by_hash_in(db, hash, &member_ids)?;
            let mut missing_ids = Vec::new();
            for &(fid, folded, active_slices, total_slices) in &member_rows {
                if let Some(mut item) = window_map.get(&fid).cloned() {
                    item.folded_count = folded;
                    item.active_slices = active_slices;
                    item.total_slices = total_slices;
                    items.push(item);
                } else {
                    missing_ids.push((fid, folded, active_slices, total_slices));
                }
            }
            if !missing_ids.is_empty() {
                for (fid, folded, active_slices, total_slices) in missing_ids {
                    if let Some((name, desc, fg_raw)) = db
                        .query_row(
                            "SELECT name, description, field_groups_json FROM factors WHERE id=?",
                            [fid],
                            |row| {
                                Ok((
                                    row.get::<_, Option<String>>(0)?,
                                    row.get::<_, Option<String>>(1)?,
                                    row.get::<_, Option<String>>(2)?,
                                ))
                            },
                        )
                        .optional()?
                    {
                        items.push(FactorSetItemSummary {
                            cne5: None,
                            factor_id: fid,
                            name,
                            description: desc,
                            field_groups: parse_field_groups_json(fg_raw)?,
                            research: ResearchMetrics::default(),
                            margin_bps: None,
                            ir: None,
                            fitness: None,
                            rank_ic_mean: None,
                            rank_ic_ir: None,
                            ann_excess_return: None,
                            two_sided_turnover: None,
                            rank_autocorr_1d: None,
                            positive_year_ratio: None,
                            folded_count: folded,
                            has_fingerprint: false,
                            active_slices,
                            total_slices,
                        });
                    }
                }
            }
            if include_items && spec.scope_universe.is_some() {
                scoped_window_fingerprints(db, hash, &mut items)?;
                sort_for_study(&mut items, study, &spec);
            } else if include_items {
                let effective_neutralize = spec
                    .neutralize
                    .map(|m| m.to_string())
                    .unwrap_or_else(|| study.neutralize.clone());
                let bounds: Option<(String, String)> = db
                    .query_row(
                        "SELECT start_date, end_date FROM factor_evals WHERE eval_config_hash=? LIMIT 1",
                        [hash],
                        |row| Ok((row.get(0)?, row.get(1)?)),
                    )
                    .optional()?;
                if let Some((start_d, end_d)) = bounds {
                    populate_has_fingerprint_bounded(
                        db,
                        study,
                        &effective_neutralize,
                        &start_d,
                        Some(end_d.as_str()),
                        &mut items,
                        None,
                    )?;
                }
                sort_for_study(&mut items, study, &spec);
            }
        } else if !spec.is_rolling() && spec.scope_universe.is_none() {
            for (fid, folded, active_slices, total_slices) in member_rows {
                if let Some(pool_entry) = all.get(&fid) {
                    if !pool_entry.attached {
                        if snapshot_version.is_none() {
                            continue;
                        }
                        if include_items {
                            unattached_ids.push(fid);
                        }
                    }
                    let mut item = pool_entry.item.clone();
                    item.folded_count = folded;
                    item.active_slices = active_slices;
                    item.total_slices = total_slices;
                    items.push(item);
                }
            }
            if include_items {
                let effective_neutralize = spec
                    .neutralize
                    .map(|m| m.to_string())
                    .unwrap_or_else(|| study.neutralize.clone());
                populate_positive_year_ratios(db, &mut items, &all, None)?;
                populate_has_fingerprint(db, study, &effective_neutralize, &mut items, None)?;
                sort_for_study(&mut items, study, &spec);
            }
        }
        let status = readiness(r.get("status")?);
        let set = StudyFactorSetRecord {
            status,
            build_task_id: r.get("task_id")?,
            build_stage: r.get("stage")?,
            progress_done: r
                .get::<_, Option<i64>>("progress_done")?
                .unwrap_or_default()
                .max(0) as usize,
            progress_total: r
                .get::<_, Option<i64>>("progress_total")?
                .map(|n| n.max(0) as usize),
            error_message: r.get("error_message")?,
            id,
            study_id: study.id,
            name: r.get("name")?,
            description: r.get("description")?,
            tags: r
                .get::<_, Option<String>>("tags_json")
                .unwrap_or(None)
                .and_then(|raw| serde_json::from_str::<Vec<String>>(&raw).ok())
                .unwrap_or_default(),
            archived_at: r.get("archived_at").unwrap_or(None),
            source_kind: parse_stored(r.get("source_kind")?)?,
            snapshot_version,
            source_arena_ids: r
                .get::<_, Option<String>>("source_arena_ids")?
                .map(|raw| serde_json::from_str(&raw))
                .transpose()?
                .unwrap_or_default(),
            parent_set_id: spec.parent_set_id,
            secondary_set_id: spec.secondary_set_id,
            parent_set_name: r.get("parent_name")?,
            secondary_set_name: r.get("secondary_name")?,
            source_seed_run_id: r.get("source_seed_run_id")?,
            segment_seq: r
                .get::<_, Option<i32>>("build_segment_seq")?
                .or(Some(study.current_segment_seq)),
            folded_count: items.iter().map(|i| i.folded_count).sum(),
            source_model_id: r.get("source_model_id")?,
            source_model_name: r.get("model_name")?,
            spec,
            factor_count: if status == FactorSetStatus::Ready {
                items.len()
            } else {
                r.get("factor_count")?
            },
            slice_count: r.get::<_, i64>("slice_count")?.max(0) as usize,
            mean_ir: mean(&items, |i| i.ir),
            mean_fitness: mean(&items, |i| i.fitness),
            mean_turnover: mean(&items, |i| i.two_sided_turnover),
            mean_autocorr: mean(&items, |i| i.rank_autocorr_1d),
            created_at: r.get("created_at")?,
            updated_at: r.get("updated_at")?,
        };
        let field_group_counts = if include_items {
            count_field_groups(items.iter().map(|i| i.field_groups.as_slice()))
        } else {
            BTreeMap::new()
        };
        let quota_shortfalls = parse_shortfalls_json(r.get("quota_shortfalls_json")?)?;
        if !include_items {
            items = Vec::new();
        }
        let slices = if include_items && set.spec.is_rolling() {
            load_factor_set_slices_in(db, id)?
        } else {
            Vec::new()
        };
        let selection: Option<Cne5Selection> =
            if include_items && set.spec.uses_cne5() && !set.spec.is_rolling() {
                r.get::<_, Option<String>>("cne5_json")?
                    .as_deref()
                    .map(serde_json::from_str)
                    .transpose()?
            } else {
                None
            };
        if let Some(c) = &selection {
            for item in &mut items {
                item.cne5 = c.members.get(&item.factor_id).copied();
            }
            sort_for_study(&mut items, study, &set.spec);
        }
        let task_id = set.build_task_id;
        result.push(StudyFactorSetDetail {
            cne5_coverage: selection.as_ref().map(|c| c.coverage),
            cne5_summary: selection.map(|c| c.summary),
            set,
            task_id,
            factor_ids: items.iter().map(|i| i.factor_id).collect(),
            unattached_ids,
            field_group_counts,
            quota_shortfalls,
            items,
            slices,
        });
    }
    Ok(result)
}

pub(super) fn gru_input_detail(
    db: &Connection,
    study: &StudyRecord,
    id: i64,
) -> Result<StudyFactorSetDetail> {
    records(db, study, SetView::GruInputs(id))?
        .pop()
        .ok_or_else(|| NotFound(format!("set #{id}")))
}

fn detail(db: &Connection, study: &StudyRecord, id: i64) -> Result<StudyFactorSetDetail> {
    records(db, study, SetView::Detail(id))?
        .pop()
        .ok_or_else(|| NotFound(format!("set #{id}")))
}

impl FactorService {
    pub fn preview_study_factor_set(
        &self,
        target: Option<&str>,
        spec: &FactorSetFilterSpec,
    ) -> Result<FactorSetPreview> {
        self.preview_study_factor_set_cancellable(target, spec, None)
    }

    pub fn preview_study_factor_set_cancellable(
        &self,
        target: Option<&str>,
        spec: &FactorSetFilterSpec,
        stop: Option<&AtomicBool>,
    ) -> Result<FactorSetPreview> {
        let mut db = self.initialized_reader()?;
        let tx = db.transaction()?;
        let study = resolve(&tx, target)?;
        if spec.scope_universe.is_some() {
            return Err(InvalidInput(
                "spec.scope_universe does not support synchronous preview; use factor-set create --wait".into(),
            ));
        }
        if spec.parent_snapshot_version.is_some() {
            return Err(InvalidInput(
                "parent_snapshot_version is assigned by the server".into(),
            ));
        }
        if spec.is_point_in_time() {
            return Err(InvalidInput(
                "point-in-time factor set preview is not supported; use factor-set create with --wait".into(),
            ));
        }
        if spec.is_rolling() {
            return Err(InvalidInput(
                "rolling factor set preview is not supported; use factor-set create with --wait"
                    .into(),
            ));
        }
        validate_neutralize_for_study(&study, spec)?;
        if effective_neutralize_override(&study, spec).is_some() {
            return Err(InvalidInput(
                "neutralize override preview is not supported; use factor-set create with --wait"
                    .into(),
            ));
        }
        validate(&tx, &study, spec)?;
        let all = pool(&tx, &study, true, None, stop)?;
        evaluate_set(&tx, &study, spec, &all, stop, self.cne5_window.as_ref())
    }

    pub fn list_study_factor_sets(&self, study_id: i64) -> Result<Vec<StudyFactorSetRecord>> {
        self.list_study_factor_sets_with_meta(study_id, &[], true)
    }

    pub fn list_study_factor_sets_with_meta(
        &self,
        study_id: i64,
        tags: &[String],
        include_archived: bool,
    ) -> Result<Vec<StudyFactorSetRecord>> {
        let norm_tags = qsuite_core::meta::normalize_tags(tags).map_err(InvalidInput)?;
        let mut db = self.initialized_reader()?;
        let tx = db.transaction()?;
        Ok(
            records(&tx, &load_study(&tx, Some(study_id))?, SetView::List)?
                .into_iter()
                .map(|d| d.set)
                .filter(|s| include_archived || s.archived_at.is_none())
                .filter(|s| norm_tags.is_empty() || norm_tags.iter().all(|t| s.tags.contains(t)))
                .collect(),
        )
    }

    pub fn list_study_factor_sets_page(
        &self,
        study_id: i64,
        status: Option<FactorSetStatus>,
        query: Option<&str>,
        limit: usize,
        offset: usize,
    ) -> Result<StudyFactorSetPage> {
        self.list_study_factor_sets_page_with_meta(
            study_id,
            status,
            query,
            &[],
            true,
            limit,
            offset,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn list_study_factor_sets_page_with_meta(
        &self,
        study_id: i64,
        status: Option<FactorSetStatus>,
        query: Option<&str>,
        tags: &[String],
        include_archived: bool,
        limit: usize,
        offset: usize,
    ) -> Result<StudyFactorSetPage> {
        let norm_tags = qsuite_core::meta::normalize_tags(tags).map_err(InvalidInput)?;
        let mut db = self.initialized_reader()?;
        let tx = db.transaction()?;
        let study = load_study(&tx, Some(study_id))?;
        let needle = query
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.to_ascii_lowercase());
        let mut filtered: Vec<StudyFactorSetRecord> = records(&tx, &study, SetView::List)?
            .into_iter()
            .map(|d| d.set)
            .filter(|s| status.is_none_or(|st| s.status == st))
            .filter(|s| include_archived || s.archived_at.is_none())
            .filter(|s| norm_tags.is_empty() || norm_tags.iter().all(|t| s.tags.contains(t)))
            .filter(|s| {
                needle.as_deref().is_none_or(|q| {
                    s.name.to_ascii_lowercase().contains(q)
                        || s.id.to_string() == q
                        || s.description
                            .as_deref()
                            .is_some_and(|d| d.to_ascii_lowercase().contains(q))
                })
            })
            .collect();
        let total = filtered.len();
        let items = if offset >= total {
            Vec::new()
        } else {
            filtered
                .drain(offset..total.min(offset.saturating_add(limit)))
                .collect()
        };
        Ok(StudyFactorSetPage {
            items,
            total,
            limit,
            offset,
        })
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

    pub fn get_study_factor_set_slice(
        &self,
        target: Option<&str>,
        set_id: i64,
        slice_seq: usize,
    ) -> Result<FactorSetSliceDetail> {
        let mut db = self.initialized_reader()?;
        let tx = db.transaction()?;
        let study = resolve(&tx, target)?;
        let scope_universe = tx
            .query_row(
                "SELECT json_extract(spec_json, '$.scope_universe') FROM study_factor_sets
             WHERE id=?1 AND study_id=?2",
                params![set_id, study.id],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()?
            .ok_or_else(|| NotFound(format!("set #{set_id}")))?;
        let slice = tx
            .query_row(
                "SELECT set_id, segment_seq, slice_seq, window_start, window_end, effective_date,
                        eval_config_hash, factor_ids_json, quota_shortfalls_json,
                        replaced_count, jaccard_prev, created_at, cne5_json
                 FROM study_factor_set_slices
                 WHERE set_id = ?1 AND slice_seq = ?2",
                params![set_id, slice_seq as i64],
                |r| {
                    let raw_ids: String = r.get(7)?;
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, i32>(1)?,
                        r.get::<_, i64>(2)?.max(0) as usize,
                        r.get::<_, String>(3)?,
                        r.get::<_, String>(4)?,
                        r.get::<_, String>(5)?,
                        r.get::<_, String>(6)?,
                        raw_ids,
                        r.get::<_, Option<String>>(8)?,
                        r.get::<_, i64>(9)?.max(0) as usize,
                        r.get::<_, Option<f64>>(10)?,
                        r.get::<_, String>(11)?,
                        r.get::<_, Option<String>>(12)?,
                    ))
                },
            )
            .optional()?
            .ok_or_else(|| NotFound(format!("slice #{slice_seq} in set #{set_id}")))?;
        let factor_ids: Vec<i64> = serde_json::from_str(&slice.7)?;
        let fg_map = load_factor_field_groups_map_in(&tx, &factor_ids)?;
        let field_group_counts = count_field_groups(
            factor_ids
                .iter()
                .filter_map(|fid| fg_map.get(fid).map(Vec::as_slice)),
        );
        let slice = FactorSetSliceRecord {
            cne5: slice.12.as_deref().map(serde_json::from_str).transpose()?,
            set_id: slice.0,
            segment_seq: slice.1,
            slice_seq: slice.2,
            window_start: slice.3,
            window_end: slice.4,
            effective_date: slice.5,
            eval_config_hash: slice.6,
            factor_ids,
            field_group_counts,
            quota_shortfalls: parse_shortfalls_json(slice.8)?,
            replaced_count: slice.9,
            jaccard_prev: slice.10,
            created_at: slice.11,
        };
        let prev_row: Option<(usize, Vec<i64>)> = tx
            .query_row(
                "SELECT slice_seq, factor_ids_json
                 FROM study_factor_set_slices
                 WHERE set_id = ?1 AND slice_seq < ?2
                 ORDER BY slice_seq DESC
                 LIMIT 1",
                params![set_id, slice_seq as i64],
                |r| Ok((r.get::<_, i64>(0)?.max(0) as usize, r.get::<_, String>(1)?)),
            )
            .optional()?
            .map(|(seq, raw_ids)| {
                Ok::<_, FactorServiceError>((seq, serde_json::from_str(&raw_ids)?))
            })
            .transpose()?;
        let (prev_slice_seq, added_ids, dropped_ids) = if let Some((prev_seq, prev_ids)) = prev_row
        {
            let prev_set: HashSet<i64> = prev_ids.iter().copied().collect();
            let cur_set: HashSet<i64> = slice.factor_ids.iter().copied().collect();
            let added = slice
                .factor_ids
                .iter()
                .copied()
                .filter(|id| !prev_set.contains(id))
                .collect();
            let dropped = prev_ids
                .into_iter()
                .filter(|id| !cur_set.contains(id))
                .collect();
            (Some(prev_seq), added, dropped)
        } else {
            (None, Vec::new(), Vec::new())
        };
        let mut active_counts: HashMap<i64, (usize, usize)> = HashMap::new();
        {
            let mut stmt = tx.prepare_cached(
                "SELECT factor_id, active_slices, total_slices
                 FROM study_factor_set_items
                 WHERE set_id = ?1",
            )?;
            let mut rows = stmt.query([set_id])?;
            while let Some(r) = rows.next()? {
                active_counts.insert(
                    r.get(0)?,
                    (
                        r.get::<_, i64>(1)?.max(0) as usize,
                        r.get::<_, i64>(2)?.max(0) as usize,
                    ),
                );
            }
        }
        let mut items = load_slice_factor_summaries_in(
            &tx,
            &slice.eval_config_hash,
            &active_counts,
            &slice.factor_ids,
        )?;
        let mut dropped_items = if dropped_ids.is_empty() {
            Vec::new()
        } else {
            load_slice_factor_summaries_in(
                &tx,
                &slice.eval_config_hash,
                &active_counts,
                &dropped_ids,
            )?
        };
        if scope_universe.is_some() {
            scoped_window_fingerprints(&tx, &slice.eval_config_hash, &mut items)?;
            scoped_window_fingerprints(&tx, &slice.eval_config_hash, &mut dropped_items)?;
        }
        if let Some(c) = &slice.cne5 {
            for item in &mut items {
                item.cne5 = c.members.get(&item.factor_id).copied();
            }
        }
        Ok(FactorSetSliceDetail {
            slice,
            scope_universe,
            items,
            prev_slice_seq,
            added_ids,
            dropped_ids,
            dropped_items,
        })
    }

    pub fn create_study_factor_set(
        &self,
        target: Option<&str>,
        input: &CreateStudyFactorSetInput,
    ) -> Result<StudyFactorSetDetail> {
        self.create_study_factor_set_with_submitter(target, input, None)
    }

    pub fn create_study_factor_set_with_submitter(
        &self,
        target: Option<&str>,
        input: &CreateStudyFactorSetInput,
        submitted_by: Option<&str>,
    ) -> Result<StudyFactorSetDetail> {
        self.write_tx(|db| {
            let study = resolve(db, target)?;
            Self::validate_scope_universe(&study, input.spec.scope_universe.as_deref())?;
            ensure_editable(&study)?;
            Self::create_set_in(db, study, input, submitted_by, self.cne5_window.as_ref())
        })
    }

    fn create_set_in(
        db: &Transaction<'_>,
        study: StudyRecord,
        input: &CreateStudyFactorSetInput,
        submitted_by: Option<&str>,
        window: Option<&Cne5Window>,
    ) -> Result<StudyFactorSetDetail> {
        if !study.is_phase_active(PhaseKind::FactorScreening)
            && (input.source_kind != FactorSetSourceKind::ModelPrune || input.spec.is_rolling())
        {
            return Err(StudyBoundaryViolation(
                "after factor_screening locks, only model_prune factor sets may be saved".into(),
            ));
        }
        let sid = study.id;
        let name = check_name(db, sid, &input.name, 0)?;
        let mut spec = input.spec.clone();
        snapshot::bind_parent(db, &study, &mut spec)?;
        let spec = &spec;
        let explicit_ids = input
            .factor_ids
            .as_deref()
            .map(|ids| validate_explicit_ids(&study, spec, ids))
            .transpose()?;
        validate(db, &study, spec)?;
        let pit_window = resolve_pit_window(&study, spec)?;
        let is_pit = pit_window.is_some();
        let is_rolling = spec.is_rolling();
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
        let build = explicit_ids.is_none()
            && (spec.max_abs_rank_corr.is_some()
                || is_pit
                || is_rolling
                || effective_neutralize_override(&study, spec).is_some());
        let excluded = expand_excluded_ids(db, spec)?;
        let mut static_shortfalls: Vec<FieldGroupQuotaShortfall> = Vec::new();
        let mut selection = None;
        let ranked_build =
            spec.exact_orthogonal || !spec.field_group_quotas.is_empty() || spec.uses_cne5();
        let (ids, frozen_candidates, metric_passed_count) = if is_rolling && build {
            (BTreeSet::new(), Vec::new(), 0)
        } else if is_pit && build {
            let eligible = static_eligible_pool(db, &study, spec, None)?;
            for &id in &spec.include_ids {
                if !eligible.contains_key(&id) {
                    return Err(InvalidInput(format!(
                        "include_ids factor #{id} is not an evaluated or accepted expression in this study"
                    )));
                }
            }
            let mut ids = static_candidate_ids(db, spec, &eligible)?;
            for id in &excluded {
                ids.remove(id);
            }
            let frozen_candidates: Vec<i64> = ids.iter().copied().collect();
            let count = frozen_candidates.len();
            (ids, frozen_candidates, count)
        } else {
            let all = pool(db, &study, true, None, None)?;
            if let Some(unique_ids) = explicit_ids {
                let ann = study_periods_per_year(&study)?;
                let max_wm = spec.max_discovery_end_date.map(|d| d.to_string());
                let ratios = if spec.min_positive_year_ratio.is_some() {
                    let eval_ids = unique_ids
                        .iter()
                        .filter_map(|id| all.get(id)?.eval_id)
                        .collect();
                    load_positive_year_ratios(db, eval_ids, None)?
                } else {
                    HashMap::new()
                };
                let resolved_quotas = spec.resolved_field_group_quotas().map_err(InvalidInput)?;
                let mut tracker = QuotaTracker::new(resolved_quotas.clone(), None);
                for &id in &unique_ids {
                    let Some(entry) = all.get(&id) else {
                        return Err(InvalidInput(format!(
                            "factor #{id} is not an evaluated or accepted expression in this study"
                        )));
                    };
                    if let Some(field) = entry_filter_violation(entry, spec, max_wm.as_deref())
                        .or_else(|| scalar_filter_violation(&entry.item, spec, ann, study.fee_bps))
                    {
                        return Err(InvalidInput(format!(
                            "factor_ids member #{id} violates spec.{field}"
                        )));
                    }
                    if let Some(min) = spec.min_positive_year_ratio
                        && !entry
                            .eval_id
                            .and_then(|eid| ratios.get(&eid))
                            .is_some_and(|&v| v >= min)
                    {
                        return Err(InvalidInput(format!(
                            "factor_ids member #{id} violates spec.min_positive_year_ratio"
                        )));
                    }
                    if !tracker.can_admit_upper(&entry.item.field_groups) {
                        let exceeded = entry
                            .item
                            .field_groups
                            .iter()
                            .copied()
                            .find(|&g| {
                                resolved_quotas
                                    .get(&g)
                                    .and_then(|q| q.max)
                                    .is_some_and(|max| tracker.count(g) >= max)
                            })
                            .unwrap();
                        let max = resolved_quotas[&exceeded].max.unwrap();
                        return Err(InvalidInput(format!(
                            "factor_ids exceed field_group_quotas.{exceeded} max ({max})"
                        )));
                    }
                    tracker.record(&entry.item.field_groups);
                }
                if spec.uses_cne5() {
                    let mut explicit = unique_ids
                        .iter()
                        .filter_map(|id| all.get(id).map(|entry| entry.item.clone()))
                        .collect();
                    selection =
                        screening::screen_set(db, &study, spec, window, &mut explicit, true)?;
                }
                static_shortfalls = tracker.shortfalls();
                (unique_ids, Vec::new(), 0)
            } else if !build || ranked_build {
                if (ranked_build || spec.max_factors.is_some())
                    && let Some(id) = spec.include_ids.iter().find(|id| !all.contains_key(*id))
                {
                    return Err(InvalidInput(format!(
                        "include_ids factor #{id} is not an evaluated or accepted expression in this study"
                    )));
                }
                let (_, mut items) = scalar_items(db, &study, spec, &all, None)?;
                selection =
                    rank_static_candidates(&mut items, &study, spec, &all, &excluded, db, window)?;
                if build {
                    let frozen: Vec<_> = items.iter().map(|i| i.factor_id).collect();
                    let count = frozen.len();
                    (frozen.iter().copied().collect(), frozen, count)
                } else {
                    let (ids, shortfalls) = select_static_members(&items, spec)?;
                    static_shortfalls = shortfalls;
                    (ids, Vec::new(), 0)
                }
            } else {
                // Legacy correlation builds freeze the scalar pool before include/exclude.
                let (_, mut items) = scalar_items(db, &study, spec, &all, None)?;
                sort_for_study(&mut items, &study, spec);
                let frozen_candidates: Vec<i64> = items.iter().map(|i| i.factor_id).collect();
                let count = items.len();
                let mut ids: BTreeSet<_> = items.into_iter().map(|i| i.factor_id).collect();
                for id in &excluded {
                    ids.remove(id);
                }
                let max_wm = spec.max_discovery_end_date.map(|d| d.to_string());
                ids.extend(
                    spec.include_ids
                        .iter()
                        .filter(|id| {
                            all.get(id)
                                .is_some_and(|e| entry_passes_filters(e, spec, max_wm.as_deref()))
                        })
                        .copied(),
                );
                (ids, frozen_candidates, count)
            }
        };
        if !(is_rolling && build) && ids.is_empty() {
            return Err(InvalidInput(
                "factor set must contain at least one factor".into(),
            ));
        }
        if !build
            && let Some(cap) = spec.max_factors
            && ids.len() > cap
        {
            return Err(InvalidInput(format!(
                "factor_ids count ({}) exceeds max_factors ({cap})",
                ids.len()
            )));
        }
        let stamp = now();
        let norm_tags = qsuite_core::meta::normalize_tags(&input.tags).map_err(InvalidInput)?;
        let norm_desc = qsuite_core::meta::normalize_note(input.description.as_deref())
            .map_err(InvalidInput)?;
        let shortfalls_json = if build {
            None
        } else {
            serialize_shortfalls_json(&static_shortfalls)?
        };
        db.execute(
            "INSERT INTO study_factor_sets(study_id, name, description, tags_json,
            source_kind, parent_set_id, secondary_set_id, source_model_id,
            spec_json, quota_shortfalls_json, factor_count, created_at, updated_at) VALUES(?1, ?2,
            ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?12)",
            params![
                sid,
                name,
                norm_desc,
                serde_json::to_string(&norm_tags)?,
                input.source_kind.to_string(),
                spec.parent_set_id,
                spec.secondary_set_id,
                input.source_model_id,
                serde_json::to_string(spec)?,
                shortfalls_json,
                if build { 0 } else { ids.len() },
                stamp
            ],
        )?;
        let id = db.last_insert_rowid();
        if let Some(c) = selection {
            let json = screening::selected_json(&c, ids.iter().copied())?;
            db.execute(
                "UPDATE study_factor_sets SET cne5_json=? WHERE id=?",
                params![json, id],
            )?;
        }
        if build {
            let task_label = if is_rolling {
                format!("滚动建集 · {name}")
            } else {
                format!("正交建集 · {name}")
            };
            let task = TaskStore::create_task_with_submitter_in(
                db,
                TaskKind::FactorSet,
                &task_label,
                Some(sid),
                TaskPriority::Normal,
                None,
                submitted_by,
                &stamp,
            )?;
            db.execute(
                "UPDATE tasks SET stage='排队等待执行', progress_done=0,
                 progress_total=?, progress_unit=? WHERE task_id=?",
                params![
                    metric_passed_count,
                    if is_rolling { "切片" } else { "因子" },
                    task
                ],
            )?;
            db.execute(
                "INSERT INTO study_factor_set_tasks(task_id,study_id,set_id,segment_seq)
                 VALUES(?,?,?,?)",
                params![task, sid, id, study.current_segment_seq],
            )?;
            let mut input_stmt = db.prepare_cached(
                "INSERT INTO study_factor_set_inputs(task_id, seq, factor_id) VALUES (?1, ?2, ?3)",
            )?;
            for (seq, factor_id) in frozen_candidates.iter().enumerate() {
                input_stmt.execute(params![task, seq as i64, factor_id])?;
            }
        } else {
            save_items(db, id, ids.into_iter().map(|id| (id, 0)))?;
        }
        detail(db, &study, id)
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

    pub fn update_study_factor_set_meta(
        &self,
        target: Option<&str>,
        id: i64,
        input: &UpdateAssetMetaInput,
    ) -> Result<StudyFactorSetDetail> {
        let norm_note = match &input.note {
            Some(opt) => {
                Some(qsuite_core::meta::normalize_note(opt.as_deref()).map_err(InvalidInput)?)
            }
            None => None,
        };
        self.write_tx(|db| {
            let study = resolve(db, target)?;
            study::require_active_study(&study)?;
            if !exists(db, study.id, id)? {
                return Err(NotFound(format!("set #{id}")));
            }
            let existing = detail(db, &study, id)?.set;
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
            db.execute(
                "UPDATE study_factor_sets
                 SET tags_json=?1, description=?2, archived_at=?3, updated_at=?4
                 WHERE id=?5 AND study_id=?6",
                params![
                    serde_json::to_string(&next_tags)?,
                    next_desc,
                    next_archived,
                    now(),
                    id,
                    study.id
                ],
            )?;
            detail(db, &study, id)
        })
    }

    pub fn delete_study_factor_set(&self, target: Option<&str>, id: i64) -> Result<bool> {
        self.write_tx(|db| {
            let study = editable(db, target)?;
            snapshot::guard_delete(db, study.id, id)?;
            if exists(db, study.id, id)?
                && matches!(
                    set_status(db, id)?,
                    FactorSetStatus::Queued | FactorSetStatus::Running
                )
            {
                return Err(Conflict(format!(
                    "factor set #{id} build task is active; cancel it first"
                )));
            }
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

    pub fn cancel_and_delete_study_factor_set_in(
        db: &Transaction<'_>,
        target: Option<&str>,
        id: i64,
        stamp: &str,
    ) -> Result<(i64, Vec<TaskRecord>)> {
        let study = editable(db, target)?;
        if !exists(db, study.id, id)? {
            return Err(NotFound(format!("set #{id}")));
        }
        snapshot::guard_delete(db, study.id, id)?;
        let mut stmt = db.prepare(
            "SELECT fst.task_id
             FROM study_factor_set_tasks fst
             INNER JOIN tasks t ON t.task_id = fst.task_id
             WHERE fst.set_id = ?1 AND fst.study_id = ?2
               AND t.status IN ('queued', 'running', 'pausing', 'paused', 'cancelling')
             ORDER BY fst.task_id DESC",
        )?;
        let task_ids: Vec<i64> = stmt
            .query_map(params![id, study.id], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        let mut cancelled = Vec::with_capacity(task_ids.len());
        for tid in task_ids {
            let task = TaskStore::cancel_task_in(
                db,
                tid,
                None,
                Some("因子集已删除，自动取消关联构建任务"),
                Some("cancelled"),
                stamp,
            )?;
            cancelled.push(task);
        }
        db.execute(
            "DELETE FROM study_factor_sets WHERE id=?1 AND study_id=?2",
            params![id, study.id],
        )?;
        Ok((study.id, cancelled))
    }
}

fn is_zero_usize(v: &usize) -> bool {
    *v == 0
}

pub struct FactorSetBuildCandidate {
    pub factor_id: i64,
    pub expr_toml: String,
    pub field_groups: Vec<FieldGroup>,
}

#[derive(serde::Serialize, Deserialize)]
pub struct FactorSetProgress {
    pub input_digest: String,
    pub processed: usize,
    pub representatives: Vec<(i64, usize)>,
    pub exact_pairs: usize,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub in_backfill: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deferred_indices: Vec<usize>,
    #[serde(default, skip_serializing_if = "is_zero_usize")]
    pub backfill_processed: usize,
}

pub const ROLLING_CHECKPOINT_KEY: &str = "rolling";
pub const ROLLING_STAGE: &str = "滚动切片筛选";

/// A completed empty window is significant even though it publishes no slice.
#[derive(Debug, Clone, serde::Serialize, Deserialize, PartialEq)]
pub struct RollingWindow {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cne5: Option<Cne5Selection>,
    pub last_candidate_id: i64,
    pub input_digest: String,
    pub eval_config_hash: Option<String>,
    pub selected: Vec<i64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub quota_shortfalls: Vec<FieldGroupQuotaShortfall>,
}

#[derive(Debug, Clone, Copy, serde::Serialize, Deserialize, PartialEq, Eq)]
pub enum RollingPhase {
    Retain,
    Fill,
    Backfill,
}

#[derive(Debug, Clone, serde::Serialize, Deserialize, PartialEq, Eq)]
pub struct RollingPosition {
    pub ranking_digest: String,
    pub phase: RollingPhase,
    pub next: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub backfill_candidates: Vec<usize>,
}

#[derive(Debug, Clone, serde::Serialize, Deserialize, PartialEq)]
pub struct RollingBuildProgress {
    pub plan_digest: String,
    pub completed: Vec<RollingWindow>,
    pub current: Option<RollingWindow>,
    pub position: Option<RollingPosition>,
}

enum SavedProgress {
    Orthogonal(FactorSetProgress),
    Rolling(Box<RollingBuildProgress>),
}

pub struct FactorSetFingerprint {
    pub blob_sha256: String,
    pub expanded_bytes: usize,
}

pub struct FactorSetBuildPlan {
    pub cne5: Option<Cne5Selection>,
    pub task_id: i64,
    pub run_epoch: i64,
    pub commit_seq: i64,
    pub progress: Option<FactorSetProgress>,
    pub retry_progress: Option<FactorSetProgress>,
    pub rolling_progress: Option<RollingBuildProgress>,
    /// The rolling publication committed before the task reached its terminal state.
    pub rolling_published: bool,
    pub study: StudyRecord,
    pub set_id: i64,
    pub segment_seq: i32,
    pub pit_window: Option<(TradeDate, Option<TradeDate>)>,
    pub spec: FactorSetFilterSpec,
    pub candidates: Vec<FactorSetBuildCandidate>,
    pub valid_include_ids: Vec<i64>,
    pub final_rank: HashMap<i64, usize>,
}

fn build_study(db: &Connection, id: i64, segment: i32) -> Result<StudyRecord> {
    let study = load_study(db, Some(id))?;
    if !is_editable_study(&study) || study.current_segment_seq != segment {
        return Err(StudyBoundaryViolation(
            "factor set build outside editable study segment".into(),
        ));
    }
    Ok(study)
}

// Recheck the entire frozen input, even when a late factor lost the ranking or
// was folded into another member. Some older tasks also have unfrozen add-backs.
fn check_static_build_watermarks(
    db: &Connection,
    task_id: i64,
    study: &StudyRecord,
    spec: &FactorSetFilterSpec,
    items: &[(i64, usize)],
) -> Result<()> {
    let end = validate_discovery_cap(study, spec)?;
    let Some(cutoff) = spec.max_discovery_end_date.or(end) else {
        return Ok(());
    };
    let extra: Vec<_> = spec
        .include_ids
        .iter()
        .copied()
        .chain(items.iter().map(|i| i.0))
        .collect();
    let violation = db
        .query_row(
            "WITH inputs(id) AS (
             SELECT factor_id FROM study_factor_set_inputs WHERE task_id=?1
             UNION ALL SELECT value FROM json_each(?2)
         )
         SELECT f.id FROM inputs i JOIN factors f ON f.id=i.id
         WHERE f.discovery_end_date > ?3 OR (?4 AND f.discovery_end_date IS NULL)
         LIMIT 1",
            params![
                task_id,
                serde_json::to_string(&extra)?,
                cutoff.to_string(),
                spec.max_discovery_end_date.is_some()
            ],
            |row| row.get::<_, i64>(0),
        )
        .optional()?;
    if let Some(id) = violation {
        return Err(StudyBoundaryViolation(format!(
            "factor #{id} violates discovery_end_date cutoff {cutoff} for factor set task #{task_id}"
        )));
    }
    Ok(())
}

fn build_progress(
    cp: &TaskCheckpoint,
    inputs: &serde_json::Value,
) -> Result<Option<SavedProgress>> {
    let mut cursor: serde_json::Value = serde_json::from_str(&cp.cursor_json)
        .map_err(|_| InvalidInput("invalid factor set checkpoint".into()))?;
    let progress = cursor.as_object_mut().and_then(|object| {
        object
            .remove("orthogonal")
            .map(|v| serde_json::from_value(v).map(SavedProgress::Orthogonal))
            .or_else(|| {
                object
                    .remove(ROLLING_CHECKPOINT_KEY)
                    .map(|v| serde_json::from_value(v).map(SavedProgress::Rolling))
            })
    });
    if cp.schema_version != 1 || cp.commit_seq < 1 || &cursor != inputs {
        return Err(InvalidInput("factor set checkpoint inputs changed".into()));
    }
    progress
        .transpose()
        .map_err(|_| InvalidInput("invalid factor set checkpoint progress".into()))
}

fn retry_progress_in(
    tx: &Transaction<'_>,
    task_id: i64,
    inputs: &serde_json::Value,
    include_cancelled: bool,
) -> Result<Option<SavedProgress>> {
    let mut previous = tx.prepare_cached(
        "SELECT p.task_id FROM tasks t
         JOIN study_factor_set_tasks cur ON cur.task_id=t.task_id AND cur.study_id=t.study_id
         JOIN tasks p ON p.task_id=t.source_task_id AND p.study_id=t.study_id
         JOIN study_factor_set_tasks src ON src.task_id=p.task_id AND src.study_id=cur.study_id
             AND src.set_id=cur.set_id AND src.segment_seq=cur.segment_seq
         WHERE t.task_id=?1 AND p.task_id<t.task_id AND t.kind='factor_set'
             AND p.kind='factor_set' AND (p.status='failed' OR (?2 AND p.status='cancelled'))",
    )?;
    let mut id = task_id;
    while let Some(source) = previous
        .query_row(params![id, include_cancelled], |r| r.get::<_, i64>(0))
        .optional()?
    {
        if let Some(cp) = TaskStore::get_checkpoint_in(tx, source)? {
            if cp.schema_version != 1 {
                return Ok(None);
            }
            if let Some(progress) = build_progress(&cp, inputs)? {
                return Ok(Some(progress));
            }
        }
        id = source;
    }
    Ok(None)
}

impl FactorService {
    /// A loose study may have become strict while preparing a compute phase.
    pub fn check_factor_set_dispatch(&self, plan: &FactorSetBuildPlan) -> Result<()> {
        if !plan.study.ignore_discovery_watermark || plan.spec.is_rolling() {
            return Ok(());
        }
        let mut db = self.initialized_reader()?;
        let tx = db.transaction()?;
        Self::check_factor_set_policy_in(&tx, plan)
    }

    fn check_factor_set_policy_in(tx: &Connection, plan: &FactorSetBuildPlan) -> Result<()> {
        let still_loose: bool = tx.query_row(
            "SELECT ignore_discovery_watermark FROM studies WHERE id=?",
            [plan.study.id],
            |row| row.get(0),
        )?;
        if still_loose {
            return Ok(());
        }
        let study = build_study(tx, plan.study.id, plan.segment_seq)?;
        check_static_build_watermarks(tx, plan.task_id, &study, &plan.spec, &[])
    }

    pub fn prepare_factor_set_build(&self, task_id: i64) -> Result<FactorSetBuildPlan> {
        let mut db = self.initialized_reader()?;
        let tx = db.transaction()?;
        let (sid,set_id,segment_seq,json,run_epoch)=tx.query_row(
            "SELECT fst.study_id,fst.set_id,fst.segment_seq,s.spec_json,t.run_epoch FROM study_factor_set_tasks fst JOIN tasks t USING(task_id)
             JOIN study_factor_sets s ON s.id=fst.set_id AND s.study_id=fst.study_id WHERE fst.task_id=?",
            [task_id],|r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get::<_,String>(3)?,r.get(4)?))).optional()?
            .ok_or_else(||NotFound(format!("factor set task #{task_id}")))?;
        let checkpoint = TaskStore::get_checkpoint_in(&tx, task_id)?;
        let commit_seq = checkpoint.as_ref().map_or(0, |cp| cp.commit_seq);
        let inputs = serde_json::json!({"set_id":set_id,"segment":segment_seq,"spec":json});
        let progress = checkpoint
            .as_ref()
            .map(|cp| build_progress(cp, &inputs))
            .transpose()?
            .flatten();
        let retry_progress = if progress.is_none() {
            retry_progress_in(&tx, task_id, &inputs, false)?
        } else {
            None
        };
        let study = build_study(&tx, sid, segment_seq)?;
        let spec: FactorSetFilterSpec = serde_json::from_str(&json)?;
        if spec.is_rolling() && has_segment_slices_in(&tx, set_id, segment_seq)? {
            // A committed build is no longer a candidate for a fresh spec or pool check.
            return Ok(FactorSetBuildPlan {
                cne5: None,
                task_id,
                run_epoch,
                commit_seq,
                progress: None,
                retry_progress: None,
                rolling_progress: match progress.or(retry_progress) {
                    Some(SavedProgress::Rolling(p)) => Some(*p),
                    _ => None,
                },
                rolling_published: true,
                study,
                set_id,
                segment_seq,
                pit_window: None,
                spec,
                candidates: Vec::new(),
                valid_include_ids: Vec::new(),
                final_rank: HashMap::new(),
            });
        }
        validate(&tx, &study, &spec)?;
        if !spec.is_rolling() {
            check_static_build_watermarks(&tx, task_id, &study, &spec, &[])?;
        }
        let (progress, retry_progress, rolling_progress) = match (progress, retry_progress) {
            (None, None) => (None, None, None),
            (Some(SavedProgress::Orthogonal(p)), _) if !spec.is_rolling() => (Some(p), None, None),
            (_, Some(SavedProgress::Orthogonal(p))) if !spec.is_rolling() => (None, Some(p), None),
            (Some(SavedProgress::Rolling(p)), _) | (_, Some(SavedProgress::Rolling(p)))
                if spec.is_rolling() =>
            {
                (None, None, Some(*p))
            }
            _ => return Err(InvalidInput("factor set checkpoint kind mismatch".into())),
        };
        let pit_window = resolve_pit_window(&study, &spec)?;
        let frozen_ids: Vec<i64> = {
            let mut stmt = tx.prepare(
                "SELECT factor_id FROM study_factor_set_inputs WHERE task_id=? ORDER BY seq ASC",
            )?;
            let rows = stmt.query_map([task_id], |r| r.get(0))?;
            rows.collect::<rusqlite::Result<_>>()?
        };
        let included: HashSet<_> = spec.include_ids.iter().copied().collect();
        let mut valid_include_ids = Vec::new();
        let mut final_rank = HashMap::new();
        let mut candidates = Vec::new();
        let mut stmt = tx.prepare("SELECT expr_toml, field_groups_json FROM factors WHERE id=?")?;
        let mut load_cand = |factor_id: i64| -> Result<FactorSetBuildCandidate> {
            let (expr_toml, fg_raw): (String, Option<String>) =
                stmt.query_row([factor_id], |r| Ok((r.get(0)?, r.get(1)?)))?;
            Ok(FactorSetBuildCandidate {
                factor_id,
                expr_toml,
                field_groups: parse_field_groups_json(fg_raw)?,
            })
        };
        if pit_window.is_some() {
            let eligible = static_eligible_pool(&tx, &study, &spec, None)?;
            for (rank, factor_id) in frozen_ids.into_iter().enumerate() {
                final_rank.insert(factor_id, rank);
                if included.contains(&factor_id)
                    && eligible
                        .get(&factor_id)
                        .is_some_and(|&acc| !spec.accepted_only || acc)
                {
                    valid_include_ids.push(factor_id);
                }
                candidates.push(load_cand(factor_id)?);
            }
        } else if !spec.is_rolling() {
            let all = pool(&tx, &study, true, None, None)?;
            if !frozen_ids.is_empty() {
                if spec.exact_orthogonal || spec.uses_cne5() {
                    for (rank, factor_id) in frozen_ids.into_iter().enumerate() {
                        final_rank.insert(factor_id, rank);
                        if included.contains(&factor_id)
                            && all
                                .get(&factor_id)
                                .is_some_and(|e| !spec.accepted_only || e.accepted)
                        {
                            valid_include_ids.push(factor_id);
                        }
                        candidates.push(load_cand(factor_id)?);
                    }
                } else {
                    let candidate_ids: HashSet<_> = frozen_ids.iter().copied().collect();
                    let mut items = Vec::with_capacity(frozen_ids.len() + included.len());
                    for &factor_id in &frozen_ids {
                        if let Some(entry) = all.get(&factor_id) {
                            items.push(entry.item.clone());
                        }
                    }
                    let max_wm = spec.max_discovery_end_date.map(|d| d.to_string());
                    items.extend(included.difference(&candidate_ids).filter_map(|id| {
                        all.get(id)
                            .filter(|e| entry_passes_filters(e, &spec, max_wm.as_deref()))
                            .map(|e| e.item.clone())
                    }));
                    sort_for_study(&mut items, &study, &spec);
                    for (rank, item) in items.into_iter().enumerate() {
                        let factor_id = item.factor_id;
                        final_rank.insert(factor_id, rank);
                        if included.contains(&factor_id) {
                            valid_include_ids.push(factor_id);
                        }
                    }
                    for factor_id in frozen_ids {
                        let next_rank = final_rank.len();
                        final_rank.entry(factor_id).or_insert(next_rank);
                        if included.contains(&factor_id) && !valid_include_ids.contains(&factor_id)
                        {
                            valid_include_ids.push(factor_id);
                        }
                        candidates.push(load_cand(factor_id)?);
                    }
                }
            } else {
                let (_, mut items) = scalar_items(&tx, &study, &spec, &all, None)?;
                let candidate_ids: HashSet<_> = items.iter().map(|i| i.factor_id).collect();
                let max_wm = spec.max_discovery_end_date.map(|d| d.to_string());
                items.extend(included.difference(&candidate_ids).filter_map(|id| {
                    all.get(id)
                        .filter(|e| entry_passes_filters(e, &spec, max_wm.as_deref()))
                        .map(|e| e.item.clone())
                }));
                sort_for_study(&mut items, &study, &spec);
                for (rank, item) in items.into_iter().enumerate() {
                    let factor_id = item.factor_id;
                    final_rank.insert(factor_id, rank);
                    if included.contains(&factor_id) {
                        valid_include_ids.push(factor_id);
                    }
                    if candidate_ids.contains(&factor_id) {
                        candidates.push(load_cand(factor_id)?);
                    }
                }
            }
        }
        Ok(FactorSetBuildPlan {
            cne5: None,
            task_id,
            run_epoch,
            commit_seq,
            progress,
            retry_progress,
            rolling_progress,
            rolling_published: false,
            study,
            set_id,
            segment_seq,
            pit_window,
            spec,
            candidates,
            valid_include_ids,
            final_rank,
        })
    }

    pub fn factor_set_fingerprints(
        &self,
        fp_config_hash: &str,
        factor_ids: &[i64],
    ) -> Result<HashMap<i64, FactorSetFingerprint>> {
        let mut reader = self.initialized_reader()?;
        let db = reader.transaction()?;
        let mut fingerprints = HashMap::with_capacity(factor_ids.len());
        for chunk in factor_ids.chunks(SQL_BATCH_SIZE) {
            let placeholders = vec!["?"; chunk.len()].join(",");
            let mut stmt = db.prepare_cached(&format!(
                "SELECT factor_id,blob_sha256,sample_days,security_count FROM factor_fingerprints
                 WHERE fp_config_hash=?1 AND factor_id IN ({placeholders})"
            ))?;
            stmt.raw_bind_parameter(1, fp_config_hash)?;
            for (idx, id) in chunk.iter().enumerate() {
                stmt.raw_bind_parameter(idx + 2, id)?;
            }
            let mut rows = stmt.raw_query();
            while let Some(row) = rows.next()? {
                let expanded_bytes = row
                    .get::<_, usize>(2)?
                    .checked_mul(row.get(3)?)
                    .ok_or_else(|| InvalidInput("fingerprint dimensions overflow".into()))?;
                fingerprints.insert(
                    row.get(0)?,
                    FactorSetFingerprint {
                        blob_sha256: row.get(1)?,
                        expanded_bytes,
                    },
                );
            }
        }
        Ok(fingerprints)
    }

    pub fn checkpoint_factor_set_build(
        &self,
        task_id: i64,
        run_epoch: i64,
        commit_seq: i64,
        total: usize,
        progress: &FactorSetProgress,
    ) -> Result<bool> {
        if progress.processed > total {
            return Err(InvalidInput("invalid factor set progress".into()));
        }
        self.write_tx(|tx| {
            let Some((set_id,segment,spec))=tx.query_row(
                "SELECT fst.set_id,fst.segment_seq,s.spec_json FROM study_factor_set_tasks fst
                 JOIN tasks t USING(task_id) JOIN study_factor_sets s ON s.id=fst.set_id AND s.study_id=fst.study_id
                 WHERE fst.task_id=? AND t.status='running' AND t.run_epoch=?
                 AND fst.task_id=(SELECT max(task_id) FROM study_factor_set_tasks WHERE set_id=fst.set_id)",
                params![task_id,run_epoch], |r|Ok((r.get::<_,i64>(0)?,r.get::<_,i32>(1)?,r.get::<_,String>(2)?))).optional()?
            else { return Ok(false) };
            let stamp=now();
            let cp=TaskCheckpoint {
                task_id, schema_version:1, commit_seq,
                cursor_json:serde_json::json!({"set_id":set_id,"segment":segment,"spec":spec,"orthogonal":progress}).to_string(),
                updated_at:stamp.clone(),snapshot_ref:None,artifact_refs:None,
            };
            if !TaskStore::upsert_checkpoint_in(tx,run_epoch,&cp)? {return Ok(false);}
            tx.execute("UPDATE tasks SET progress_done=?,progress_total=?,progress_unit='因子',stage='正交去重',updated_at=?
                WHERE task_id=? AND status='running' AND run_epoch=?",params![progress.processed,total,stamp,task_id,run_epoch])?;
            Ok(true)
        })
    }

    /// The reports and screening rows are themselves durable. Between selection
    /// checkpoints only update the stage text; never roll the window count back
    /// to zero on a stage change.
    pub fn record_rolling_progress(
        &self,
        task_id: i64,
        run_epoch: i64,
        commit_seq: Option<i64>,
        total: usize,
        stage: &str,
        progress: &RollingBuildProgress,
    ) -> Result<bool> {
        let done = progress.completed.len();
        if done > total || (done == total && progress.current.is_some()) {
            return Err(InvalidInput("invalid rolling factor set progress".into()));
        }
        let saved = commit_seq
            .map(|_| serde_json::to_value(progress))
            .transpose()?;
        self.write_tx(|tx| {
            let Some((set_id, segment, spec, study_id, previous_done, retry)) = tx.query_row(
                "SELECT fst.set_id, fst.segment_seq, s.spec_json, fst.study_id,
                        t.progress_done, t.source_task_id IS NOT NULL
                 FROM study_factor_set_tasks fst JOIN tasks t USING(task_id)
                 JOIN study_factor_sets s ON s.id=fst.set_id AND s.study_id=fst.study_id
                 WHERE fst.task_id=? AND t.status='running' AND t.run_epoch=?
                   AND NOT EXISTS (SELECT 1 FROM study_factor_set_slices WHERE set_id=fst.set_id)
                   AND fst.task_id=(SELECT max(task_id) FROM study_factor_set_tasks WHERE set_id=fst.set_id)",
                params![task_id, run_epoch],
                |r| Ok((r.get::<_,i64>(0)?,r.get::<_,i32>(1)?,r.get::<_,String>(2)?,
                         r.get::<_,i64>(3)?, r.get::<_,usize>(4)?, r.get::<_,bool>(5)?)),
            ).optional()? else {return Ok(false)};
            let stamp = now();
            if let (Some(seq), Some(state)) = (commit_seq, saved) {
                // A changed candidate digest can discard a completed suffix.
                // Check its frozen selections before replacing their only record.
                if done < previous_done || (retry && previous_done == 0) {
                    let inputs = serde_json::json!({"set_id":set_id,"segment":segment,"spec":spec});
                    let mut previous = TaskStore::get_checkpoint_in(tx, task_id)?
                        .as_ref()
                        .map(|cp| build_progress(cp, &inputs))
                        .transpose()?
                        .flatten();
                    if previous.is_none() {
                        // The executor may have saved just the inputs. Include cancelled
                        // attempts for validation only, never as a resume cursor.
                        previous = retry_progress_in(tx, task_id, &inputs, true)?;
                    }
                    if let Some(SavedProgress::Rolling(p)) = previous {
                        let study = build_study(tx, study_id, segment)?;
                        validate_rolling_publication_in(
                            tx, &study, set_id, RollingMembers::Checkpoint(&p.completed),
                        )?;
                    }
                }
                let cp = TaskCheckpoint {
                    task_id,
                    schema_version: 1,
                    commit_seq: seq,
                    cursor_json: serde_json::json!({
                        "set_id": set_id, "segment": segment, "spec": spec,
                        (ROLLING_CHECKPOINT_KEY): state,
                    }).to_string(),
                    updated_at: stamp.clone(),
                    snapshot_ref: None,
                    artifact_refs: None,
                };
                if !TaskStore::upsert_checkpoint_in(tx,run_epoch,&cp)? {
                    return Ok(false);
                }
            }
            tx.execute(
                "UPDATE tasks SET stage=?, progress_done=?, progress_total=?, progress_unit='切片', updated_at=?
                 WHERE task_id=? AND status='running' AND run_epoch=?",
                params![stage,done,total,stamp,task_id,run_epoch],
            )?;
            Ok(true)
        })
    }

    /// Probe the unique (factor_id, eval_config_hash) index without loading
    /// the full reports twice when overlapping adjacent rolling windows.
    pub fn cached_window_eval_ids(
        &self,
        eval_config_hash: &str,
        factor_ids: &[i64],
    ) -> Result<HashSet<i64>> {
        let reader = self.initialized_reader()?;
        let mut probe = reader.prepare_cached(
            "SELECT value FROM json_each(?1) ids WHERE EXISTS (
                 SELECT 1 FROM factor_evals
                 WHERE factor_id=ids.value AND eval_config_hash=?2
             )",
        )?;
        let mut present = HashSet::new();
        for chunk in factor_ids.chunks(SQL_BATCH_SIZE) {
            for id in probe.query_map(
                params![serde_json::to_string(chunk)?, eval_config_hash],
                |r| r.get::<_, i64>(0),
            )? {
                present.insert(id?);
            }
        }
        Ok(present)
    }

    pub fn load_window_evals_by_hash(
        &self,
        eval_config_hash: &str,
        factor_ids: &[i64],
    ) -> Result<HashMap<i64, FactorSetItemSummary>> {
        let mut reader = self.initialized_reader()?;
        let tx = reader.transaction()?;
        load_window_evals_by_hash_in(&tx, eval_config_hash, factor_ids)
    }

    pub fn upsert_window_evals_and_fingerprints(
        &self,
        evals: &[(i64, &qsuite_factor_types::eval::FactorEvalReport)],
        fps: &[(i64, &qsuite_factor_types::eval::CompressedFingerprint)],
    ) -> Result<()> {
        self.save_window_batch(None, evals, fps)
    }

    pub fn save_static_factor_set_batch(
        &self,
        plan: &FactorSetBuildPlan,
        evals: &[(i64, &qsuite_factor_types::eval::FactorEvalReport)],
        fps: &[(i64, &qsuite_factor_types::eval::CompressedFingerprint)],
    ) -> Result<()> {
        self.save_window_batch(Some(plan), evals, fps)
    }

    fn save_window_batch(
        &self,
        plan: Option<&FactorSetBuildPlan>,
        evals: &[(i64, &qsuite_factor_types::eval::FactorEvalReport)],
        fps: &[(i64, &qsuite_factor_types::eval::CompressedFingerprint)],
    ) -> Result<()> {
        if evals.is_empty() && fps.is_empty() {
            return Ok(());
        }
        // Write immutable CAS fingerprint blobs before acquiring the SQLite write transaction.
        let blobs_dir = self.blobs_dir();
        let mut prepared_fps = Vec::with_capacity(fps.len());
        for &(factor_id, fp) in fps {
            let sha = Self::prepare_verified_zlib_blob_in(
                &blobs_dir,
                &fp.blob_bytes,
                fp.blob_sha256.as_str(),
            )?;
            prepared_fps.push((factor_id, fp, sha));
        }
        let fp_refs: Vec<(i64, &qsuite_factor_types::eval::CompressedFingerprint, &str)> =
            prepared_fps
                .iter()
                .map(|(id, fp, sha)| (*id, *fp, sha.as_str()))
                .collect();
        self.write_tx(|tx| {
            if let Some(plan) = plan.filter(|p| p.study.ignore_discovery_watermark) {
                Self::check_factor_set_policy_in(tx, plan)?;
            }
            for &(factor_id, report) in evals {
                let expr_hash: String = tx.query_row(
                    "SELECT expr_hash FROM factors WHERE id=?",
                    [factor_id],
                    |r| r.get(0),
                )?;
                eval::upsert_eval_report(tx, factor_id, &expr_hash, report)?;
            }
            if !fp_refs.is_empty() {
                Self::write_compressed_fingerprints_in(tx, &fp_refs)?;
            }
            Ok(())
        })
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "existing build completion signature extended with PIT eval_config_hash anchor and quota shortfalls"
    )]
    pub fn complete_factor_set_build(
        &self,
        task_id: i64,
        run_epoch: i64,
        study_id: i64,
        segment_seq: i32,
        set_id: i64,
        items: &[(i64, usize)],
        eval_config_hash: Option<&str>,
        quota_shortfalls: &[FieldGroupQuotaShortfall],
    ) -> Result<bool> {
        self.complete_factor_set_build_with_cne5(
            task_id,
            run_epoch,
            study_id,
            segment_seq,
            set_id,
            items,
            eval_config_hash,
            quota_shortfalls,
            None,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "publish the PIT selection with its original build fences and metrics"
    )]
    pub fn complete_factor_set_build_with_cne5(
        &self,
        task_id: i64,
        run_epoch: i64,
        study_id: i64,
        segment_seq: i32,
        set_id: i64,
        items: &[(i64, usize)],
        eval_config_hash: Option<&str>,
        quota_shortfalls: &[FieldGroupQuotaShortfall],
        cne5: Option<&Cne5Selection>,
    ) -> Result<bool> {
        let shortfalls_json = serialize_shortfalls_json(quota_shortfalls)?;
        self.write_tx(|db| {
            let current: Option<(String, i64)> = db
                .query_row(
                    "SELECT s.spec_json,t.state_version FROM study_factor_set_tasks fst JOIN tasks t USING(task_id)
                 JOIN study_factor_sets s ON s.id=fst.set_id AND s.study_id=fst.study_id
                 WHERE fst.task_id=?1 AND t.status='running' AND fst.study_id=?2
                 AND fst.segment_seq=?3 AND fst.set_id=?4 AND t.run_epoch=?5
                 AND fst.task_id=(SELECT max(task_id) FROM study_factor_set_tasks WHERE set_id=?4)",
                    params![task_id, study_id, segment_seq, set_id, run_epoch],
                    |row| Ok((row.get(0)?,row.get(1)?)),
                )
                .optional()?;
            let Some((spec_json, version)) = current else {
                return Ok(false);
            };
            let study = build_study(db, study_id, segment_seq)?;
            if items.is_empty() {
                return Err(InvalidInput(
                    "factor set must contain at least one factor".into(),
                ));
            }
            let spec: FactorSetFilterSpec = serde_json::from_str(&spec_json)?;
            if spec.is_rolling() {
                return Err(InvalidInput("expected a non-rolling factor set".into()));
            }
            check_static_build_watermarks(db, task_id, &study, &spec, items)?;
            if spec.uses_cne5() {
                let saved: Option<Cne5Selection> = if spec.is_point_in_time() { None } else {
                    let raw:Option<String>=db.query_row("SELECT cne5_json FROM study_factor_sets WHERE id=?",[set_id],|r|r.get(0))?;
                    raw.as_deref().map(serde_json::from_str).transpose()?
                };
                let selection=cne5.or(saved.as_ref()).ok_or_else(||Conflict("missing CNE5 diagnostics on publication".into()))?;
                let json=screening::selected_json(selection,items.iter().map(|i|i.0))?;
                db.execute("UPDATE study_factor_sets SET cne5_json=? WHERE id=?",params![json,set_id])?;
            }
            db.execute(
                "DELETE FROM study_factor_set_items WHERE set_id=?",
                [set_id],
            )?;
            save_items(db, set_id, items.iter().copied())?;
            db.execute(
                "UPDATE study_factor_sets SET factor_count=?1, eval_config_hash=?2, quota_shortfalls_json=?3, updated_at=?4 WHERE id=?5",
                params![items.len(), eval_config_hash, shortfalls_json, now(), set_id],
            )?;
            self.finish_static_build_in(db, task_id, run_epoch, version)?;
            Ok(true)
        })
    }

    pub fn load_factor_set_slices(&self, set_id: i64) -> Result<Vec<FactorSetSliceRecord>> {
        let Some(db) = self.open_ro_if_exists()? else {
            return Ok(Vec::new());
        };
        load_factor_set_slices_in(&db, set_id)
    }

    pub fn has_slices_recorded_for_segment(&self, set_id: i64, segment_seq: i32) -> Result<bool> {
        let Some(db) = self.open_ro_if_exists()? else {
            return Ok(false);
        };
        has_segment_slices_in(&db, set_id, segment_seq)
    }

    pub fn rolling_slice_candidates(
        &self,
        scope_ctx: &RollingSliceScope<'_>,
        spec: &FactorSetFilterSpec,
    ) -> Result<Vec<FactorSetBuildCandidate>> {
        self.rolling_candidates_for_plan(scope_ctx, spec, None)
    }

    pub fn rolling_candidates_for_plan(
        &self,
        scope_ctx: &RollingSliceScope<'_>,
        spec: &FactorSetFilterSpec,
        frozen: Option<&CombineRollingPlan>,
    ) -> Result<Vec<FactorSetBuildCandidate>> {
        let mut reader = self.initialized_reader()?;
        let db = reader.transaction()?;
        let study = load_study(&db, Some(scope_ctx.study_id))?;
        let frozen_parent = frozen.and_then(|p| p.parent_ids.as_deref());
        let cutoff = resolve_rolling_watermark_cutoff(&study, spec, scope_ctx, frozen.is_some())?;
        if spec.parent_snapshot_version.is_some() {
            return snapshot::candidates(&db, &study, spec, frozen, cutoff);
        }
        let missing_version = match (frozen, spec.parent_set_id) {
            (Some(plan), _) => plan.parent_snapshot.is_some(),
            (None, Some(parent)) => snapshot_version(&db, parent)?.is_some(),
            _ => false,
        };
        if missing_version {
            return Err(Conflict("missing parent snapshot version".into()));
        }
        let effective_cutoff = cutoff.map(|d| d.to_string());
        let win_end_str = scope_ctx.window_end.to_string();
        let excluded = expand_excluded_ids(&db, spec)?;
        let auto_import = spec.rolling.as_ref().is_some_and(|r| r.auto_import_global);
        let scope_val = scope(&study);
        let candidates = if frozen_parent.is_some() || spec.parent_set_id.is_some() {
            let parent_ids = match frozen_parent {
                Some(ids) => serde_json::to_string(ids)?,
                None => db.query_row(
                    "SELECT json_group_array(factor_id) FROM study_factor_set_items WHERE set_id=?",
                    [spec.parent_set_id],
                    |r| r.get(0),
                )?,
            };
            if spec.accepted_only {
                let mut stmt = db.prepare(
                    "SELECT f.id, f.expr_toml, f.source, f.discovery_end_date, f.created_at, f.field_groups_json
                     FROM json_each(?2) i
                     JOIN study_factors sf ON sf.study_id = ?1 AND sf.factor_id = i.value
                     JOIN factors f ON f.id = i.value
                     WHERE f.market = ?3
                       AND f.kind = 'expr'
                       AND sf.status = 'accepted'
                     ORDER BY f.id ASC",
                )?;
                let rows = stmt.query(params![study.id, parent_ids, study.market])?;
                collect_rolling_candidates(
                    rows,
                    &excluded,
                    spec,
                    effective_cutoff.as_deref(),
                    scope_ctx.holdout_unlocked_at,
                )?
            } else {
                let mut stmt = db.prepare(
                    "SELECT f.id, f.expr_toml, f.source, f.discovery_end_date, f.created_at, f.field_groups_json
                     FROM json_each(?1) i
                     JOIN factors f ON f.id = i.value
                     LEFT JOIN factor_curations c ON c.factor_id = f.id
                     WHERE f.market = ?2
                       AND f.kind = 'expr'
                       AND (c.factor_id IS NULL OR c.asset_scope IN ('universal', ?3))
                       AND COALESCE(c.manual_override, '') != 'force_skip'
                       AND (c.factor_id IS NULL OR c.manual_override = 'force_keep' OR c.verdict = 'keep')
                     ORDER BY f.id ASC",
                )?;
                let rows = stmt.query(params![parent_ids, study.market, scope_val])?;
                collect_rolling_candidates(
                    rows,
                    &excluded,
                    spec,
                    effective_cutoff.as_deref(),
                    scope_ctx.holdout_unlocked_at,
                )?
            }
        } else if auto_import && spec.accepted_only {
            let mut stmt = db.prepare(
                "SELECT f.id, f.expr_toml, f.source, f.discovery_end_date, f.created_at, f.field_groups_json
                 FROM factors f
                 LEFT JOIN study_factors sf ON sf.study_id = ?1 AND sf.factor_id = f.id
                 LEFT JOIN factor_curations c ON c.factor_id = f.id
                 WHERE f.market = ?2
                   AND f.kind = 'expr'
                   AND (
                     sf.status = 'accepted'
                     OR (
                       COALESCE(sf.status, '') NOT IN ('draft', 'rejected')
                       AND (c.factor_id IS NULL OR c.asset_scope IN ('universal', ?3))
                       AND COALESCE(c.manual_override, '') != 'force_skip'
                       AND (c.factor_id IS NULL OR c.manual_override = 'force_keep' OR c.verdict = 'keep')
                       AND EXISTS (
                         SELECT 1
                         FROM mining_arena_factors rf
                         JOIN mining_arenas ma ON ma.id = rf.arena_id
                         WHERE rf.factor_id = f.id
                           AND rf.status = 'accepted'
                           AND ma.market = f.market
                       )
                     )
                   )
                 ORDER BY f.id ASC",
            )?;
            let rows = stmt.query(params![study.id, study.market, scope_val])?;
            collect_rolling_candidates(
                rows,
                &excluded,
                spec,
                effective_cutoff.as_deref(),
                scope_ctx.holdout_unlocked_at,
            )?
        } else if auto_import {
            let mut stmt = db.prepare(
                "SELECT f.id, f.expr_toml, f.source, f.discovery_end_date, f.created_at, f.field_groups_json
                 FROM factors f
                 LEFT JOIN factor_curations c ON c.factor_id = f.id
                 WHERE f.market = ?1
                   AND f.kind = 'expr'
                   AND (c.factor_id IS NULL OR c.asset_scope IN ('universal', ?2))
                   AND COALESCE(c.manual_override, '') != 'force_skip'
                   AND (c.factor_id IS NULL OR c.manual_override = 'force_keep' OR c.verdict = 'keep')
                 ORDER BY f.id ASC",
            )?;
            let rows = stmt.query(params![study.market, scope_val])?;
            collect_rolling_candidates(
                rows,
                &excluded,
                spec,
                effective_cutoff.as_deref(),
                scope_ctx.holdout_unlocked_at,
            )?
        } else {
            let accepted_clause = if spec.accepted_only {
                "AND sf.status = 'accepted'"
            } else {
                ""
            };
            let mut stmt = db.prepare(&format!(
                "SELECT f.id, f.expr_toml, f.source, f.discovery_end_date, f.created_at, f.field_groups_json
                 FROM study_factors sf
                 JOIN factors f ON f.id = sf.factor_id
                 LEFT JOIN factor_curations c ON c.factor_id = f.id
                 WHERE sf.study_id = ?1
                   AND {ELIGIBLE}
                   {accepted_clause}
                 ORDER BY f.id ASC"
            ))?;
            let rows = stmt.query(params![study.id, win_end_str, scope_val])?;
            collect_rolling_candidates(
                rows,
                &excluded,
                spec,
                effective_cutoff.as_deref(),
                scope_ctx.holdout_unlocked_at,
            )?
        };
        Ok(candidates)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "mirrors complete_factor_set_build signature with rolling slice records"
    )]
    pub fn complete_rolling_factor_set_build(
        &self,
        task_id: i64,
        run_epoch: i64,
        study_id: i64,
        segment_seq: i32,
        set_id: i64,
        slices: &[FactorSetSliceRecord],
        last_eval_config_hash: Option<&str>,
    ) -> Result<bool> {
        self.write_tx(|db| {
            let current = db
                .prepare(
                    "SELECT 1 FROM study_factor_set_tasks fst JOIN tasks t USING(task_id)
                     WHERE fst.task_id=?1 AND t.status='running' AND fst.study_id=?2
                     AND fst.segment_seq=?3 AND fst.set_id=?4 AND t.run_epoch=?5
                     AND fst.task_id=(SELECT max(task_id) FROM study_factor_set_tasks WHERE set_id=?4)",
                )?
                .exists(params![task_id, study_id, segment_seq, set_id, run_epoch])?;
            if !current {
                return Ok(false);
            }
            let study = build_study(db, study_id, segment_seq)?;
            // Publication and task finalization are separate commits. A restart
            // or retry must acknowledge the committed result without replacing it.
            if has_segment_slices_in(db, set_id, segment_seq)? {
                // Starting a retry clears the counters. Restore the completed
                // attempt's total, which includes windows that produced no slice.
                db.execute(
                    "UPDATE tasks SET stage=?1, progress_done=prior.total, progress_total=prior.total
                     FROM (
                         SELECT t.progress_total AS total
                         FROM study_factor_set_tasks fst JOIN tasks t USING(task_id)
                         WHERE fst.set_id=?3 AND fst.study_id=?4 AND fst.segment_seq=?5
                           AND fst.task_id < ?2 AND t.progress_total > 0
                           AND t.progress_done=t.progress_total
                         ORDER BY fst.task_id DESC LIMIT 1
                     ) prior WHERE task_id=?2 AND source_task_id IS NOT NULL
                         AND (progress_total IS NOT prior.total OR progress_done != prior.total)",
                    params![ROLLING_STAGE, task_id, set_id, study_id, segment_seq],
                )?;
                return Ok(true);
            }
            if slices.is_empty() {
                return Err(InvalidInput(
                    "rolling factor set must produce at least one slice".into(),
                ));
            }
            let stamp = now();
            snapshot::validate_new(db,&study,set_id,slices,None)?;
            insert_slices_in(db, set_id, slices, &stamp)?;
            validate_rolling_publication_in(db, &study, set_id, RollingMembers::Slices(None))?;
            let union_count = recompute_rolling_items_in(db, study_id, set_id, &stamp)?;
            if union_count == 0 {
                return Err(InvalidInput(
                    "rolling factor set must select at least one factor across slices".into(),
                ));
            }
            let last_shortfalls_json = slices
                .last()
                .map(|s| serialize_shortfalls_json(&s.quota_shortfalls))
                .transpose()?
                .flatten();
            db.execute(
                "UPDATE study_factor_sets SET factor_count=?1, eval_config_hash=?2, quota_shortfalls_json=?3, updated_at=?4 WHERE id=?5",
                params![union_count, last_eval_config_hash, last_shortfalls_json, stamp, set_id],
            )?;
            Ok(true)
        })
    }

    pub fn append_rolling_factor_set_slices(
        &self,
        study_id: i64,
        set_id: i64,
        segment_seq: i32,
        new_slices: &[FactorSetSliceRecord],
    ) -> Result<Vec<FactorSetSliceRecord>> {
        self.write_tx(|db| Self::append_rolling_in(db, study_id, set_id, segment_seq, new_slices))
    }

    pub(super) fn append_rolling_in(
        db: &Transaction<'_>,
        study_id: i64,
        set_id: i64,
        segment_seq: i32,
        new_slices: &[FactorSetSliceRecord],
    ) -> Result<Vec<FactorSetSliceRecord>> {
        let actual_study_id: i64 = db
            .query_row(
                "SELECT study_id FROM study_factor_sets WHERE id = ?1",
                [set_id],
                |r| r.get(0),
            )
            .optional()?
            .ok_or_else(|| NotFound(format!("set #{set_id}")))?;
        if actual_study_id != study_id {
            return Err(StudyBoundaryViolation(format!(
                "factor set #{set_id} belongs to study #{actual_study_id}, not study #{study_id}"
            )));
        }
        let study = load_study(db, Some(actual_study_id))?;
        study::require_writable_segment(&study, segment_seq)?;
        let max_existing: Option<i64> = db.query_row(
            "SELECT MAX(slice_seq) FROM study_factor_set_slices WHERE set_id = ?1",
            [set_id],
            |r| r.get(0),
        )?;
        if let Some(last) = new_slices.iter().max_by_key(|s| s.slice_seq) {
            let min_allowed = max_existing.map_or(0, |m| m + 1);
            for slice in new_slices {
                if slice.segment_seq != segment_seq {
                    return Err(InvalidInput(format!(
                        "new slice #{} segment_seq {} does not match target segment {}",
                        slice.slice_seq, slice.segment_seq, segment_seq
                    )));
                }
                if (slice.slice_seq as i64) < min_allowed {
                    return Err(InvalidInput(format!(
                        "cannot overwrite prior slice #{} (max existing: {:?})",
                        slice.slice_seq, max_existing
                    )));
                }
            }
            let stamp = now();
            snapshot::validate_new(db, &study, set_id, new_slices, None)?;
            insert_slices_in(db, set_id, new_slices, &stamp)?;
            validate_rolling_publication_in(
                db,
                &study,
                set_id,
                RollingMembers::Slices(max_existing),
            )?;
            let union_count = recompute_rolling_items_in(db, study_id, set_id, &stamp)?;
            let last_shortfalls_json = serialize_shortfalls_json(&last.quota_shortfalls)?;
            db.execute(
                    "UPDATE study_factor_sets SET factor_count=?1, eval_config_hash=?2, quota_shortfalls_json=?3, updated_at=?4 WHERE id=?5",
                    params![union_count, last.eval_config_hash, last_shortfalls_json, stamp, set_id],
                )?;
        }
        load_factor_set_slices_in(db, set_id)
    }
}

fn collect_rolling_candidates(
    mut rows: rusqlite::Rows<'_>,
    excluded: &HashSet<i64>,
    spec: &FactorSetFilterSpec,
    effective_cutoff: Option<&str>,
    holdout_unlocked_at: Option<&str>,
) -> Result<Vec<FactorSetBuildCandidate>> {
    let mut candidates = Vec::new();
    while let Some(r) = rows.next()? {
        let id: i64 = r.get(0)?;
        if excluded.contains(&id) {
            continue;
        }
        let source: FactorSource = parse_stored(r.get(2)?)?;
        if !spec.allows_source(source) {
            continue;
        }
        let field_groups = parse_field_groups_json(r.get(5)?)?;
        if !spec.allows_field_groups(&field_groups) {
            continue;
        }
        let disc: Option<String> = r.get(3)?;
        let created_at: String = r.get(4)?;
        if !passes_rolling_firewall(
            effective_cutoff,
            disc.as_deref(),
            &created_at,
            holdout_unlocked_at,
        ) {
            continue;
        }
        candidates.push(FactorSetBuildCandidate {
            factor_id: id,
            expr_toml: r.get(1)?,
            field_groups,
        });
    }
    Ok(candidates)
}

fn passes_rolling_firewall(
    effective_cutoff: Option<&str>,
    discovery_end_date: Option<&str>,
    created_at: &str,
    holdout_unlocked_at: Option<&str>,
) -> bool {
    if let Some(unlocked_at) = holdout_unlocked_at
        && discovery_end_date.is_none()
        && created_at > unlocked_at
    {
        return false;
    }
    passes_max_watermark(discovery_end_date, effective_cutoff)
}

fn load_slice_factor_summaries_in(
    db: &Connection,
    eval_config_hash: &str,
    active_counts: &HashMap<i64, (usize, usize)>,
    ids: &[i64],
) -> Result<Vec<FactorSetItemSummary>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let window_map = load_window_evals_by_hash_in(db, eval_config_hash, ids)?;
    let mut name_stmt = db
        .prepare_cached("SELECT name, description, field_groups_json FROM factors WHERE id = ?1")?;
    let mut out = Vec::with_capacity(ids.len());
    for &fid in ids {
        let (active_slices, total_slices) = active_counts.get(&fid).copied().unwrap_or((0, 0));
        if let Some(mut item) = window_map.get(&fid).cloned() {
            item.active_slices = active_slices;
            item.total_slices = total_slices;
            out.push(item);
        } else if let Some((name, description, fg_raw)) = name_stmt
            .query_row([fid], |row| {
                Ok((
                    row.get::<_, Option<String>>(0)?,
                    row.get::<_, Option<String>>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            })
            .optional()?
        {
            out.push(FactorSetItemSummary {
                cne5: None,
                factor_id: fid,
                name,
                description,
                field_groups: parse_field_groups_json(fg_raw)?,
                research: ResearchMetrics::default(),
                margin_bps: None,
                ir: None,
                fitness: None,
                rank_ic_mean: None,
                rank_ic_ir: None,
                ann_excess_return: None,
                two_sided_turnover: None,
                rank_autocorr_1d: None,
                positive_year_ratio: None,
                folded_count: 0,
                has_fingerprint: false,
                active_slices,
                total_slices,
            });
        }
    }
    Ok(out)
}

pub(super) fn load_factor_set_slices_in(
    db: &Connection,
    set_id: i64,
) -> Result<Vec<FactorSetSliceRecord>> {
    let mut stmt = db.prepare_cached(
        "SELECT set_id, segment_seq, slice_seq, window_start, window_end, effective_date,
                eval_config_hash, factor_ids_json, quota_shortfalls_json,
                replaced_count, jaccard_prev, created_at, cne5_json
         FROM study_factor_set_slices
         WHERE set_id = ?1
         ORDER BY slice_seq ASC",
    )?;
    let mut rows = stmt.query([set_id])?;
    let mut out = Vec::new();
    let mut all_ids = Vec::new();
    while let Some(r) = rows.next()? {
        let raw_ids: String = r.get(7)?;
        let factor_ids: Vec<i64> = serde_json::from_str(&raw_ids)?;
        all_ids.extend_from_slice(&factor_ids);
        out.push(FactorSetSliceRecord {
            cne5: r
                .get::<_, Option<String>>(12)?
                .as_deref()
                .map(serde_json::from_str)
                .transpose()?,
            set_id: r.get(0)?,
            segment_seq: r.get(1)?,
            slice_seq: r.get::<_, i64>(2)?.max(0) as usize,
            window_start: r.get(3)?,
            window_end: r.get(4)?,
            effective_date: r.get(5)?,
            eval_config_hash: r.get(6)?,
            factor_ids,
            field_group_counts: BTreeMap::new(),
            quota_shortfalls: parse_shortfalls_json(r.get(8)?)?,
            replaced_count: r.get::<_, i64>(9)?.max(0) as usize,
            jaccard_prev: r.get(10)?,
            created_at: r.get(11)?,
        });
    }
    let fg_map = load_factor_field_groups_map_in(db, &all_ids)?;
    for slice in &mut out {
        slice.field_group_counts = count_field_groups(
            slice
                .factor_ids
                .iter()
                .filter_map(|fid| fg_map.get(fid).map(Vec::as_slice)),
        );
    }
    Ok(out)
}

fn insert_slices_in(
    db: &Connection,
    set_id: i64,
    slices: &[FactorSetSliceRecord],
    stamp: &str,
) -> Result<()> {
    let mut stmt = db.prepare_cached(
        "INSERT INTO study_factor_set_slices(
            set_id, segment_seq, slice_seq, window_start, window_end, effective_date,
            eval_config_hash, factor_ids_json, quota_shortfalls_json,
            replaced_count, jaccard_prev, created_at, cne5_json
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
    )?;
    for s in slices {
        let created_at = if s.created_at.is_empty() {
            stamp
        } else {
            s.created_at.as_str()
        };
        stmt.execute(params![
            set_id,
            s.segment_seq,
            s.slice_seq as i64,
            s.window_start,
            s.window_end,
            s.effective_date,
            s.eval_config_hash,
            serde_json::to_string(&s.factor_ids)?,
            serialize_shortfalls_json(&s.quota_shortfalls)?,
            s.replaced_count as i64,
            s.jaccard_prev,
            created_at,
            s.cne5.as_ref().map(serde_json::to_string).transpose()?,
        ])?;
    }
    Ok(())
}

fn has_segment_slices_in(db: &Connection, set_id: i64, segment: i32) -> Result<bool> {
    Ok(db
        .prepare_cached(
            "SELECT 1 FROM study_factor_set_slices WHERE set_id = ?1 AND segment_seq = ?2 LIMIT 1",
        )?
        .exists(params![set_id, segment])?)
}

enum RollingMembers<'a> {
    Slices(Option<i64>),
    Checkpoint(&'a [RollingWindow]),
    Detached(&'a [FactorSetSliceRecord]),
}

fn validate_rolling_publication_in(
    tx: &Transaction<'_>,
    study: &StudyRecord,
    set_id: i64,
    source: RollingMembers<'_>,
) -> Result<()> {
    let max_watermark: Option<String> = tx.query_row(
        "SELECT json_extract(spec_json, '$.max_discovery_end_date')
         FROM study_factor_sets WHERE id=?1 AND study_id=?2",
        params![set_id, study.id],
        |row| row.get(0),
    )?;
    check_rolling_members(tx, study, set_id, source, max_watermark)
}

fn check_rolling_members(
    tx: &Transaction<'_>,
    study: &StudyRecord,
    set_id: i64,
    source: RollingMembers<'_>,
    max_watermark: Option<String>,
) -> Result<()> {
    let segment_end = study
        .current_segment()
        .filter(|_| !study.ignore_discovery_watermark)
        .and_then(|segment| segment.end_date.as_deref())
        .map(|raw| study::segment_end_trade_date(&study.market, raw))
        .transpose()?
        .map(|date| date.to_string());
    if segment_end.is_none() && max_watermark.is_none() {
        return Ok(());
    }

    let mut members;
    let mut rows = match source {
        RollingMembers::Slices(previous_max) => {
            // Check newly selected members even if already attached, plus
            // missing study links the union rebuild would add for old slices.
            members = tx.prepare_cached(
                "SELECT s.slice_seq, f.id, f.discovery_end_date
                 FROM study_factor_set_slices s
                 JOIN json_each(s.factor_ids_json) member
                 JOIN factors f ON f.id = member.value
                 WHERE s.set_id = ?1
                   AND (?2 IS NULL OR s.slice_seq > ?2 OR NOT EXISTS (
                       SELECT 1 FROM study_factors WHERE study_id = ?3 AND factor_id = f.id
                   ))",
            )?;
            members.query(params![set_id, previous_max, study.id])?
        }
        other => {
            let selected: Vec<_> = match other {
                RollingMembers::Checkpoint(windows) => {
                    windows.iter().map(|w| &w.selected).collect()
                }
                RollingMembers::Detached(slices) => slices.iter().map(|s| &s.factor_ids).collect(),
                RollingMembers::Slices(_) => unreachable!(),
            };
            members = tx.prepare_cached(
                "SELECT s.key, f.id, f.discovery_end_date FROM json_each(?1) s
                 JOIN json_each(s.value) member JOIN factors f ON f.id = member.value",
            )?;
            members.query([serde_json::to_string(&selected)?])?
        }
    };
    while let Some(row) = rows.next()? {
        let date: Option<String> = row.get(2)?;
        let violation = if let (Some(day), Some(end)) = (&date, &segment_end)
            && day > end
        {
            format!(
                "exceeds study #{} segment {} end {end}",
                study.id, study.current_segment_seq
            )
        } else if let Some(max) = max_watermark.as_deref()
            && !passes_max_watermark(date.as_deref(), Some(max))
        {
            format!("violates max_discovery_end_date {max}")
        } else {
            continue;
        };
        let slice: i64 = row.get(0)?;
        let id: i64 = row.get(1)?;
        return Err(StudyBoundaryViolation(format!(
            "rolling factor set #{set_id} slice #{slice} factor #{id} discovery_end_date {} {violation}",
            date.as_deref().unwrap_or("NULL")
        )));
    }
    Ok(())
}

pub(super) fn attach_detached_in(
    tx: &Transaction<'_>,
    study: &StudyRecord,
    plan: &CombineRollingPlan,
    slices: &[FactorSetSliceRecord],
) -> Result<()> {
    snapshot::validate_new(tx, study, plan.slices[0].set_id, slices, Some(plan))?;
    check_rolling_members(
        tx,
        study,
        plan.slices[0].set_id,
        RollingMembers::Detached(slices),
        plan.spec.max_discovery_end_date.map(|d| d.to_string()),
    )?;
    let stamp = now();
    let mut stmt = tx.prepare_cached(
        "INSERT OR IGNORE INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at)
         VALUES (?1,?2,'evaluated','seeded',?3,?3)",
    )?;
    for id in slices
        .iter()
        .flat_map(|s| &s.factor_ids)
        .collect::<BTreeSet<_>>()
    {
        stmt.execute(params![study.id, id, stamp])?;
    }
    Ok(())
}

fn recompute_rolling_items_in(
    db: &Connection,
    study_id: i64,
    set_id: i64,
    stamp: &str,
) -> Result<usize> {
    let slices = load_factor_set_slices_in(db, set_id)?;
    let total_slices = slices.len();
    let mut counts: BTreeMap<i64, usize> = BTreeMap::new();
    for s in &slices {
        let mut seen = BTreeSet::new();
        for &fid in &s.factor_ids {
            if seen.insert(fid) {
                *counts.entry(fid).or_insert(0) += 1;
            }
        }
    }
    let mut attach_stmt = db.prepare_cached(
        "INSERT OR IGNORE INTO study_factors(study_id, factor_id, status, origin, added_at, updated_at)
         VALUES (?1, ?2, 'evaluated', 'seeded', ?3, ?3)",
    )?;
    for &fid in counts.keys() {
        attach_stmt.execute(params![study_id, fid, stamp])?;
    }
    db.execute(
        "DELETE FROM study_factor_set_items WHERE set_id = ?1",
        [set_id],
    )?;
    let mut item_stmt = db.prepare_cached(
        "INSERT INTO study_factor_set_items(set_id, factor_id, folded_count, active_slices, total_slices)
         VALUES (?1, ?2, 0, ?3, ?4)",
    )?;
    for (&fid, &active) in &counts {
        item_stmt.execute(params![set_id, fid, active as i64, total_slices as i64])?;
    }
    Ok(counts.len())
}
