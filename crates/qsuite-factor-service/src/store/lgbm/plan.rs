//! A publication is evidence for replay. Only its effective folds and
//! continuation semantics belong to the logical identity.
use super::active_folds::{TrainingFold, training_folds};
use super::*;
use FactorServiceError::Conflict;
use qsuite_core::TradeDate;
use qsuite_factor_types::combine::{CombineColumns, CombineSlice, FoldSummary};

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub(in crate::store) enum Source {
    Fixed,
    ScopedFixed(String),
    Rolling(Box<CombineRollingPlan>),
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub(super) struct FrozenPlan {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    scope: Option<TrainingScope>,
    #[serde(default)]
    key_version: u8,
    pub key: String,
    source: Source,
    pub(super) folds: Option<Vec<TrainingFold>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) feature_neutralize: Option<qsuite_factor_types::combine::FeatureNeutralizeConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    feature_neutralize_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) cne5_observation_digest: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct TrainingScope {
    #[serde(flatten)]
    sampling: qsuite_factor_types::combine::Sampling,
    selection_scope: Option<String>,
    benchmark: String,
    min_list_days: i32,
}

impl TrainingScope {
    fn from_config(
        config: &CombineConfig,
        benchmark: &str,
        min_list_days: i32,
        source: &Source,
    ) -> Result<Option<Self>> {
        let selection_scope = match source {
            Source::Fixed => None,
            Source::ScopedFixed(scope) => Some(scope.clone()),
            Source::Rolling(p) => p.spec.scope_universe.clone(),
        };
        if selection_scope.is_some() && selection_scope != config.scope_universe {
            return Err(missing("与选片范围一致的 scope_universe"));
        }
        Ok(config
            .sampling()
            .filter(|s| s.scope_universe.is_some())
            .map(|sampling| Self {
                sampling,
                selection_scope,
                benchmark: benchmark.to_owned(),
                min_list_days,
            }))
    }
}

fn missing(what: &str) -> FactorServiceError {
    Conflict(format!(
        "无法还原原训练计划，缺少{what}。请研究员按原意显式指定固定列或重建滚动因子集，换名新建组合。"
    ))
}

fn require_set(db: &Connection, study: i64, id: i64) -> Result<()> {
    if !db
        .prepare_cached("SELECT 1 FROM study_factor_sets WHERE study_id=? AND id=?")?
        .exists(params![study, id])?
    {
        return Err(missing("筛选依赖集合的成员"));
    }
    Ok(())
}

fn set_members(db: &Connection, study: i64, id: i64) -> Result<Vec<i64>> {
    require_set(db, study, id)?;
    Ok(db
        .prepare_cached(
            "SELECT factor_id FROM study_factor_set_current_items WHERE set_id=? ORDER BY factor_id",
        )?
        .query_map([id], |r| r.get(0))?
        .collect::<rusqlite::Result<_>>()?)
}

// Direct training must never train on just the already attached subset.
pub(in crate::store) fn check_direct_snapshot(
    db: &Connection,
    study: &StudyRecord,
    set_id: i64,
) -> Result<()> {
    let Some(version) = factor_sets::snapshot_version(db, set_id)? else {
        return Ok(());
    };
    factor_sets::snapshot_members(db, set_id, version)?;
    if db
        .prepare_cached(
            "SELECT 1 FROM study_factor_set_current_items m
         LEFT JOIN study_factors sf ON sf.study_id=?2 AND sf.factor_id=m.factor_id
         WHERE m.set_id=?1 AND (sf.status IS NULL OR sf.status NOT IN ('evaluated','accepted'))",
        )?
        .exists(params![set_id, study.id])?
    {
        return Err(FactorServiceError::InvalidInput(format!(
            "factor set #{set_id} requires all snapshot members to be evaluated or accepted in this study"
        )));
    }
    Ok(())
}

pub(in crate::store) fn check_snapshot(plan: &CombineRollingPlan) -> Result<()> {
    let Some(members) = &plan.parent_snapshot else {
        return if plan.spec.parent_snapshot_version.is_none() {
            Ok(())
        } else {
            Err(missing("滚动父集的靶场快照"))
        };
    };
    let ids = plan.parent_ids.as_deref().unwrap_or_default();
    if plan.spec.parent_snapshot_version.is_none_or(|v| v <= 0)
        || members.is_empty()
        || !ids.iter().copied().eq(members.iter().map(|m| m.factor_id))
        || ids.windows(2).any(|pair| pair[0] >= pair[1])
        || plan
            .slices
            .iter()
            .flat_map(|s| &s.factor_ids)
            .any(|id| ids.binary_search(id).is_err())
    {
        return Err(missing("与已发布切片一致的滚动父集快照"));
    }
    Ok(())
}

pub(in crate::store) fn selection(db: &Connection, study: &StudyRecord, id: i64) -> Result<Source> {
    let raw: String = db
        .query_row(
            "SELECT spec_json FROM study_factor_sets WHERE study_id=? AND id=?",
            params![study.id, id],
            |row| row.get(0),
        )
        .optional()?
        .ok_or_else(|| missing("原集合和续滚选列规则"))?;
    let mut spec: FactorSetFilterSpec = serde_json::from_str(&raw)
        .map_err(|_| missing("可读取的原集合筛选条件和完整的选列规则"))?;
    let slices = factor_sets::load_factor_set_slices_in(db, id)?;
    let Some(rule) = spec.rolling.as_mut() else {
        return if slices.is_empty() {
            Ok(spec
                .scope_universe
                .map_or(Source::Fixed, Source::ScopedFixed))
        } else {
            Err(missing("续滚选列规则"))
        };
    };
    if slices.is_empty()
        || slices
            .windows(2)
            .any(|w| w[0].effective_date >= w[1].effective_date)
    {
        return Err(missing("按生效日期排列的已发布切片"));
    }
    if rule.watermark_mode.is_none()
        && (spec.parent_snapshot_version.is_some() || !study.ignore_discovery_watermark)
    {
        rule.watermark_mode = Some(RollingWatermarkMode::SliceEnd);
    }
    // Rolling windows have their own schedule and correlation pass. These
    // fields apply only to the static point-in-time builder.
    spec.eval_start = None;
    spec.eval_end = None;
    spec.exact_orthogonal = false;
    let (parent_ids, parent_snapshot) =
        match (spec.parent_set_id.take(), spec.parent_snapshot_version) {
            (Some(parent), Some(version)) => {
                require_set(db, study.id, parent)?;
                let members = factor_sets::snapshot_members(db, parent, version)?;
                (
                    Some(members.iter().map(|m| m.factor_id).collect()),
                    Some(members),
                )
            }
            (Some(parent), None) => {
                if factor_sets::snapshot_version(db, parent)?.is_some() {
                    return Err(missing("滚动父集的靶场快照版本"));
                }
                (Some(set_members(db, study.id, parent)?), None)
            }
            (None, Some(_)) => return Err(missing("绑定快照的滚动父集")),
            (None, None) => (None, None),
        };
    for excluded in std::mem::take(&mut spec.exclude_set_ids) {
        spec.exclude_ids
            .extend(set_members(db, study.id, excluded)?);
    }
    spec.exclude_ids.sort_unstable();
    spec.exclude_ids.dedup();
    spec.sources.sort_by_key(ToString::to_string);
    spec.sources.dedup();
    spec.exclude_sources.sort_by_key(ToString::to_string);
    spec.exclude_sources.dedup();
    spec.include_field_groups.sort();
    spec.include_field_groups.dedup();
    spec.exclude_field_groups.sort();
    spec.exclude_field_groups.dedup();
    if spec
        .neutralize
        .is_some_and(|n| n.to_string() == study.neutralize)
    {
        spec.neutralize = None;
    }
    let plan = CombineRollingPlan {
        spec,
        parent_ids,
        parent_snapshot,
        slices,
    };
    check_snapshot(&plan)?;
    Ok(Source::Rolling(Box::new(plan)))
}

// Canonicalize only the identity. Keep the published rules intact for
// continuation, including checkpoint fingerprints and window details.
pub(in crate::store) fn effective_rule(spec: &FactorSetFilterSpec) -> Result<FactorSetFilterSpec> {
    let mut spec = spec.clone();
    if spec.uses_cne5() {
        spec.cne5.cne5_ret_kind = Some(spec.cne5.effective_ret_kind());
    }
    // Version numbers are local to a set. Frozen members identify the pool.
    spec.parent_snapshot_version = None;
    let mut seen = BTreeSet::new();
    // Mandatory factors fill seats in first-occurrence order.
    spec.include_ids.retain(|&id| seen.insert(id));
    let sources = [FactorSource::Manual, FactorSource::Llm, FactorSource::Gp];
    let allowed: Vec<_> = sources
        .into_iter()
        .filter(|&s| spec.allows_source(s))
        .collect();
    if allowed.is_empty() {
        spec.sources.clear();
        spec.exclude_sources = sources.to_vec();
    } else {
        spec.sources = if allowed.len() == sources.len() {
            Vec::new()
        } else {
            allowed
        };
        spec.exclude_sources.clear();
    }
    let quotas = spec.resolved_field_group_quotas().map_err(Conflict)?;
    spec.field_group_quotas.clear();
    for (group, quota) in quotas {
        let min = (quota.min != 0).then_some(quota.min);
        let max = quota
            .max
            .filter(|&n| spec.max_factors.is_none_or(|cap| n < cap));
        if min.is_some() || max.is_some() {
            spec.field_group_quotas.insert(
                group,
                FieldGroupQuota {
                    min,
                    max,
                    ..Default::default()
                },
            );
        }
    }
    let rule = spec
        .rolling
        .as_mut()
        .ok_or_else(|| missing("续滚选列规则"))?;
    if rule
        .max_replacements
        .zip(spec.max_factors)
        .is_some_and(|(n, cap)| n >= cap)
    {
        rule.max_replacements = None;
    }
    if rule.max_replacements.is_none()
        && spec.min_net_top5_excess_5d.is_none()
        && spec.min_net_top5_excess_10d.is_none()
        && !matches!(
            spec.sort_by,
            FactorSetPriority::NetTop5Excess5d
                | FactorSetPriority::NetTop5Excess10d
                | FactorSetPriority::CustomNetHeadExcess
        )
    {
        spec.round_trip_cost_bps = None;
    }
    Ok(spec)
}

pub(super) fn submission_source(
    db: &Connection,
    study: &StudyRecord,
    set_id: Option<i64>,
) -> Result<Source> {
    match set_id {
        None => Ok(Source::Fixed),
        Some(id) => {
            check_direct_snapshot(db, study, id)?;
            selection(db, study, id)
        }
    }
}

pub(super) fn slices(source: &Source) -> &[FactorSetSliceRecord] {
    match source {
        Source::Fixed | Source::ScopedFixed(_) => &[],
        Source::Rolling(p) => &p.slices,
    }
}

fn gru_publication(
    db: &Connection,
    study_id: i64,
    set_id: i64,
) -> Result<(Vec<FactorSetSliceRecord>, Option<String>)> {
    let bound: bool = db
        .query_row(
            "SELECT json_extract(spec_json,'$.parent_snapshot_version') IS NOT NULL
             OR (json_type(spec_json,'$.rolling') IS 'object'
                 AND EXISTS (SELECT 1 FROM study_factor_set_arena_versions WHERE set_id=s.parent_set_id))
         FROM study_factor_sets s WHERE study_id=? AND id=?",
            params![study_id, set_id],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(|| missing("GRU 训练使用的课题因子集"))?;
    if !bound {
        return Ok((factor_sets::load_factor_set_slices_in(db, set_id)?, None));
    }
    let study = load_study(db, Some(study_id))?;
    let Source::Rolling(plan) = selection(db, &study, set_id)? else {
        return Err(missing("GRU 续滚切片"));
    };
    // GRU extends a study-local set. Identical worker inputs may still
    // correspond to different candidate pools or rules in later segments.
    let key = serde_json::to_vec(&(
        "gru_arena_parent_v1",
        study_id,
        effective_rule(&plan.spec)?,
        &plan.parent_snapshot,
        plan.slices[0].segment_seq,
    ))?;
    Ok((plan.slices, Some(format!("{:x}", Sha256::digest(key)))))
}

impl FactorService {
    pub fn gru_training_publication(
        &self,
        study_id: i64,
        set_id: i64,
    ) -> Result<(Vec<FactorSetSliceRecord>, Option<String>)> {
        let mut db = self.initialized_reader()?;
        let tx = db.transaction()?;
        gru_publication(&tx, study_id, set_id)
    }
}

fn combine_slices(source: &Source) -> Result<Vec<CombineSlice>> {
    slices(source)
        .iter()
        .map(|s| {
            Ok(CombineSlice {
                slice_seq: s.slice_seq,
                effective_date: parse_stored(s.effective_date.clone())?,
                factor_ids: s.factor_ids.clone(),
            })
        })
        .collect()
}

/// Extras identify columns in the unified matrix. An overlap marks the
/// primary column in place. Only previously unseen columns are appended.
pub(super) fn extra_ids_in_feature_order(ids: &[i64], config: &CombineConfig) -> Result<Vec<i64>> {
    let Some(extra) = config.extra_factor_ids.as_deref() else {
        return Ok(Vec::new());
    };
    let columns = CombineColumns::resolve(
        ids.iter().copied().map(Some),
        extra.iter().copied().map(Some),
        config,
    )
    .map_err(|_| missing("原模型的额外输入列"))?;
    Ok(ids
        .iter()
        .copied()
        .zip(&columns.is_extra)
        .filter_map(|(id, &marked)| marked.then_some(id))
        .chain(columns.appended_extra.iter().map(|&i| extra[i]))
        .collect())
}

pub(super) struct Inputs<'a> {
    pub study: &'a StudyRecord,
    pub ids: &'a [i64],
    pub config: &'a CombineConfig,
    pub dates: Option<&'a [TradeDate]>,
}

impl Inputs<'_> {
    pub(super) fn resolve(
        &self,
        source: Source,
        reject: fn(String) -> FactorServiceError,
    ) -> Result<FrozenPlan> {
        self.resolve_key(source, reject, 1)
    }

    fn resolve_key(
        &self,
        source: Source,
        reject: fn(String) -> FactorServiceError,
        key_version: u8,
    ) -> Result<FrozenPlan> {
        let columns = CombineColumns::resolve(
            self.ids.iter().copied().map(Some),
            self.config
                .extra_factor_ids
                .iter()
                .flatten()
                .copied()
                .map(Some),
            self.config,
        )
        .map_err(|e| reject(e.to_string()))?;
        let published = combine_slices(&source)?;
        let study = self.study;
        let folds = training_folds(
            study,
            study.current_segment_seq,
            &published,
            self.config,
            self.dates,
        )?;
        let mut digest = Sha256::new();
        let segment = study.current_segment().ok_or_else(|| missing("原样本段"))?;
        digest.update(serde_json::to_vec(&(
            "combine_plan_v1",
            &study.market,
            &study.bar_interval,
            &study.universe,
            &study.benchmark,
            study.min_list_days,
            &study.neutralize,
            &study.exec_price,
            &segment.start_date,
            &segment.end_date,
            self.config.canonical_dedup_key()?,
        ))?);
        if let Source::Rolling(p) = &source {
            // Only hysteresis consumes incumbents as a selection constraint.
            // A skipped window's display order never identifies a model.
            let last = p.slices.last().ok_or_else(|| missing("滚动末片"))?;
            let effective;
            let rules = if key_version == 0 {
                &p.spec
            } else {
                effective = effective_rule(&p.spec)?;
                &effective
            };
            let incumbents = rules
                .rolling
                .as_ref()
                .and_then(|r| r.max_replacements)
                .map(|_| last.factor_ids.iter().collect::<BTreeSet<_>>());
            digest.update(serde_json::to_vec(&(
                "rolling",
                rules,
                &p.parent_ids,
                p.spec
                    .rolling
                    .as_ref()
                    .filter(|r| r.watermark_mode == Some(RollingWatermarkMode::SegmentEnd))
                    .map(|_| p.slices[0].segment_seq),
                incumbents,
            ))?);
            if let Some(snapshot) = &p.parent_snapshot {
                digest.update(serde_json::to_vec(&("arena_snapshot_v1", snapshot))?);
            }
        } else if let Source::ScopedFixed(scope) = &source {
            digest.update(serde_json::to_vec(&("scoped_fixed", scope))?);
        } else {
            digest.update(b"fixed");
        }
        let mut ids = self.ids.to_vec();
        if let Some(extra) = &self.config.extra_factor_ids {
            ids.extend(columns.appended_extra.iter().map(|&i| extra[i]));
        }
        if let Some(folds) = &folds {
            let by_seq: BTreeMap<_, _> = published.iter().map(|s| (s.slice_seq, s)).collect();
            for (index, fold) in folds.iter().enumerate() {
                if let Some(seq) = fold.slice_seq {
                    let slice = by_seq
                        .get(&seq)
                        .ok_or_else(|| missing("有效折对应的切片"))?;
                    let active = columns.active_columns(slice).map_err(|err| {
                        reject(format!(
                            "fold #{index} (prediction starts {}): {err}",
                            fold.pred[0]
                        ))
                    })?;
                    let members: Vec<_> = active.iter().map(|&i| ids[usize::from(i)]).collect();
                    digest.update(fold.identity(&members)?);
                } else {
                    digest.update(fold.identity(&ids)?);
                }
            }
        } else {
            // Offline callers may submit before a market is mounted. Retain all
            // source evidence, and resolve the calendar before worker submission.
            digest.update(serde_json::to_vec(&ids)?);
            for s in published {
                digest.update(serde_json::to_vec(&(s.effective_date, s.factor_ids))?);
            }
        }
        Ok(FrozenPlan {
            feature_neutralize: self.config.feature_neutralize.clone(),
            feature_neutralize_version: self
                .config
                .feature_neutralize
                .as_ref()
                .map(|_| qsuite_factor_types::combine::FEATURE_NEUTRALIZE_VERSION.into()),
            cne5_observation_digest: None,
            scope: TrainingScope::from_config(
                self.config,
                &study.benchmark,
                study.min_list_days,
                &source,
            )?,
            key_version,
            key: format!("{:x}", digest.finalize()),
            source,
            folds,
        })
    }

    pub fn restore(&self, db: &Connection, run: &StudyCombineRunRecord) -> Result<FrozenPlan> {
        let raw: Option<String> = db.query_row(
            "SELECT training_plan_json FROM study_combine_runs WHERE task_id=?",
            [run.id],
            |r| r.get(0),
        )?;
        let saved = raw
            .as_deref()
            .map(serde_json::from_str::<FrozenPlan>)
            .transpose()?;
        let revision = saved
            .as_ref()
            .and_then(|p| p.cne5_observation_digest.clone());
        let legacy = saved.is_none();
        let prior_key = saved.as_ref().is_some_and(|p| p.key_version == 0);
        let (source, saved_key) = if let Some(plan) = saved {
            plan.check_feature(self.config)?;
            if plan.scope
                != TrainingScope::from_config(
                    self.config,
                    &self.study.benchmark,
                    self.study.min_list_days,
                    &plan.source,
                )?
            {
                return Err(missing("与原模型一致的 scope_universe 与预测设置"));
            }
            (plan.source, plan.folds.map(|_| plan.key))
        } else if self.config.scope_universe.is_some() || self.config.feature_neutralize.is_some() {
            return Err(missing("子池或 feature_neutralize 任务的冻结计划"));
        } else {
            let sid = run
                .factor_set_id
                .ok_or_else(|| missing("固定列或滚动列的来源、原切片及续滚选列规则"))?;
            (selection(db, self.study, sid)?, None)
        };
        if let Source::Rolling(p) = &source {
            check_snapshot(p)?;
        }
        super::runs::validate_frozen_inputs(db, run, slices(&source), self.study)?;
        let mut plan = self.resolve(source, Conflict)?;
        plan.cne5_observation_digest = revision;
        if legacy
            && run.done_folds > 0
            && run.total_folds > 0
            && plan
                .folds
                .as_ref()
                .is_some_and(|folds| folds.len() != run.total_folds)
        {
            return Err(missing("与原任务进度相符的折和切片"));
        }
        if let Some(saved) = saved_key
            && saved != plan.key
            && (!prior_key || self.resolve_key(plan.source.clone(), Conflict, 0)?.key != saved)
        {
            return Err(missing("与冻结计划一致的交易日历、训练列或筛选条件"));
        }
        Ok(plan)
    }
}

impl FrozenPlan {
    pub(super) fn check_feature(&self, config: &CombineConfig) -> Result<()> {
        if self.feature_neutralize != config.feature_neutralize
            || self.feature_neutralize_version.as_deref()
                != config
                    .feature_neutralize
                    .as_ref()
                    .map(|_| qsuite_factor_types::combine::FEATURE_NEUTRALIZE_VERSION)
        {
            return Err(missing("匹配的 feature_neutralize 配置或算法版本"));
        }
        Ok(())
    }

    // Before first binding the calendar is a preview for admission only.
    // Freeze the publication independently of the live set immediately.
    pub(super) fn pending(mut self) -> Self {
        self.folds = None;
        self.cne5_observation_digest = None;
        self
    }

    // Keep the execution data revision in the global identity. A study's
    // admission key stays independent of the fee and the current manifest.
    pub fn model_hash(&self, snapshot: &str) -> Result<String> {
        let mut bytes = serde_json::to_vec(&("combine_model_v1", snapshot, &self.key))?;
        if let Some(revision) = &self.cne5_observation_digest {
            bytes.extend(serde_json::to_vec(&("cne5_observation_digest", revision))?);
        }
        Ok(format!("{:x}", Sha256::digest(bytes)))
    }

    pub fn slices(&self) -> &[FactorSetSliceRecord] {
        slices(&self.source)
    }

    pub fn check_report(&self, folds: &[FoldSummary]) -> Result<()> {
        if let Some(planned) = &self.folds
            && !planned
                .iter()
                .cloned()
                .eq(folds.iter().map(TrainingFold::from_report))
        {
            return Err(Conflict(
                "训练结果的折日期或切片与冻结计划不一致，请核对交易日历和原始输入后换名新建。"
                    .into(),
            ));
        }
        Ok(())
    }
}

/// Fold summaries prove fixed input use on completed models. A NULL
/// association on an unfinished run has no such evidence.
fn archived_source(
    db: &Connection,
    study: &StudyRecord,
    id: i64,
    spec: &LgbmFactorSpec,
) -> Result<Source> {
    if spec.folds.is_empty() {
        return Err(missing("已归档的训练折"));
    }
    if spec.folds.iter().all(|f| f.slice_seq.is_none()) {
        return Ok(Source::Fixed);
    }
    // The display link may point at a later evaluation in another set.
    // Only the publication recorded at registration proves the original rule.
    let set_id = db
        .query_row(
            "SELECT factor_set_id FROM factor_combine_specs WHERE factor_id=?",
            [id],
            |r| r.get::<_, Option<i64>>(0),
        )?
        .ok_or_else(|| missing("原滚动集合的已发布切片和续滚选列规则"))?;
    let source = selection(db, study, set_id)?;
    let columns = CombineColumns::resolve(
        spec.input_factors.iter().map(|f| f.id),
        spec.extra_factors.iter().map(|f| f.id),
        &spec.combine_config,
    )
    .map_err(|_| missing("原模型的额外输入列"))?;
    let published = combine_slices(&source)?;
    let by_seq: BTreeMap<_, _> = published.iter().map(|s| (s.slice_seq, s)).collect();
    for fold in &spec.folds {
        let slice = fold
            .slice_seq
            .and_then(|n| by_seq.get(&n))
            .ok_or_else(|| missing("原训练折引用的切片及续滚规则"))?;
        columns
            .active_columns(slice)
            .map_err(|_| missing("原训练折引用的有序输入列"))?;
    }
    Ok(source)
}

impl Inputs<'_> {
    fn legacy_model_key(&self, db: &Connection, id: i64) -> Result<Option<String>> {
        let spec = load_spec(db, self.study.id, id)?;
        if &spec.train_universe
            != self
                .config
                .scope_universe
                .as_ref()
                .unwrap_or(&self.study.universe)
            || spec.train_benchmark != self.study.benchmark
            || spec.train_min_list_days != self.study.min_list_days
            || spec.combine_config.canonical_dedup_key()? != self.config.canonical_dedup_key()?
        {
            return Ok(None);
        }
        let ids = spec
            .input_factors
            .iter()
            .map(|s| s.id)
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| missing("原模型的输入列编号"))?;
        if !spec
            .extra_factors
            .iter()
            .map(|f| f.id)
            .eq(extra_ids_in_feature_order(&ids, &spec.combine_config)?
                .into_iter()
                .map(Some))
        {
            return Err(missing("原模型的额外输入列编号及次序"));
        }
        let source = model_source(db, self.study, id)?;
        let inputs = Inputs {
            ids: &ids,
            config: &spec.combine_config,
            ..*self
        };
        let plan = inputs.resolve(source, Conflict)?;
        if plan.folds.is_none() {
            return Err(missing("用于核对历史各折日期的交易日历"));
        }
        plan.check_report(&spec.folds)?;
        Ok(Some(plan.key))
    }

    // Runs reserve the plan while active. A matching completed model
    // reserves it only at fees already evaluated in this study.
    pub fn reserve(
        &self,
        db: &Connection,
        plan: &FrozenPlan,
        name: Option<&str>,
        current_run: Option<i64>,
    ) -> Result<Option<i64>> {
        let study = self.study;
        let owner: Option<i64> = if let Some(name) = name {
            db.query_row(
                "SELECT id FROM factors WHERE market=? AND name=?",
                params![study.market, name],
                |r| r.get(0),
            )
            .optional()?
        } else {
            None
        };
        let mut active = db.prepare(
            "SELECT r.task_id,r.target_name,
                CASE WHEN json_extract(r.training_plan_json,'$.key_version')=1
                     THEN json_extract(r.training_plan_json,'$.key') END,
                json_type(r.training_plan_json,'$.folds') IS 'null'
             FROM study_combine_runs r JOIN tasks t USING(task_id)
             WHERE r.study_id=? AND t.status IN ('queued','running','pausing','paused')",
        )?;
        let mut rows = active.query([study.id])?;
        while let Some(r) = rows.next()? {
            let id: i64 = r.get(0)?;
            if Some(id) == current_run {
                continue;
            }
            if name.is_some() && name == r.get::<_, Option<String>>(1)?.as_deref() {
                return Err(Conflict(format!("name reserved by combine run #{id}")));
            }
            let key: Option<String> = r.get(2)?;
            let pending: bool = r.get(3)?;
            // A publication can change the calendar while two tasks wait.
            // If plans coalesce, only the earlier pending reservation wins.
            if pending && current_run.is_some_and(|own| own < id) {
                continue;
            }
            let matches = if let Some(key) = key
                && !pending
            {
                key == plan.key
            } else {
                let run = super::runs::run_record(db, id)?;
                let other = Inputs {
                    ids: &run.input_factor_ids,
                    config: &run.combine_config,
                    ..*self
                };
                match other.restore(db, &run) {
                    Ok(other) => other.key == plan.key,
                    Err(Conflict(_)) => false, // unrecoverable legacy task, isolated at execution
                    Err(e) => return Err(e),
                }
            };
            if matches {
                return Err(Conflict(format!(
                    "same combination already exists as combine run #{id}"
                )));
            }
        }
        let mut stmt = db.prepare(
            "SELECT s.factor_id,
             CASE WHEN json_extract(s.training_plan_json,'$.key_version')=1 THEN json_extract(s.training_plan_json,'$.key') END,
             EXISTS(SELECT 1 FROM study_segment_evals se JOIN factor_evals e ON e.id=se.eval_id
                    WHERE se.study_id=?1 AND se.factor_id=s.factor_id AND se.segment_seq<=?2
                      AND coalesce(e.fee_bps,0.0)=?3)
             FROM study_factors sf JOIN factor_combine_specs s ON s.factor_id=sf.factor_id
             WHERE sf.study_id=?1 AND (json_type(s.training_plan_json,'$.key_version') IS NULL OR json_extract(s.training_plan_json,'$.key')=?4)
             ORDER BY s.factor_id")?;
        let fee = qsuite_factor_types::eval::normalize_fee_bps(study.fee_bps);
        let mut rows = stmt.query(params![study.id, study.current_segment_seq, fee, plan.key])?;
        let mut reuse = None;
        while let Some(r) = rows.next()? {
            let id: i64 = r.get(0)?;
            if r.get::<_, Option<String>>(1)?.is_none() {
                match self.legacy_model_key(db, id) {
                    Ok(Some(key)) if key == plan.key => {}
                    Err(Conflict(msg)) if owner == Some(id) => {
                        return Err(Conflict(format!(
                            "模型 #{id} 无法核实原计划和续滚规则。{msg}"
                        )));
                    }
                    Ok(_) | Err(Conflict(_)) => continue,
                    Err(e) => return Err(e),
                }
            }
            // A damaged archive cannot be a source for reevaluation, nor
            // prevent a researcher from training a clean, separately named model.
            if let Err(e) = FactorService::require_combine_inputs_in(db, id) {
                if name.is_none() || owner == Some(id) || !matches!(e, Conflict(_)) {
                    return Err(e);
                }
                continue;
            }
            if r.get::<_, bool>(2)? {
                if let (Some(existing_id), Some(name)) = (owner, name) {
                    return Err(FactorServiceError::DuplicateName {
                        existing_id,
                        name: name.into(),
                    });
                }
                return Err(Conflict(format!(
                    "same combination already exists as model #{id}"
                )));
            }
            if reuse.is_none() || owner == Some(id) {
                reuse = Some(id);
            }
        }
        if let (Some(existing_id), Some(name)) = (owner, name)
            && Some(existing_id) != reuse
        {
            return Err(FactorServiceError::DuplicateName {
                existing_id,
                name: name.into(),
            });
        }
        Ok(reuse)
    }
}

impl FactorService {
    pub fn combine_continuation_plan(
        &self,
        study: &StudyRecord,
        id: i64,
        segment: i32,
    ) -> Result<Option<CombineRollingPlan>> {
        let mut conn = self.initialized_reader()?;
        let tx = conn.transaction()?;
        let Source::Rolling(mut plan) = model_source(&tx, study, id)? else {
            return Ok(None);
        };
        let saved: Option<String> = tx
            .query_row(
                "SELECT continuation_slices_json FROM factor_combine_segment_models
             WHERE study_id=? AND factor_id=? AND segment_seq<? ORDER BY segment_seq DESC LIMIT 1",
                params![study.id, id, segment],
                |r| r.get(0),
            )
            .optional()?
            .flatten();
        if let Some(saved) = saved {
            plan.slices = serde_json::from_str(&saved)?;
            if plan.slices.is_empty() {
                return Err(missing("续滚历史切片"));
            }
            check_snapshot(&plan)?;
        }
        Ok(Some(*plan))
    }
}

pub(super) fn model_selection(
    raw: Option<&str>,
    config: &CombineConfig,
    benchmark: &str,
    min_list_days: i32,
) -> Result<String> {
    // Detail and replay need the archived policy, not every rolling window.
    #[derive(serde::Deserialize)]
    struct Header {
        scope: TrainingScope,
    }
    let frozen = raw
        .and_then(|raw| serde_json::from_str::<Header>(raw).ok())
        .ok_or_else(|| missing("子池模型的冻结计划"))?
        .scope;
    if frozen.benchmark != benchmark
        || frozen.min_list_days != min_list_days
        || config.sampling().as_ref() != Some(&frozen.sampling)
        || frozen.selection_scope.is_some() && frozen.selection_scope != config.scope_universe
    {
        return Err(missing("归档模型的 scope_universe 与预测设置"));
    }
    Ok(frozen.selection_scope.unwrap_or_else(|| "all-stock".into()))
}

fn model_source(db: &Connection, study: &StudyRecord, id: i64) -> Result<Source> {
    let raw: Option<String> = db.query_row(
        "SELECT training_plan_json FROM factor_combine_specs WHERE factor_id=?",
        [id],
        |r| r.get(0),
    )?;
    if let Some(raw) = raw {
        let plan = serde_json::from_str::<FrozenPlan>(&raw)?;
        let spec = load_spec(db, study.id, id)?;
        plan.check_feature(&spec.combine_config)?;
        if plan.scope
            != TrainingScope::from_config(
                &spec.combine_config,
                &spec.train_benchmark,
                spec.train_min_list_days,
                &plan.source,
            )?
        {
            return Err(missing("归档模型的 scope_universe 与预测设置"));
        }
        let source = plan.source;
        if let Source::Rolling(p) = &source {
            if p.spec.rolling.is_none() || p.slices.is_empty() {
                return Err(missing("原滚动切片或续滚选列规则"));
            }
            check_snapshot(p)?;
        }
        return Ok(source);
    }
    let spec = load_spec(db, study.id, id)?;
    if spec.combine_config.scope_universe.is_some() {
        return Err(missing("子池模型的冻结计划"));
    }
    archived_source(db, study, id, &spec)
}

pub(in crate::store) fn check_continuation(
    db: &Connection,
    study: &StudyRecord,
    next: i32,
) -> Result<()> {
    let mut stmt = db.prepare(
        "SELECT sf.factor_id FROM study_factors sf JOIN factor_combine_specs s USING(factor_id)
        WHERE sf.study_id=? AND sf.status='accepted'
          ORDER BY sf.factor_id",
    )?;
    for id in stmt.query_map([study.id], |r| r.get(0))? {
        let id = id?;
        let spec = load_spec(db, study.id, id)?;
        spec.require_verified_inputs()?;
        if study.holdout_policy != HoldoutCombinePolicy::RollingContinuation {
            continue;
        }
        let previous = db.query_row(
            "SELECT * FROM factor_combine_segment_models WHERE study_id=? AND factor_id=? AND segment_seq<=?
             ORDER BY segment_seq DESC LIMIT 1", params![study.id,id,next],
            |row| Ok(read_segment_combine_model(row)),
        ).optional()?.transpose()?;
        if let Some(previous) = previous {
            spec.check_segment_inputs(&previous.input_factors, &previous.extra_factors)?;
            if previous.segment_seq == next {
                continue;
            }
        }
        if let Err(e) = model_source(db, study, id) {
            return Err(Conflict(format!(
                "模型 #{id} 缺少续训证据，无法推进到样本段 #{next}。{e} 请替换采纳后再推进。"
            )));
        }
    }
    Ok(())
}

// Only a matching publication is a cache for a frozen selection. A deleted
// or subsequently replaced set must neither redirect nor receive this model's slices.
fn matching_publication(
    db: &Connection,
    study: &StudyRecord,
    plan: &CombineRollingPlan,
) -> Result<Option<Vec<FactorSetSliceRecord>>> {
    let id = plan
        .slices
        .first()
        .ok_or_else(|| missing("原滚动切片"))?
        .set_id;
    let live = match selection(db, study, id) {
        Ok(Source::Rolling(p)) => p,
        Err(Conflict(_)) | Ok(Source::Fixed | Source::ScopedFixed(_)) => return Ok(None),
        Err(e) => return Err(e),
    };
    let same = live.spec == plan.spec
        && live.parent_ids == plan.parent_ids
        && live.parent_snapshot == plan.parent_snapshot
        && live.slices.len() >= plan.slices.len()
        && live.slices.iter().zip(&plan.slices).all(|(a, b)| {
            a.segment_seq == b.segment_seq
                && a.slice_seq == b.slice_seq
                && a.effective_date == b.effective_date
                && a.factor_ids == b.factor_ids
        });
    Ok(same.then_some(live.slices))
}

impl FactorService {
    pub fn published_combine_slices(
        &self,
        study: &StudyRecord,
        plan: &CombineRollingPlan,
        segment: i32,
    ) -> Result<Option<Vec<FactorSetSliceRecord>>> {
        let mut db = self.initialized_reader()?;
        let tx = db.transaction()?;
        Ok(matching_publication(&tx, study, plan)?
            .filter(|s| s.iter().any(|r| r.segment_seq == segment)))
    }

    pub fn publish_combine_slices(
        &self,
        study_id: i64,
        plan: &CombineRollingPlan,
        segment: i32,
        new: &[FactorSetSliceRecord],
    ) -> Result<Vec<FactorSetSliceRecord>> {
        self.write_tx(|tx| {
            let study = load_study(tx, Some(study_id))?;
            study::require_writable_segment(&study, segment)?;
            if let Some(slices) = matching_publication(tx, &study, plan)? {
                if slices.iter().any(|r| r.segment_seq == segment) {
                    return Ok(slices);
                }
                if slices.len() == plan.slices.len() {
                    return Self::append_rolling_in(
                        tx,
                        study_id,
                        plan.slices[0].set_id,
                        segment,
                        new,
                    );
                }
            }
            factor_sets::attach_detached_in(tx, &study, plan, new)?;
            let mut slices = plan.slices.clone();
            slices.extend_from_slice(new);
            Ok(slices)
        })
    }
}

#[cfg(test)]
#[path = "plan_rules_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "arena_plan_tests.rs"]
mod arena_tests;
