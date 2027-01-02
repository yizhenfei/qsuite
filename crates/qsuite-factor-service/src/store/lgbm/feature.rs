//! Compute observation requirements from the same frozen fold boundaries used
//! for training. Neither embargo gaps nor expression warmup require exposures.
use super::*;
use plan::FrozenPlan;
use qsuite_core::TradeDate;
use qsuite_factor_types::FactorSourceSpec;

fn cne5_history(source: &FactorSourceSpec) -> Option<usize> {
    match source {
        FactorSourceSpec::Expr { .. } => None,
        FactorSourceSpec::Gru { gru_config, .. } => gru_config
            .feature_neutralize
            .as_ref()
            .filter(|c| c.is_cne5())
            .map(|_| gru_config.seq_len.saturating_sub(1)),
        FactorSourceSpec::Combine {
            feature_neutralize,
            leg_sources,
            ..
        } => leg_sources
            .iter()
            .filter_map(cne5_history)
            .max()
            .or_else(|| {
                feature_neutralize
                    .as_ref()
                    .filter(|c| c.is_cne5())
                    .map(|_| 0)
            }),
    }
}

pub(super) fn nested_history(
    db: &Connection,
    study: &StudyRecord,
    ids: &[i64],
    config: &CombineConfig,
) -> Result<Option<usize>> {
    let mut history = None;
    if config.is_fixed_weights() {
        for &id in ids {
            let source = eval::load_factor_source_spec_in(
                db,
                id,
                Some((study.id, study.current_segment_seq)),
            )?;
            history = history.max(cne5_history(&source));
        }
    }
    Ok(history)
}

pub(super) fn broadcast_warnings(
    db: &Connection,
    ids: &[i64],
    config: &CombineConfig,
) -> Result<Vec<String>> {
    let mut query = db.prepare_cached("SELECT expr_toml FROM factors WHERE id=?")?;
    let mut warnings = Vec::new();
    for id in ids
        .iter()
        .chain(config.extra_factor_ids.iter().flatten())
        .collect::<BTreeSet<_>>()
    {
        let raw: Option<String> = query.query_row([id], |r| r.get(0))?;
        if let Some(expr) = raw
            && let Ok(factor) = curation::compile(&expr)
            && factor.output_type.shape != qsuite_factor::Shape::Panel
        {
            warnings.push(format!(
                "feature_neutralize 将消去广播列 #{id} 的截面常数分量"
            ));
        }
    }
    Ok(warnings)
}

impl FactorService {
    pub(super) fn feature_revision(
        &self,
        plan: &FrozenPlan,
        nested: Option<usize>,
        snapshot: Option<&str>,
        calendar: Option<&[TradeDate]>,
    ) -> Result<Option<String>> {
        if nested.is_none()
            && !plan
                .feature_neutralize
                .as_ref()
                .is_some_and(|c| c.is_cne5())
        {
            return Ok(None);
        }
        let mut dates = BTreeSet::new();
        if let (Some(folds), Some(calendar)) = (&plan.folds, calendar) {
            for fold in folds {
                for [first, last] in [Some(fold.train), fold.valid, Some(fold.pred)]
                    .into_iter()
                    .flatten()
                {
                    let start = calendar
                        .partition_point(|&d| d < first)
                        .saturating_sub(nested.unwrap_or(0));
                    let end = calendar.partition_point(|&d| d <= last);
                    dates.extend(calendar[start..end].iter().copied());
                }
            }
        }
        self.check_cne5_observations(snapshot, &dates.into_iter().collect::<Vec<_>>())
            .map(Some)
    }

    pub(in crate::store) fn check_cne5_observations(
        &self,
        snapshot: Option<&str>,
        dates: &[TradeDate],
    ) -> Result<String> {
        let error = |reason: String| {
            FactorServiceError::Conflict(format!(
                "feature_neutralize: snapshot {}: {reason}. Rebuild and publish CNE5.",
                snapshot.unwrap_or("unavailable")
            ))
        };
        let (Some(source), Some(snapshot)) = (&self.combine_calendar, snapshot) else {
            return Err(error("missing market snapshot".into()));
        };
        let digest = source
            .cne5_observation_digest(snapshot, dates)
            .map_err(error)?;
        if dates.is_empty() {
            return Err(error(
                "no observation dates available for the requested folds".into(),
            ));
        }
        Ok(digest)
    }
}
