//! Validate only folds used by cross-sectional training. Slice reference
//! integrity and submission-time expression eligibility are separate checks.
use super::*;
use qsuite_core::TradeDate;
use qsuite_factor_types::{
    combine::{CombineColumns, CombineSlice, combine_segment_bounds, schedule_with_slices},
    eval::{EvalConfig, observation_range},
};

/// All published references have already been checked, including those on
/// unused slices. Check width only where the engine would start a fold.
pub(super) fn validate_active_folds(
    study: &StudyRecord,
    segment: i32,
    slices: &[CombineSlice],
    ids: &[i64],
    config: &CombineConfig,
    calendar: Option<&[TradeDate]>,
    reject: fn(String) -> FactorServiceError,
) -> Result<()> {
    let Some(dates) = calendar else { return Ok(()) };
    if slices.is_empty() || study.market != "cn_a" {
        return Ok(());
    }
    let Some(segment) = study.segment(segment) else {
        return Ok(());
    };
    let Some((start, end)) = combine_segment_bounds(
        dates,
        parse_stored(segment.start_date.clone())?,
        segment.end_date.clone().map(parse_stored).transpose()?,
    ) else {
        return Ok(());
    };
    let first = dates.partition_point(|&d| d < start);
    let stop = dates.partition_point(|&d| d <= end);
    let obs = observation_range(first..stop, EvalConfig::new(start).decay);
    let history = config.required_history_days();
    if stop.saturating_sub(first) < 2 || obs.start < history || config.validate().is_err() {
        return Ok(());
    }
    let columns = CombineColumns::resolve(
        ids.iter().copied().map(Some),
        config.extra_factor_ids.iter().flatten().copied().map(Some),
        config,
    )
    .map_err(|err| reject(err.to_string()))?;
    let dates = &dates[obs.start - history..stop];
    let plan = schedule_with_slices(history..history + obs.len(), dates, config, slices);
    let mut previous = None;
    for (index, (fold, slice)) in plan.iter().enumerate() {
        let Some((idx, _)) = *slice else { continue };
        if previous == Some(idx) {
            continue;
        }
        previous = Some(idx);
        if let Err(err) = columns.active_columns(&slices[idx]) {
            return Err(reject(format!(
                "fold #{index} (prediction starts {}): {err}",
                dates[fold.pred.start]
            )));
        }
    }
    Ok(())
}

impl FactorService {
    pub(super) fn combine_dates(&self, set_id: Option<i64>) -> Option<Vec<TradeDate>> {
        set_id?;
        self.combine_calendar.as_ref()?.trading_dates(None)
    }

    pub(super) fn combine_execution_dates(
        &self,
        run: &StudyCombineRunRecord,
    ) -> Result<Option<Vec<TradeDate>>> {
        let (Some(source), Some(_)) = (&self.combine_calendar, run.factor_set_id) else {
            return Ok(None);
        };
        let snapshot: Option<String> = self
            .initialized_reader()?
            .query_row(
                "SELECT snapshot_ref FROM task_checkpoints WHERE task_id=?",
                [run.id],
                |row| row.get(0),
            )
            .optional()?
            .flatten();
        Ok(source.trading_dates(snapshot.as_deref()))
    }
}
