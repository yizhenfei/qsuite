//! Resolve the same observation days and fold boundaries as RunCombine.
//! Full publication coverage is checked separately, including unused slices.
use super::*;
use qsuite_core::TradeDate;
use qsuite_factor_types::{
    combine::{CombineSlice, FoldSummary, combine_segment_bounds, schedule_with_slices},
    eval::{EvalConfig, observation_range},
};

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub(super) struct TrainingFold {
    pub train: [TradeDate; 2],
    pub valid: Option<[TradeDate; 2]>,
    pub pred: [TradeDate; 2],
    // A reference into this plan's own immutable publication, never a live FK.
    pub slice_seq: Option<usize>,
}

impl TrainingFold {
    pub fn from_report(fold: &FoldSummary) -> Self {
        Self {
            train: [fold.train_start, fold.train_end],
            valid: fold.valid_start.zip(fold.valid_end).map(|(a, b)| [a, b]),
            pred: [fold.pred_start, fold.pred_end],
            slice_seq: fold.slice_seq,
        }
    }

    pub fn identity(&self, active: &[i64]) -> Result<Vec<u8>> {
        Ok(serde_json::to_vec(&(
            self.train, self.valid, self.pred, active,
        ))?)
    }
}

pub(super) fn training_folds(
    study: &StudyRecord,
    segment: i32,
    slices: &[CombineSlice],
    config: &CombineConfig,
    calendar: Option<&[TradeDate]>,
) -> Result<Option<Vec<TrainingFold>>> {
    let Some(dates) = calendar else {
        return Ok(None);
    };
    if study.market != "cn_a" {
        return Ok(None);
    }
    let Some(segment) = study.segment(segment) else {
        return Ok(None);
    };
    let Some((start, end)) = combine_segment_bounds(
        dates,
        parse_stored(segment.start_date.clone())?,
        segment.end_date.clone().map(parse_stored).transpose()?,
    ) else {
        return Ok(None);
    };
    let first = dates.partition_point(|&d| d < start);
    let stop = dates.partition_point(|&d| d <= end);
    let obs = observation_range(first..stop, EvalConfig::new(start).decay);
    let history = config.required_history_days();
    if stop.saturating_sub(first) < 2 || obs.start < history || config.validate().is_err() {
        return Ok(None);
    }
    let dates = &dates[obs.start - history..stop];
    let plan = schedule_with_slices(history..history + obs.len(), dates, config, slices);
    let mut folds = Vec::with_capacity(plan.len());
    for (fold, slice) in plan {
        let start = dates[fold.pred.start];
        let bounds = |r: std::ops::Range<usize>| [dates[r.start], dates[r.end - 1]];
        folds.push(TrainingFold {
            train: if fold.train.is_empty() {
                [start; 2]
            } else {
                bounds(fold.train)
            },
            valid: fold.valid.map(bounds),
            pred: bounds(fold.pred),
            slice_seq: slice.map(|(_, seq)| seq),
        });
    }
    Ok(Some(folds))
}

impl FactorService {
    pub(super) fn combine_calendar_snapshot(&self) -> (Option<String>, Option<Vec<TradeDate>>) {
        let Some(source) = &self.combine_calendar else {
            return (None, None);
        };
        let snapshot = source.current_snapshot();
        let dates = source.trading_dates(snapshot.as_deref());
        (snapshot, dates)
    }

    pub(super) fn combine_execution_dates(
        &self,
        run: &StudyCombineRunRecord,
    ) -> Result<(Option<String>, Option<Vec<TradeDate>>)> {
        let Some(source) = &self.combine_calendar else {
            return Ok((None, None));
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
        let dates = source.trading_dates(snapshot.as_deref());
        Ok((snapshot, dates))
    }
}
