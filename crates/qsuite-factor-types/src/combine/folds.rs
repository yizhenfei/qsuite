//! Calendar-only walk-forward plan shared by admission and training.
use super::{CombineConfig, CombineTypeError, WindowMode};
use qsuite_core::TradeDate;
use std::{collections::HashMap, ops::Range};

pub struct Fold {
    pub train: Range<usize>,
    pub valid: Option<Range<usize>>,
    pub pred: Range<usize>,
}

#[derive(Debug, Clone)]
pub struct CombineSlice {
    pub slice_seq: usize,
    pub effective_date: TradeDate,
    pub factor_ids: Vec<i64>,
}

/// Primary columns keep their order, even for legacy repeated IDs. Each
/// extra either marks an existing column or appends one new column.
pub struct CombineColumns {
    pub id_to_col: HashMap<i64, usize>,
    pub is_extra: Vec<bool>,
    pub appended_extra: Vec<usize>,
    extra_cols: Vec<usize>,
}

impl CombineColumns {
    pub fn resolve(
        inputs: impl Iterator<Item = Option<i64>>,
        extras: impl Iterator<Item = Option<i64>>,
        config: &CombineConfig,
    ) -> Result<Self, CombineTypeError> {
        let mut id_to_col = HashMap::new();
        let mut is_extra = Vec::new();
        let mut appended_extra = Vec::new();
        for id in inputs {
            if let Some(id) = id {
                id_to_col.entry(id).or_insert(is_extra.len());
            }
            is_extra.push(false);
        }
        for (idx, id) in extras.enumerate() {
            if let Some(id) = id {
                let col = *id_to_col.entry(id).or_insert(is_extra.len());
                if col < is_extra.len() {
                    is_extra[col] = true;
                    continue;
                }
            }
            appended_extra.push(idx);
            is_extra.push(true);
        }
        for id in config.extra_factor_ids.iter().flatten() {
            let Some(&col) = id_to_col.get(id) else {
                return Err(CombineTypeError::InvalidConfig(format!(
                    "extra_factor_ids entry #{id} missing from combine extra_inputs"
                )));
            };
            is_extra[col] = true;
        }
        let extra_cols = is_extra
            .iter()
            .enumerate()
            .filter_map(|(idx, &flag)| flag.then_some(idx))
            .collect();
        Ok(Self {
            id_to_col,
            is_extra,
            appended_extra,
            extra_cols,
        })
    }

    /// Call after checking coverage of all published references.
    pub fn active_columns(&self, slice: &CombineSlice) -> Result<Vec<u16>, CombineTypeError> {
        let mut cols = Vec::with_capacity(slice.factor_ids.len() + self.extra_cols.len());
        for id in &slice.factor_ids {
            let Some(&col) = self.id_to_col.get(id) else {
                return Err(CombineTypeError::InvalidConfig(format!(
                    "factor set slice #{} references unknown factor #{id}",
                    slice.slice_seq
                )));
            };
            cols.push(col as u16);
        }
        cols.extend(self.extra_cols.iter().map(|&col| col as u16));
        cols.sort_unstable();
        cols.dedup();
        if cols.len() < 2 {
            return Err(CombineTypeError::InvalidConfig(format!(
                "rolling slice #{} + extra_factor_ids has fewer than 2 active features",
                slice.slice_seq
            )));
        }
        Ok(cols)
    }
}

/// Clamp the requested segment to the worker's available trading dates.
pub fn combine_segment_bounds(
    dates: &[TradeDate],
    start: TradeDate,
    end: Option<TradeDate>,
) -> Option<(TradeDate, TradeDate)> {
    let &[_, second, .., latest] = dates else {
        return None;
    };
    Some((start.max(second), end.unwrap_or(latest).min(latest)))
}

pub fn schedule(oos: Range<usize>, config: &CombineConfig) -> impl Iterator<Item = Fold> {
    let folds = if oos.is_empty() {
        Vec::new()
    } else if config.is_zero_param_linear() {
        vec![Fold {
            train: 0..0,
            valid: None,
            pred: oos,
        }]
    } else {
        let gap = config.resolved_embargo();
        oos.clone()
            .step_by(config.retrain_every)
            .map(|start| {
                let in_sample_end = start - gap;
                let valid = (config.valid_window > 0)
                    .then(|| in_sample_end - config.valid_window..in_sample_end);
                let train_end = valid
                    .as_ref()
                    .map_or(in_sample_end, |range| range.start - gap);
                let train_start = match config.window_mode {
                    WindowMode::Rolling => train_end - config.train_window,
                    WindowMode::Expanding => 0,
                };
                Fold {
                    train: train_start..train_end,
                    valid,
                    pred: start..start.saturating_add(config.retrain_every).min(oos.end),
                }
            })
            .collect()
    };
    folds.into_iter()
}

pub fn schedule_with_slices(
    oos: Range<usize>,
    dates: &[TradeDate],
    combine_config: &CombineConfig,
    slices: &[CombineSlice],
) -> Vec<(Fold, Option<(usize, usize)>)> {
    if !slices.is_empty() && combine_config.is_zero_param_linear() {
        if oos.is_empty() {
            return Vec::new();
        }
        let mut out = Vec::new();
        let mut cur = oos.start;
        while cur < oos.end {
            let cur_date = dates[cur];
            let pos = slices.partition_point(|s| s.effective_date <= cur_date);
            if pos == 0 {
                // Advance to the first date covered by slices[0].
                let first_eff = slices[0].effective_date;
                let next_idx = dates[cur..oos.end].partition_point(|&d| d < first_eff);
                if next_idx == 0 {
                    cur += 1;
                } else {
                    cur += next_idx;
                }
                continue;
            }
            let slice_idx = pos - 1;
            let next_slice_start = slices
                .get(slice_idx + 1)
                .map(|s| cur + dates[cur..oos.end].partition_point(|&d| d < s.effective_date))
                .unwrap_or(oos.end);
            let seg_end = next_slice_start.min(oos.end);
            if seg_end > cur {
                out.push((
                    Fold {
                        train: 0..0,
                        valid: None,
                        pred: cur..seg_end,
                    },
                    Some((slice_idx, slices[slice_idx].slice_seq)),
                ));
            }
            cur = seg_end.max(cur + 1);
        }
        return out;
    }
    let raw_folds: Vec<Fold> = schedule(oos, combine_config).collect();
    if slices.is_empty() {
        return raw_folds.into_iter().map(|f| (f, None)).collect();
    }
    let mut out = Vec::with_capacity(raw_folds.len());
    for fold in raw_folds {
        let lookup_idx = fold.valid.as_ref().map_or(fold.pred.start, |v| v.start);
        let lookup_date = dates[lookup_idx];
        let pos = slices.partition_point(|s| s.effective_date <= lookup_date);
        if pos == 0 {
            continue;
        }
        let slice_idx = pos - 1;
        out.push((fold, Some((slice_idx, slices[slice_idx].slice_seq))));
    }
    out
}
