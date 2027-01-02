use super::{
    DataView, FeaturePlan, FeatureProjector, GruError, GruTrainConfig, MarketPanel,
    ROLLING_CHUNK_DAYS, RollingFeatureWindow,
};
use crate::GruSlice;
use qsuite_combine::{FeatureNeutralizeSummary, Fold};
use qsuite_factor::{CheckedFactor, FactorStream};
use std::{
    ops::Range,
    sync::atomic::{AtomicBool, Ordering},
};

pub(super) fn grid_projector(
    view: Option<&DataView>,
    panel: &MarketPanel,
    config: &GruTrainConfig,
    width: usize,
    origin: usize,
) -> Result<Option<FeatureProjector>, GruError> {
    let Some(feature) = &config.feature_neutralize else {
        return Ok(None);
    };
    let mut plan = FeaturePlan::new(width);
    plan.include(origin..panel.rows(), &(0..width).collect::<Vec<_>>(), false)?;
    Ok(Some(FeatureProjector::new(view, panel, feature, plan)?))
}

impl RollingFeatureWindow<'_> {
    // Training starts at the panel origin, while recursive prediction starts at
    // the first OOS sequence. Append just those distinct streams to the same
    // daily batch; the model's logical channel indices and width never change.
    fn add_prediction_streams(
        &mut self,
        extras: &[CheckedFactor],
        origin: usize,
        stop: &AtomicBool,
    ) -> Result<(), GruError> {
        if origin == self.origin || !self.any_depends_on_start() {
            return Ok(());
        }
        self.prediction_origin = origin;
        for (idx, extra) in extras.iter().enumerate() {
            if !self.streams[idx].depends_on_start() {
                self.prediction_slots.push(idx);
                continue;
            }
            let mut stream = FactorStream::new(extra, self.panel, self.mask, origin)?;
            let mut row = origin;
            while row < self.next_row {
                if stop.load(Ordering::Acquire) {
                    return Err(GruError::Cancelled);
                }
                row = (row + ROLLING_CHUNK_DAYS).min(self.next_row);
                stream.advance(row)?;
            }
            self.prediction_slots.push(self.streams.len());
            self.streams.push(stream);
        }
        self.daily.resize(
            self.securities * (self.builtin_count + self.streams.len()),
            f64::NAN,
        );
        Ok(())
    }

    fn columns(&self, active: Option<&[u16]>, prediction: bool) -> Vec<usize> {
        (0..self.builtin_count)
            .chain(
                self.extra_slots(active, prediction)
                    .map(|slot| self.builtin_count + slot),
            )
            .collect()
    }

    fn include_prediction(
        &self,
        plan: &mut FeaturePlan,
        days: Range<usize>,
        columns: &[usize],
    ) -> Result<(), GruError> {
        let lookback = self.config.seq_len - 1;
        if lookback > 0 {
            plan.include(
                days.start.saturating_sub(lookback).max(self.origin)..days.end - 1,
                columns,
                false,
            )?;
        }
        plan.include(days, columns, true)?;
        Ok(())
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "shard plan binds scheduled folds and both expression origins to a single market view"
    )]
    pub(crate) fn plan_training(
        &mut self,
        view: &DataView,
        extras: &[CheckedFactor],
        scheduled: &[(Fold, Option<usize>)],
        slices: &[GruSlice],
        offset: usize,
        oos_origin: usize,
        stop: &AtomicBool,
    ) -> Result<(), GruError> {
        let Some(feature) = &self.config.feature_neutralize else {
            return Ok(());
        };
        self.add_prediction_streams(extras, oos_origin, stop)?;
        let mut plan = FeaturePlan::new(self.builtin_count + self.streams.len());
        for (fold, slice) in scheduled {
            if stop.load(Ordering::Acquire) {
                return Err(GruError::Cancelled);
            }
            let active = slice.map(|i| slices[i].extra_indices.as_slice());
            let columns = self.columns(active, false);
            for days in std::iter::once(&fold.train).chain(&fold.valid) {
                let start = (offset + days.start).saturating_sub(self.config.seq_len - 1);
                plan.include(start..offset + days.end, &columns, false)?;
            }
            self.include_prediction(
                &mut plan,
                offset + fold.pred.start..offset + fold.pred.end,
                &self.columns(active, true),
            )?;
        }
        self.projector = Some(FeatureProjector::new(
            Some(view),
            self.panel,
            feature,
            plan,
        )?);
        Ok(())
    }

    pub(crate) fn plan_inference<'a>(
        &mut self,
        view: &DataView,
        folds: impl Iterator<Item = (Option<&'a [u16]>, &'a [(usize, usize)])>,
    ) -> Result<(), GruError> {
        let Some(feature) = &self.config.feature_neutralize else {
            return Ok(());
        };
        let mut plan = FeaturePlan::new(self.features);
        for (active, entries) in folds {
            let columns = self.columns(active, true);
            // A caller can select sparse observation days. Do not request
            // exposures for a gap that is outside every consumed sequence.
            for run in entries.chunk_by(|a, b| a.1 + 1 == b.1) {
                self.include_prediction(&mut plan, run[0].1..run[run.len() - 1].1 + 1, &columns)?;
            }
        }
        self.projector = Some(FeatureProjector::new(
            Some(view),
            self.panel,
            feature,
            plan,
        )?);
        Ok(())
    }

    pub(crate) fn take_summary(&mut self) -> Result<Option<FeatureNeutralizeSummary>, GruError> {
        Ok(self
            .projector
            .as_mut()
            .map(FeatureProjector::take_summary)
            .transpose()?)
    }

    pub(crate) fn work_log(&self) -> Option<String> {
        self.projector.as_ref().map(FeatureProjector::work_log)
    }
}
