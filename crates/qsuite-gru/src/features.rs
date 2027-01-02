#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]

mod projection;
use qsuite_combine::{FeaturePlan, FeaturePreprocess, FeatureProjector, preprocess_section};
use qsuite_data_engine::{DataView, SamplePool};
use qsuite_factor::{
    BuiltinField::*, CheckedFactor, FactorStream, FieldSet, MarketPanel, UniverseMask,
    evaluate_on_panel_from, fill_base_investable_row,
};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::{BuiltinFeatureSet, GruError, GruTrainConfig};

pub const OHLCV_BASIC_FEATURES: [&str; 8] = [
    "ret_1d",
    "open_close_ret",
    "high_close_ratio",
    "low_close_ratio",
    "amplitude",
    "vwap_close_bias",
    "log_volume_chg",
    "log_amount_chg",
];
pub const PRICE_VOLUME_EXTRA_FEATURES: [&str; 8] = [
    "ret_5d",
    "ret_20d",
    "ma5_bias",
    "ma20_bias",
    "vol_5d",
    "vol_20d",
    "turnover_proxy",
    "log_circ_cap",
];

pub fn feature_fields(set: BuiltinFeatureSet, extras: &[CheckedFactor]) -> FieldSet {
    let mut fields = FieldSet::from_batch(extras);
    fields.insert(AdjVolume);
    if set != BuiltinFeatureSet::None {
        for field in [AdjOpen, AdjHigh, AdjLow, AdjClose, AdjVwap, Amount] {
            fields.insert(field);
        }
    }
    if set == BuiltinFeatureSet::PriceVolumeStd {
        fields.insert(CircCap);
    }
    fields
}

pub fn feature_fields_for_config(config: &GruTrainConfig, extras: &[CheckedFactor]) -> FieldSet {
    let mut fields = feature_fields(config.feature_set, extras);
    if config
        .feature_neutralize
        .as_ref()
        .is_some_and(|f| !f.is_cne5())
    {
        fields.insert(CircCap);
    }
    fields
}

pub fn required_warmup_days(set: BuiltinFeatureSet, extra_warmup: usize, seq_len: usize) -> usize {
    let builtin = match set {
        BuiltinFeatureSet::None => 0,
        BuiltinFeatureSet::OhlcvBasic => 1,
        BuiltinFeatureSet::PriceVolumeStd => 20,
    };
    builtin
        .max(extra_warmup)
        .saturating_add(seq_len.saturating_sub(1))
}

fn validate_pool(config: &GruTrainConfig, pool: Option<&SamplePool>) -> Result<(), GruError> {
    if config.walk_forward().sampling().as_ref() != pool.map(|p| &p.policy) {
        return Err(GruError::Data(
            "scope_universe and sample_filter require a matching market view".into(),
        ));
    }
    Ok(())
}

pub struct FeatureGrid {
    features: usize,
    securities: usize,
    rows: usize,
    members: Vec<bool>,
    valid: Vec<bool>,
    values: Vec<f32>,
    seq_len: usize,
    min_valid_steps_ratio: f64,
    require_valid_step: bool,
}

#[derive(Debug)]
pub struct SequenceBatch {
    pub securities: Vec<usize>,
    pub values: Vec<f32>,
    pub steps: usize,
    pub features: usize,
}

pub(crate) struct CachedDaySection {
    pub(crate) securities: usize,
    /// Flat feature-major `[steps, features, securities]` buffer for zero-stride `[T, F, B]` packing.
    pub(crate) values: Vec<f32>,
    /// Flat `[securities]` target values.
    pub(crate) targets: Vec<f32>,
}

pub(crate) struct FoldTensorCache {
    pub(crate) steps: usize,
    pub(crate) features: usize,
    pub(crate) train_days: Vec<CachedDaySection>,
    pub(crate) valid_days: Vec<CachedDaySection>,
}

/// Feature-major `[steps, features, securities]` prediction batch for one trading day.
#[derive(Default)]
pub(crate) struct PredictDaySection {
    pub(crate) securities: Vec<usize>,
    /// Positions used to fit the seed transform when predicting outside the reference.
    pub(crate) reference: Option<Vec<usize>>,
    /// Visible columns when the transform needs additional, filtered-out rows.
    pub(crate) output: Option<Vec<bool>>,
    pub(crate) values: Vec<f32>,
}

/// Packs multiple feature-major day sections into a single contiguous `[steps, features, sum(N_d)]` tensor.
pub(crate) fn pack_cached_days_tfb(
    days: &[&CachedDaySection],
    steps: usize,
    features: usize,
    device: &candle_core::Device,
) -> Result<(candle_core::Tensor, Vec<usize>), GruError> {
    let counts: Vec<usize> = days.iter().map(|d| d.securities).collect();
    let total_rows: usize = counts.iter().sum();
    if total_rows == 0 {
        return Err(GruError::Data("empty GRU batch".into()));
    }
    if days.len() == 1 {
        return Ok((
            candle_core::Tensor::from_slice(
                &days[0].values,
                (steps, features, total_rows),
                device,
            )?,
            counts,
        ));
    }
    let mut buf = Vec::with_capacity(steps * features * total_rows);
    for t in 0..steps {
        for f in 0..features {
            let tf = t * features + f;
            for d in days {
                let d_cols = d.securities;
                let src = tf * d_cols;
                buf.extend_from_slice(&d.values[src..src + d_cols]);
            }
        }
    }
    Ok((
        candle_core::Tensor::from_vec(buf, (steps, features, total_rows), device)?,
        counts,
    ))
}

/// Packs multiple feature-major prediction day sections into `[steps, features, sum(N_d)]`.
pub(crate) fn pack_predict_days_tfb(
    days: &[&PredictDaySection],
    steps: usize,
    features: usize,
    device: &candle_core::Device,
) -> Result<(candle_core::Tensor, Vec<usize>), GruError> {
    let counts: Vec<usize> = days.iter().map(|d| d.securities.len()).collect();
    let total_rows: usize = counts.iter().sum();
    if total_rows == 0 {
        return Err(GruError::Data("empty GRU prediction batch".into()));
    }
    if days.len() == 1 {
        return Ok((
            candle_core::Tensor::from_slice(
                &days[0].values,
                (steps, features, total_rows),
                device,
            )?,
            counts,
        ));
    }
    let mut buf = Vec::with_capacity(steps * features * total_rows);
    for t in 0..steps {
        for f in 0..features {
            let tf = t * features + f;
            for d in days {
                let d_cols = d.securities.len();
                let src = tf * d_cols;
                buf.extend_from_slice(&d.values[src..src + d_cols]);
            }
        }
    }
    Ok((
        candle_core::Tensor::from_vec(buf, (steps, features, total_rows), device)?,
        counts,
    ))
}

impl FeatureGrid {
    pub fn build(
        panel: &MarketPanel,
        mask: &UniverseMask,
        extras: &[CheckedFactor],
        config: &GruTrainConfig,
    ) -> Result<Self, GruError> {
        Self::build_from(panel, mask, extras, config, 0)
    }

    pub fn build_from(
        panel: &MarketPanel,
        mask: &UniverseMask,
        extras: &[CheckedFactor],
        config: &GruTrainConfig,
        eval_start_row: usize,
    ) -> Result<Self, GruError> {
        Self::build_from_with_threads(panel, mask, extras, config, eval_start_row, Some(1))
    }

    pub fn build_from_with_threads(
        panel: &MarketPanel,
        mask: &UniverseMask,
        extras: &[CheckedFactor],
        config: &GruTrainConfig,
        eval_start_row: usize,
        compute_threads: Option<usize>,
    ) -> Result<Self, GruError> {
        Self::build_with_pool(
            panel,
            mask,
            extras,
            config,
            eval_start_row,
            compute_threads,
            None,
        )
    }

    /// Build all channels from the requested observation row using the pinned
    /// snapshot for CNE5 and, when configured, the historical reference pool.
    pub fn build_on_view(
        view: &DataView,
        extras: &[CheckedFactor],
        config: &GruTrainConfig,
        eval_start_row: usize,
        compute_threads: Option<usize>,
    ) -> Result<Self, GruError> {
        let pool =
            view.sample_pool_from(config.walk_forward().sampling(), false, eval_start_row)?;
        Self::build_inner(
            view.panel(),
            view.mask(),
            extras,
            config,
            eval_start_row,
            compute_threads,
            pool.as_ref(),
            Some(view),
        )
    }

    pub(crate) fn build_with_pool(
        panel: &MarketPanel,
        mask: &UniverseMask,
        extras: &[CheckedFactor],
        config: &GruTrainConfig,
        eval_start_row: usize,
        compute_threads: Option<usize>,
        pool: Option<&SamplePool>,
    ) -> Result<Self, GruError> {
        Self::build_inner(
            panel,
            mask,
            extras,
            config,
            eval_start_row,
            compute_threads,
            pool,
            None,
        )
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the panel-only and snapshot grid builders share one input transform"
    )]
    fn build_inner(
        panel: &MarketPanel,
        mask: &UniverseMask,
        extras: &[CheckedFactor],
        config: &GruTrainConfig,
        eval_start_row: usize,
        compute_threads: Option<usize>,
        pool: Option<&SamplePool>,
        view: Option<&DataView>,
    ) -> Result<Self, GruError> {
        config.validate(extras.len())?;
        validate_pool(config, pool)?;
        if config.preprocess == FeaturePreprocess::TsZscore {
            return Err(GruError::InvalidConfig(
                "ts_zscore preprocess requires crypto time-series GRU (train_crypto_gru)".into(),
            ));
        }
        let rows = panel.rows();
        let securities = panel.securities.len();
        if eval_start_row > rows {
            return Err(GruError::Data(
                "feature eval_start_row exceeds panel rows".into(),
            ));
        }
        let builtin_count = match config.feature_set {
            BuiltinFeatureSet::None => 0,
            BuiltinFeatureSet::OhlcvBasic => OHLCV_BASIC_FEATURES.len(),
            BuiltinFeatureSet::PriceVolumeStd => {
                OHLCV_BASIC_FEATURES.len() + PRICE_VOLUME_EXTRA_FEATURES.len()
            }
        };
        let features = builtin_count + extras.len();
        let cells = rows
            .checked_mul(securities)
            .ok_or_else(|| GruError::Data("panel size overflow".into()))?;
        let size = cells
            .checked_mul(features)
            .ok_or_else(|| GruError::Data("feature matrix size overflow".into()))?;
        let builtin = config.feature_set != BuiltinFeatureSet::None;
        if mask.rows() != rows
            || mask.cols() != securities
            || panel.trade_status.len() != cells
            || panel.risk_status.len() != cells
            || feature_fields_for_config(config, &[]).iter().any(|field| {
                panel
                    .loaded
                    .numeric
                    .get(field)
                    .is_none_or(|v| v.len() != cells)
            })
        {
            return Err(GruError::Data(
                "incompatible market panel dimensions".into(),
            ));
        }
        let mut projector =
            projection::grid_projector(view, panel, config, features, eval_start_row)?;
        let threads = compute_threads.unwrap_or(1).max(1);
        let extra_values = if threads > 1 && extras.len() > 1 {
            qsuite_eval::evaluate_batch(extras.iter().collect(), threads, |extra| {
                evaluate_on_panel_from(extra, panel, mask, eval_start_row).map(|out| out.values)
            })
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?
        } else {
            extras
                .iter()
                .map(|extra| {
                    evaluate_on_panel_from(extra, panel, mask, eval_start_row).map(|out| out.values)
                })
                .collect::<Result<Vec<_>, _>>()?
        };
        let mut members = vec![false; cells];
        for row in 0..rows {
            fill_base_investable_row(
                panel,
                mask,
                row,
                &mut members[row * securities..(row + 1) * securities],
            );
        }
        let mut grid = Self {
            features,
            securities,
            rows,
            members,
            valid: vec![false; cells],
            values: vec![0.0; size],
            seq_len: config.seq_len,
            min_valid_steps_ratio: config.min_valid_steps_ratio,
            require_valid_step: projector.is_some(),
        };
        let mut daily = vec![f64::NAN; securities * features];
        let mut section = Vec::with_capacity(securities);
        for day in eval_start_row..rows {
            let extra_row = (day - eval_start_row) * securities;
            let out_row =
                &mut grid.values[day * securities * features..(day + 1) * securities * features];
            let valid_row = &mut grid.valid[day * securities..(day + 1) * securities];
            let member_row = &grid.members[day * securities..(day + 1) * securities];
            fill_day_features(
                panel,
                day,
                config,
                builtin,
                builtin_count,
                features,
                pool,
                member_row,
                |f, col| extra_values[f][extra_row + col],
                &mut daily,
                &mut section,
                valid_row,
                None,
                out_row,
                projector.as_mut(),
            )?;
        }
        if let Some(pool) = pool {
            for (k, member) in grid.members.iter_mut().enumerate() {
                *member &= pool.predicts(k);
            }
        }
        Ok(grid)
    }

    pub fn feature_count(&self) -> usize {
        self.features
    }

    pub fn valid_steps(&self, day: usize) -> &[bool] {
        &self.valid[day * self.securities..(day + 1) * self.securities]
    }

    pub fn sequence_window(&self, day: usize) -> SequenceBatch {
        self.window_filter(day, |_| true)
    }

    pub(crate) fn window_filter(
        &self,
        day: usize,
        include: impl Fn(usize) -> bool,
    ) -> SequenceBatch {
        let mut batch = SequenceBatch {
            securities: Vec::new(),
            values: Vec::new(),
            steps: self.seq_len,
            features: self.features,
        };
        for col in self.sequence_members(day).filter(|&col| include(col)) {
            batch.securities.push(col);
            for row in day + 1 - self.seq_len..=day {
                let cell = row * self.securities + col;
                batch.values.extend_from_slice(
                    &self.values[cell * self.features..(cell + 1) * self.features],
                );
            }
        }
        batch
    }

    pub(crate) fn sequence_members(&self, day: usize) -> impl Iterator<Item = usize> {
        let length = if day < self.rows && day + 1 >= self.seq_len {
            self.securities
        } else {
            0
        };
        (0..length).filter(move |&col| {
            if !self.members[day * self.securities + col] {
                return false;
            }
            let valid_steps = (day + 1 - self.seq_len..=day)
                .filter(|&row| self.valid[row * self.securities + col])
                .count();
            (valid_steps > 0 || !self.require_valid_step)
                && valid_steps as f64 / self.seq_len as f64 >= self.min_valid_steps_ratio
        })
    }
}

struct DayFeatureRow {
    width: usize,
    members: Vec<bool>,
    valid: Vec<bool>,
    builtin_valid: Vec<bool>,
    extra_valid: Vec<bool>,
    values: Vec<f32>,
}

const ROLLING_CHUNK_DAYS: usize = 64;

pub(crate) struct RollingFeatureWindow<'a> {
    panel: &'a MarketPanel,
    mask: &'a UniverseMask,
    pool: Option<&'a SamplePool>,
    config: &'a GruTrainConfig,
    streams: Vec<FactorStream<'a>>,
    // Only recursive extras can have a different origin in archived inference.
    prediction_slots: Vec<usize>,
    prediction_origin: usize,
    projector: Option<FeatureProjector>,
    builtin: bool,
    builtin_count: usize,
    features: usize,
    securities: usize,
    rows: usize,
    origin: usize,
    next_row: usize,
    base_row: usize,
    window: VecDeque<DayFeatureRow>,
    daily: Vec<f64>,
    section: Vec<(usize, f64)>,
}

impl<'a> RollingFeatureWindow<'a> {
    #[cfg(test)]
    pub(crate) fn new(
        panel: &'a MarketPanel,
        mask: &'a UniverseMask,
        extras: &[CheckedFactor],
        config: &'a GruTrainConfig,
        origin: usize,
        pool: Option<&'a SamplePool>,
    ) -> Result<Self, GruError> {
        let never = AtomicBool::new(false);
        let mut window =
            Self::new_for_range(panel, mask, extras, config, origin, origin, pool, &never)?;
        window.projector =
            projection::grid_projector(None, panel, config, window.features, origin)?;
        Ok(window)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new_for_range(
        panel: &'a MarketPanel,
        mask: &'a UniverseMask,
        extras: &[CheckedFactor],
        config: &'a GruTrainConfig,
        origin: usize,
        start_row: usize,
        pool: Option<&'a SamplePool>,
        stop: &AtomicBool,
    ) -> Result<Self, GruError> {
        config.validate(extras.len())?;
        validate_pool(config, pool)?;
        let rows = panel.rows();
        let securities = panel.securities.len();
        if origin > rows {
            return Err(GruError::Data("feature origin exceeds panel rows".into()));
        }
        let builtin_count = match config.feature_set {
            BuiltinFeatureSet::None => 0,
            BuiltinFeatureSet::OhlcvBasic => OHLCV_BASIC_FEATURES.len(),
            BuiltinFeatureSet::PriceVolumeStd => {
                OHLCV_BASIC_FEATURES.len() + PRICE_VOLUME_EXTRA_FEATURES.len()
            }
        };
        let features = builtin_count + extras.len();
        let cells = rows
            .checked_mul(securities)
            .ok_or_else(|| GruError::Data("panel size overflow".into()))?;
        let builtin = config.feature_set != BuiltinFeatureSet::None;
        if mask.rows() != rows
            || mask.cols() != securities
            || panel.trade_status.len() != cells
            || panel.risk_status.len() != cells
            || feature_fields_for_config(config, &[]).iter().any(|field| {
                panel
                    .loaded
                    .numeric
                    .get(field)
                    .is_none_or(|v| v.len() != cells)
            })
        {
            return Err(GruError::Data(
                "incompatible market panel dimensions".into(),
            ));
        }
        let target = start_row.max(origin).min(rows);
        let mut streams = Vec::with_capacity(extras.len());
        for extra in extras {
            if stop.load(Ordering::Acquire) {
                return Err(GruError::Cancelled);
            }
            let mut stream = FactorStream::new(extra, panel, mask, origin)?;
            if target > origin {
                if stream.depends_on_start() {
                    let mut cur = origin;
                    while cur < target {
                        if stop.load(Ordering::Acquire) {
                            return Err(GruError::Cancelled);
                        }
                        let end = target.min(cur + ROLLING_CHUNK_DAYS);
                        let _ = stream.advance(end)?;
                        cur = end;
                    }
                } else {
                    stream = FactorStream::new(extra, panel, mask, target)?;
                }
            }
            streams.push(stream);
        }
        Ok(Self {
            panel,
            mask,
            pool,
            config,
            streams,
            prediction_slots: Vec::new(),
            prediction_origin: 0,
            projector: None,
            builtin,
            builtin_count,
            features,
            securities,
            rows,
            origin,
            next_row: target,
            base_row: target,
            window: VecDeque::new(),
            daily: vec![f64::NAN; securities * features],
            section: Vec::with_capacity(securities),
        })
    }

    pub(crate) fn any_depends_on_start(&self) -> bool {
        self.streams.iter().any(FactorStream::depends_on_start)
    }

    pub(crate) fn feature_count(&self) -> usize {
        self.features
    }

    pub(crate) fn advance_to(
        &mut self,
        target_end_row: usize,
        threads: usize,
        stop: &AtomicBool,
    ) -> Result<(), GruError> {
        let target = target_end_row.min(self.rows);
        while self.next_row < target {
            if stop.load(Ordering::Acquire) {
                return Err(GruError::Cancelled);
            }
            let chunk_start = self.next_row;
            let chunk_end = target.min(chunk_start + ROLLING_CHUNK_DAYS);
            let chunk_end = if chunk_start < self.prediction_origin {
                chunk_end.min(self.prediction_origin)
            } else {
                chunk_end
            };
            let streams = if chunk_start < self.prediction_origin {
                &mut self.streams[..self.features - self.builtin_count]
            } else {
                &mut self.streams[..]
            };
            let extra_chunks: Vec<Vec<f64>> = if threads > 1 && streams.len() > 1 {
                qsuite_eval::evaluate_batch(streams.iter_mut().collect(), threads, |stream| {
                    stream.advance(chunk_end)
                })
                .into_iter()
                .collect::<Result<Vec<_>, _>>()?
            } else {
                streams
                    .iter_mut()
                    .map(|stream| stream.advance(chunk_end))
                    .collect::<Result<Vec<_>, _>>()?
            };
            for day in chunk_start..chunk_end {
                if self.projector.is_some() && stop.load(Ordering::Acquire) {
                    return Err(GruError::Cancelled);
                }
                let extra_row = (day - chunk_start) * self.securities;
                // Historical rows without a second recursive input keep the
                // original width, including in an expanding training window.
                let width = if !self.prediction_slots.is_empty()
                    && self
                        .projector
                        .as_ref()
                        .is_some_and(|p| p.roles(day).iter().skip(self.features).any(|&r| r != 0))
                {
                    self.builtin_count + self.streams.len()
                } else {
                    self.features
                };
                let extra_count = width - self.builtin_count;
                let mut members = vec![false; self.securities];
                fill_base_investable_row(self.panel, self.mask, day, &mut members);
                let mut valid = vec![false; self.securities];
                let mut builtin_valid = vec![false; self.securities];
                let mut extra_valid = if extra_count > 0 {
                    vec![false; self.securities * extra_count]
                } else {
                    Vec::new()
                };
                let mut values = vec![0.0_f32; self.securities * width];
                fill_day_features(
                    self.panel,
                    day,
                    self.config,
                    self.builtin,
                    self.builtin_count,
                    width,
                    self.pool,
                    &members,
                    |f, col| extra_chunks[f][extra_row + col],
                    &mut self.daily,
                    &mut self.section,
                    &mut valid,
                    Some((&mut builtin_valid, &mut extra_valid)),
                    &mut values,
                    self.projector.as_mut(),
                )?;
                if let Some(pool) = self.pool {
                    let base = day * self.securities;
                    for (col, m) in members.iter_mut().enumerate() {
                        *m &= pool.predicts(base + col);
                    }
                }
                self.window.push_back(DayFeatureRow {
                    width,
                    members,
                    valid,
                    builtin_valid,
                    extra_valid,
                    values,
                });
            }
            self.next_row = chunk_end;
        }
        Ok(())
    }

    pub(crate) fn release_before(&mut self, min_keep_row: usize) {
        let keep = min_keep_row.max(self.base_row);
        let drop_count = keep.saturating_sub(self.base_row).min(self.window.len());
        for _ in 0..drop_count {
            self.window.pop_front();
        }
        self.base_row += drop_count;
    }

    fn day_row(&self, day: usize) -> Option<&DayFeatureRow> {
        let idx = day.checked_sub(self.base_row)?;
        self.window.get(idx)
    }

    pub(crate) fn fold_feature_count(&self, active: Option<&[u16]>) -> usize {
        self.builtin_count + active.map_or(self.features - self.builtin_count, <[u16]>::len)
    }

    fn extra_slots<'b>(
        &'b self,
        active: Option<&'b [u16]>,
        prediction: bool,
    ) -> impl Iterator<Item = usize> + 'b {
        (0..self.fold_feature_count(active) - self.builtin_count).map(move |pos| {
            let slot = active.map_or(pos, |indices| usize::from(indices[pos]));
            if prediction && !self.prediction_slots.is_empty() {
                self.prediction_slots[slot]
            } else {
                slot
            }
        })
    }

    fn col_valid_for_active(
        &self,
        row: &DayFeatureRow,
        col: usize,
        active: Option<&[u16]>,
        prediction: bool,
    ) -> bool {
        if active.is_none() && self.prediction_slots.is_empty() {
            return row.valid[col];
        }
        let base = col * (row.width - self.builtin_count);
        row.builtin_valid[col]
            || self
                .extra_slots(active, prediction)
                .any(|idx| row.extra_valid[base + idx])
    }

    fn pack_sequence(
        &self,
        rows: &[Option<&DayFeatureRow>],
        cols: &[usize],
        active: Option<&[u16]>,
        prediction: bool,
    ) -> Vec<f32> {
        let output_width = self.fold_feature_count(active);
        let mut values = vec![0.0_f32; rows.len() * output_width * cols.len()];
        for (step, row) in rows.iter().enumerate() {
            let Some(row) = row else { continue };
            let width = row.width;
            let base = step * output_width * cols.len();
            for (i, &col) in cols.iter().enumerate() {
                let src = &row.values[col * width..(col + 1) * width];
                let slots = (0..self.builtin_count).chain(
                    self.extra_slots(active, prediction)
                        .map(|slot| self.builtin_count + slot),
                );
                for (pos, slot) in slots.enumerate() {
                    values[base + pos * cols.len() + i] = src[slot];
                }
            }
        }
        values
    }

    pub(crate) fn sequence_members_active<'b>(
        &'b self,
        day: usize,
        active: Option<&'b [u16]>,
    ) -> impl Iterator<Item = usize> + 'b {
        let start = day.saturating_add(1).saturating_sub(self.config.seq_len);
        let ok = day < self.rows
            && day + 1 >= self.config.seq_len
            && start.max(self.origin) >= self.base_row
            && day < self.next_row;
        let length = if ok { self.securities } else { 0 };
        let seq_len = self.config.seq_len;
        let ratio = self.config.min_valid_steps_ratio;
        (0..length).filter(move |&col| {
            let Some(today) = self.day_row(day) else {
                return false;
            };
            if !today.members[col] {
                return false;
            }
            let valid_steps = (day + 1 - seq_len..=day)
                .filter(|&row| {
                    self.day_row(row)
                        .is_some_and(|r| self.col_valid_for_active(r, col, active, false))
                })
                .count();
            (valid_steps > 0 || self.projector.is_none())
                && valid_steps as f64 / seq_len as f64 >= ratio
        })
    }

    #[cfg(test)]
    pub(crate) fn sequence_window(&self, day: usize) -> SequenceBatch {
        self.window_filter(day, |_| true)
    }

    pub(crate) fn extract_labeled_day_section_active(
        &self,
        day: usize,
        labels: &[f32],
        min_samples: usize,
        active: Option<&[u16]>,
    ) -> Option<CachedDaySection> {
        let seq_len = self.config.seq_len;
        if day >= self.rows || day + 1 < seq_len {
            return None;
        }
        let start = day + 1 - seq_len;
        if start.max(self.origin) < self.base_row || day >= self.next_row {
            return None;
        }
        let today = self.day_row(day)?;
        let ratio = self.config.min_valid_steps_ratio;
        let rows_in_seq: Vec<Option<&DayFeatureRow>> =
            (start..=day).map(|r| self.day_row(r)).collect();
        let mut cols = Vec::with_capacity(self.securities);
        for col in 0..self.securities {
            if !today.members[col] || !labels[col].is_finite() {
                continue;
            }
            let valid_steps = rows_in_seq
                .iter()
                .filter(|r| r.is_some_and(|row| self.col_valid_for_active(row, col, active, false)))
                .count();
            if (valid_steps > 0 || self.projector.is_none())
                && valid_steps as f64 / seq_len as f64 >= ratio
            {
                cols.push(col);
            }
        }
        if cols.len() < min_samples {
            return None;
        }
        let targets: Vec<f32> = cols.iter().map(|&col| labels[col]).collect();
        let values = self.pack_sequence(&rows_in_seq, &cols, active, false);
        Some(CachedDaySection {
            securities: targets.len(),
            values,
            targets,
        })
    }

    pub(crate) fn extract_predict_day_tfb_active(
        &self,
        day: usize,
        active: Option<&[u16]>,
    ) -> PredictDaySection {
        let seq_len = self.config.seq_len;
        if day >= self.rows || day + 1 < seq_len {
            return PredictDaySection::default();
        }
        let start = day + 1 - seq_len;
        if start.max(self.origin) < self.base_row || day >= self.next_row {
            return PredictDaySection::default();
        }
        let Some(today) = self.day_row(day) else {
            return PredictDaySection::default();
        };
        let ratio = self.config.min_valid_steps_ratio;
        let rows_in_seq: Vec<Option<&DayFeatureRow>> =
            (start..=day).map(|r| self.day_row(r)).collect();
        // rank_within_filtered=false can require fitting on more rows than we emit.
        let scoped = self
            .pool
            .filter(|pool| pool.policy.scope_universe.is_some());
        let expanded = scoped.filter(|pool| {
            !pool.policy.rank_within_filtered
                && pool.policy.predict_scope == qsuite_combine::PredictScope::Filtered
        });
        let mut cols = Vec::with_capacity(self.securities);
        let base = day * self.securities;
        let mut fit_members = Vec::new();
        let members = if let Some(reference) = expanded.and_then(SamplePool::reference) {
            fit_members.resize(self.securities, false);
            fill_base_investable_row(self.panel, self.mask, day, &mut fit_members);
            for (col, valid) in fit_members.iter_mut().enumerate() {
                *valid &= reference[base + col];
            }
            &fit_members
        } else {
            &today.members
        };
        for (col, &is_member) in members.iter().enumerate() {
            if !is_member {
                continue;
            }
            let valid_steps = rows_in_seq
                .iter()
                .filter(|r| r.is_some_and(|row| self.col_valid_for_active(row, col, active, true)))
                .count();
            if (valid_steps > 0 || self.projector.is_none())
                && valid_steps as f64 / seq_len as f64 >= ratio
            {
                cols.push(col);
            }
        }
        // Fit each seed's output transform on the same population in both
        // prediction modes. A day without any reference has no usable scores.
        let reference = scoped
            .filter(|p| p.policy.predict_scope == qsuite_combine::PredictScope::All)
            .and_then(SamplePool::reference)
            .map(|members| {
                cols.iter()
                    .enumerate()
                    .filter_map(|(i, &col)| members[base + col].then_some(i))
                    .collect::<Vec<_>>()
            });
        if reference.as_ref().is_some_and(Vec::is_empty) {
            return PredictDaySection::default();
        }
        let values = self.pack_sequence(&rows_in_seq, &cols, active, true);
        PredictDaySection {
            reference,
            output: expanded.map(|_| today.members.clone()),
            securities: cols,
            values,
        }
    }

    #[cfg(test)]
    pub(crate) fn window_filter(
        &self,
        day: usize,
        include: impl Fn(usize) -> bool,
    ) -> SequenceBatch {
        let seq_len = self.config.seq_len;
        let mut batch = SequenceBatch {
            securities: Vec::new(),
            values: Vec::new(),
            steps: seq_len,
            features: self.features,
        };
        if day >= self.rows || day + 1 < seq_len {
            return batch;
        }
        let start = day + 1 - seq_len;
        if start.max(self.origin) < self.base_row || day >= self.next_row {
            return batch;
        }
        let Some(today) = self.day_row(day) else {
            return batch;
        };
        let ratio = self.config.min_valid_steps_ratio;
        let rows_in_seq: Vec<Option<&DayFeatureRow>> =
            (start..=day).map(|r| self.day_row(r)).collect();
        let mut cols = Vec::new();
        for col in 0..self.securities {
            if !today.members[col] || !include(col) {
                continue;
            }
            let valid_steps = rows_in_seq
                .iter()
                .filter(|r| r.is_some_and(|row| row.valid[col]))
                .count();
            if (valid_steps > 0 || self.projector.is_none())
                && valid_steps as f64 / seq_len as f64 >= ratio
            {
                cols.push(col);
            }
        }
        batch.securities.reserve(cols.len());
        batch.values.reserve(cols.len() * seq_len * self.features);
        for col in cols {
            batch.securities.push(col);
            for (offset, row_opt) in rows_in_seq.iter().enumerate() {
                let row = start + offset;
                if row < self.origin {
                    batch.values.resize(batch.values.len() + self.features, 0.0);
                } else {
                    let r = row_opt.expect("rolling window row retained");
                    batch.values.extend_from_slice(
                        &r.values[col * self.features..(col + 1) * self.features],
                    );
                }
            }
        }
        batch
    }
}

#[expect(clippy::too_many_arguments)]
fn fill_day_features(
    panel: &MarketPanel,
    day: usize,
    config: &GruTrainConfig,
    builtin: bool,
    builtin_count: usize,
    features: usize,
    pool: Option<&SamplePool>,
    member_row: &[bool],
    extra_at: impl Fn(usize, usize) -> f64,
    daily: &mut [f64],
    section: &mut Vec<(usize, f64)>,
    valid_row: &mut [bool],
    mut per_channel_valid: Option<(&mut [bool], &mut [bool])>,
    out_row: &mut [f32],
    projector: Option<&mut FeatureProjector>,
) -> Result<(), GruError> {
    if config.feature_neutralize.is_some() && projector.is_none() {
        return Err(GruError::Data("missing GRU feature_neutralize plan".into()));
    }
    let roles = projector.as_ref().map(|p| p.roles(day));
    if roles.is_some_and(<[u8]>::is_empty) {
        return Ok(());
    }
    let securities = panel.securities.len();
    let extra_count = features - builtin_count;
    daily.fill(f64::NAN);
    for col in 0..securities {
        if !member_row[col] {
            continue;
        }
        let raw = &mut daily[col * features..(col + 1) * features];
        if builtin {
            builtin_features(raw, panel, day, col, config.feature_set);
        }
        for (f, slot) in raw[builtin_count..].iter_mut().enumerate() {
            if roles.is_none_or(|r| r[builtin_count + f] != 0) {
                *slot = extra_at(f, col);
            }
        }
        // A scoped channel is valid only after a successful reference transform.
        if roles.is_some() || config.scope_universe.is_some() {
            continue;
        }
        let b_valid = raw[..builtin_count].iter().any(|value| value.is_finite());
        let mut any_extra = false;
        if let Some((ref mut builtin_valid, ref mut extra_valid)) = per_channel_valid {
            builtin_valid[col] = b_valid;
            for (f, value) in raw[builtin_count..].iter().enumerate() {
                let finite = value.is_finite();
                extra_valid[col * extra_count + f] = finite;
                any_extra |= finite;
            }
        } else {
            any_extra = raw[builtin_count..].iter().any(|value| value.is_finite());
        }
        valid_row[col] = b_valid || any_extra;
    }
    let transformed_validity = roles.is_some() || config.scope_universe.is_some();
    let mut write = |feature: usize, col: usize, value: f64| {
        let value = value as f32;
        if !value.is_finite() {
            return;
        }
        out_row[col * features + feature] = value;
        if transformed_validity {
            valid_row[col] = true;
            if let Some((ref mut builtin_valid, ref mut extra_valid)) = per_channel_valid {
                if feature < builtin_count {
                    builtin_valid[col] = true;
                } else {
                    extra_valid[col * extra_count + feature - builtin_count] = true;
                }
            }
        }
    };
    let mut columns = Vec::new();
    let mut slots = Vec::new();
    let mut report = Vec::new();
    let reference_row = pool
        .and_then(SamplePool::reference)
        .map(|m| &m[day * securities..(day + 1) * securities]);
    for feature in 0..features {
        if roles.is_some_and(|r| r[feature] == 0) {
            continue;
        }
        section.clear();
        section.extend((0..securities).filter_map(|col| {
            let raw = daily[col * features + feature];
            raw.is_finite().then_some((col, raw))
        }));
        if let Some(ref_row) = reference_row {
            preprocess_section(section, config.preprocess, Some(&|col| ref_row[col]));
        } else {
            preprocess_section(section, config.preprocess, None);
        }
        if let Some(roles) = roles {
            let mut dense = vec![f64::NAN; securities];
            for &(col, value) in section.iter() {
                dense[col] = value;
            }
            slots.push(feature);
            report.push(roles[feature] & 2 != 0);
            columns.push(dense);
            continue;
        }
        for &(col, value) in section.iter() {
            write(feature, col, value);
        }
    }
    if let Some(projector) = projector {
        let reference = member_row
            .iter()
            .enumerate()
            .map(|(i, &base)| base && reference_row.is_none_or(|m| m[i]))
            .collect::<Vec<_>>();
        projector.apply(panel, day, &reference, &mut columns, &report)?;
        for (feature, column) in slots.into_iter().zip(columns) {
            for (col, value) in column.into_iter().enumerate() {
                write(feature, col, value);
            }
        }
    }
    Ok(())
}

fn positive_ratio(a: f64, b: f64) -> f64 {
    if a > 0.0 && b > 0.0 && a.is_finite() && b.is_finite() {
        a / b
    } else {
        f64::NAN
    }
}

fn log_change(a: f64, b: f64) -> f64 {
    if a >= 0.0 && b >= 0.0 {
        positive_ratio(a + 1.0, b + 1.0).ln()
    } else {
        f64::NAN
    }
}

fn builtin_features(
    out: &mut [f64],
    panel: &MarketPanel,
    day: usize,
    col: usize,
    set: BuiltinFeatureSet,
) {
    let closes = &panel.loaded.numeric[&AdjClose];
    let close_row = closes.row(day);
    let close = close_row[col];
    let high = panel.loaded.numeric[&AdjHigh].row(day)[col];
    let low = panel.loaded.numeric[&AdjLow].row(day)[col];
    let previous_close = |lag| {
        day.checked_sub(lag)
            .map_or(f64::NAN, |row| closes.row(row)[col])
    };
    let prev = previous_close(1);
    out[0] = positive_ratio(close, prev).ln();
    out[1] = positive_ratio(close, panel.loaded.numeric[&AdjOpen].row(day)[col]) - 1.0;
    out[2] = positive_ratio(high, close) - 1.0;
    out[3] = positive_ratio(low, close) - 1.0;
    out[4] = if prev > 0.0 && high > 0.0 && low > 0.0 {
        (high - low) / prev
    } else {
        f64::NAN
    };
    out[5] = positive_ratio(panel.loaded.numeric[&AdjVwap].row(day)[col], close) - 1.0;
    if day > 0 {
        let vol = &panel.loaded.numeric[&AdjVolume];
        let amt = &panel.loaded.numeric[&Amount];
        out[6] = log_change(vol.row(day)[col], vol.row(day - 1)[col]);
        out[7] = log_change(amt.row(day)[col], amt.row(day - 1)[col]);
    }
    if set == BuiltinFeatureSet::PriceVolumeStd {
        for (offset, period) in [5, 20].into_iter().enumerate() {
            out[8 + offset] = positive_ratio(close, previous_close(period)).ln();
            let mean = (0..period).map(previous_close).sum::<f64>() / period as f64;
            out[10 + offset] = positive_ratio(close, mean) - 1.0;
            let returns = (0..period)
                .map(|lag| positive_ratio(previous_close(lag), previous_close(lag + 1)).ln());
            let mean = returns.clone().sum::<f64>() / period as f64;
            out[12 + offset] =
                (returns.map(|ret| (ret - mean).powi(2)).sum::<f64>() / period as f64).sqrt();
        }
        let cap = panel.loaded.numeric[&CircCap].row(day)[col];
        if cap > 0.0 && cap.is_finite() {
            out[14] = panel.loaded.numeric[&Amount].row(day)[col] / cap;
            out[15] = cap.ln();
        }
    }
}

/// Strictly causal time-series feature grid for crypto / CTA GRU training and inference.
pub struct TsFeatureGrid {
    features: usize,
    cols: usize,
    rows: usize,
    /// Layout: `[col][row][feature]` as flat `[cols * rows * features]`.
    values: Vec<f32>,
}

impl TsFeatureGrid {
    pub fn build(
        view: &qsuite_data_engine::CryptoDataView,
        extras: &[CheckedFactor],
        config: &GruTrainConfig,
        norm_window: usize,
    ) -> Result<Self, GruError> {
        if config.feature_neutralize.is_some() {
            return Err(GruError::InvalidConfig(
                "feature_neutralize is unsupported for crypto GRU".into(),
            ));
        }
        let rows = view.panel.rows();
        let cols = view.instrument_ids.len();
        let cells = rows
            .checked_mul(cols)
            .ok_or_else(|| GruError::Data("crypto panel size overflow".into()))?;
        let use_ohlcv = config.feature_set != BuiltinFeatureSet::None
            && [
                AdjOpen, AdjHigh, AdjLow, AdjClose, AdjVwap, AdjVolume, Amount,
            ]
            .into_iter()
            .all(|f| {
                view.panel
                    .loaded
                    .numeric
                    .get(&f)
                    .is_some_and(|v| v.len() == cells)
            });
        let optional_crypto_fields: Vec<_> = if config.feature_set != BuiltinFeatureSet::None {
            [TakerBuyRatio, PerpBasis, FundingRate]
                .into_iter()
                .filter(|&f| {
                    view.panel
                        .loaded
                        .numeric
                        .get(&f)
                        .is_some_and(|v| v.len() == cells)
                })
                .collect()
        } else {
            Vec::new()
        };
        let ohlcv_count = if use_ohlcv {
            OHLCV_BASIC_FEATURES.len()
        } else {
            0
        };
        let builtin_count = ohlcv_count + optional_crypto_fields.len();
        let features = builtin_count + extras.len();
        if features == 0 {
            return Err(GruError::InvalidConfig(
                "crypto GRU requires at least one input feature".into(),
            ));
        }
        let extra_values = extras
            .iter()
            .map(|extra| {
                evaluate_on_panel_from(extra, &view.panel, &view.mask, 0).map(|out| out.values)
            })
            .collect::<Result<Vec<_>, _>>()?;

        let mut raw = vec![f64::NAN; cols * rows * features];
        let mut ohlcv_buf = [f64::NAN; OHLCV_BASIC_FEATURES.len()];
        for row in 0..rows {
            for col in 0..cols {
                let cell = row * cols + col;
                if view.halted[cell] {
                    continue;
                }
                let base = (col * rows + row) * features;
                let mut offset = 0;
                if use_ohlcv {
                    ohlcv_buf.fill(f64::NAN);
                    builtin_features(
                        &mut ohlcv_buf,
                        &view.panel,
                        row,
                        col,
                        BuiltinFeatureSet::OhlcvBasic,
                    );
                    raw[base..base + ohlcv_count].copy_from_slice(&ohlcv_buf);
                    offset += ohlcv_count;
                }
                for &field in &optional_crypto_fields {
                    raw[base + offset] = view.panel.loaded.numeric[&field][cell];
                    offset += 1;
                }
                for values in &extra_values {
                    raw[base + offset] = values[cell];
                    offset += 1;
                }
            }
        }

        let mut out = vec![0.0_f32; cols * rows * features];
        let mut series = vec![f64::NAN; rows];
        for col in 0..cols {
            for feature in 0..features {
                for row in 0..rows {
                    series[row] = raw[(col * rows + row) * features + feature];
                }
                let transformed = match config.preprocess {
                    FeaturePreprocess::TsZscore => {
                        qsuite_combine::ts_zscore_column(&series, norm_window)
                    }
                    FeaturePreprocess::None => series.clone(),
                    other => {
                        return Err(GruError::InvalidConfig(format!(
                            "crypto GRU does not support preprocess={other}"
                        )));
                    }
                };
                for row in 0..rows {
                    let v = transformed[row];
                    if v.is_finite() {
                        let f = v as f32;
                        if f.is_finite() {
                            out[(col * rows + row) * features + feature] = f;
                        }
                    }
                }
            }
        }
        Ok(Self {
            features,
            cols,
            rows,
            values: out,
        })
    }

    pub fn feature_count(&self) -> usize {
        self.features
    }

    pub(crate) fn trajectory_tensor(
        &self,
        col: usize,
        range: std::ops::Range<usize>,
        device: &candle_core::Device,
    ) -> Result<candle_core::Tensor, GruError> {
        if col >= self.cols || range.end > self.rows || range.is_empty() {
            return Err(GruError::Data(
                "invalid trajectory slice for TsFeatureGrid".into(),
            ));
        }
        let steps = range.len();
        let start = (col * self.rows + range.start) * self.features;
        let end = (col * self.rows + range.end) * self.features;
        Ok(candle_core::Tensor::from_slice(
            &self.values[start..end],
            (1, steps, self.features),
            device,
        )?)
    }
}
