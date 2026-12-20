#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]

use qsuite_combine::preprocess_section;
use qsuite_core::{RiskStatus, TradeStatus};
use qsuite_data_engine::SamplePool;
use qsuite_factor::{
    BuiltinField::*, CheckedFactor, ExprKind, FieldSet, MarketPanel, Op, UniverseMask,
    evaluate_on_panel_from,
};

pub(crate) fn factor_uses_sma(checked: &CheckedFactor) -> bool {
    let mut stack: Vec<_> = checked.spec.steps.iter().map(|step| &step.expr).collect();
    while let Some(expr) = stack.pop() {
        if let ExprKind::Call { op, args } = &expr.kind {
            if *op == Op::TsSma {
                return true;
            }
            stack.extend(args);
        }
    }
    false
}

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

pub struct FeatureGrid {
    features: usize,
    securities: usize,
    rows: usize,
    members: Vec<bool>,
    valid: Vec<bool>,
    values: Vec<f32>,
    seq_len: usize,
    min_valid_steps_ratio: f64,
}

#[derive(Debug)]
pub struct SequenceBatch {
    pub securities: Vec<usize>,
    pub values: Vec<f32>,
    pub steps: usize,
    pub features: usize,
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
    pub(crate) fn build_with_pool(
        panel: &MarketPanel,
        mask: &UniverseMask,
        extras: &[CheckedFactor],
        config: &GruTrainConfig,
        eval_start_row: usize,
        compute_threads: Option<usize>,
        pool: Option<&SamplePool>,
    ) -> Result<Self, GruError> {
        config.validate(extras.len())?;
        if config.sample_filter.is_some() != pool.is_some() {
            return Err(GruError::Data(
                "sample_filter requires the matching market view".into(),
            ));
        }
        let rows = panel.dates.len();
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
            || feature_fields(config.feature_set, &[]).iter().any(|field| {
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
        let mut grid = Self {
            features,
            securities,
            rows,
            members: (0..rows)
                .flat_map(|row| mask.row(row).iter().copied())
                .collect(),
            valid: vec![false; cells],
            values: vec![0.0; size],
            seq_len: config.seq_len,
            min_valid_steps_ratio: config.min_valid_steps_ratio,
        };
        let mut daily = vec![f64::NAN; securities * features];
        let mut section = Vec::with_capacity(securities);
        let volume = &panel.loaded.numeric[&AdjVolume];
        for day in eval_start_row..rows {
            daily.fill(f64::NAN);
            let extra_row = (day - eval_start_row) * securities;
            for (col, security) in panel.securities.iter().enumerate() {
                let cell = day * securities + col;
                if !grid.members[cell]
                    || (pool.is_none() && panel.risk_status[cell] != Some(RiskStatus::Normal))
                    || panel.trade_status[cell] != Some(TradeStatus::Trading)
                    || !volume[cell].is_finite()
                    || volume[cell] <= 0.0
                    || security
                        .delist_date
                        .is_some_and(|date| panel.dates[day] >= date)
                {
                    continue;
                }
                let raw = &mut daily[col * features..(col + 1) * features];
                if builtin {
                    builtin_features(raw, panel, day, col, config.feature_set);
                }
                for (feature, values) in raw[builtin_count..].iter_mut().zip(&extra_values) {
                    *feature = values[extra_row + col];
                }
                grid.valid[cell] = raw.iter().any(|value| value.is_finite());
            }
            for feature in 0..features {
                section.clear();
                section.extend((0..securities).filter_map(|col| {
                    let raw = daily[col * features + feature];
                    raw.is_finite().then_some((col, raw))
                }));
                if let Some(reference) = pool.filter(|p| p.policy.rank_within_filtered) {
                    preprocess_section(
                        &mut section,
                        config.preprocess,
                        Some(&|col| reference.members[day * securities + col]),
                    );
                } else {
                    preprocess_section(&mut section, config.preprocess, None);
                }
                for &(col, value) in &section {
                    let value = value as f32;
                    if value.is_finite() {
                        grid.values[(day * securities + col) * features + feature] = value;
                    }
                }
            }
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
            valid_steps as f64 / self.seq_len as f64 >= self.min_valid_steps_ratio
        })
    }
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
    let width = panel.securities.len();
    let cell = day * width + col;
    let closes = &panel.loaded.numeric[&AdjClose];
    let close = closes[cell];
    let high = panel.loaded.numeric[&AdjHigh][cell];
    let low = panel.loaded.numeric[&AdjLow][cell];
    let previous_close = |lag| {
        day.checked_sub(lag)
            .map_or(f64::NAN, |row| closes[row * width + col])
    };
    let prev = previous_close(1);
    out[0] = positive_ratio(close, prev).ln();
    out[1] = positive_ratio(close, panel.loaded.numeric[&AdjOpen][cell]) - 1.0;
    out[2] = positive_ratio(high, close) - 1.0;
    out[3] = positive_ratio(low, close) - 1.0;
    out[4] = if prev > 0.0 && high > 0.0 && low > 0.0 {
        (high - low) / prev
    } else {
        f64::NAN
    };
    out[5] = positive_ratio(panel.loaded.numeric[&AdjVwap][cell], close) - 1.0;
    if day > 0 {
        out[6] = log_change(
            panel.loaded.numeric[&AdjVolume][cell],
            panel.loaded.numeric[&AdjVolume][cell - width],
        );
        out[7] = log_change(
            panel.loaded.numeric[&Amount][cell],
            panel.loaded.numeric[&Amount][cell - width],
        );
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
        let cap = panel.loaded.numeric[&CircCap][cell];
        if cap > 0.0 && cap.is_finite() {
            out[14] = panel.loaded.numeric[&Amount][cell] / cap;
            out[15] = cap.ln();
        }
    }
}
