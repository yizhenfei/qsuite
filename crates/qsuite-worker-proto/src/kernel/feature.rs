//! Incremental admission and supply estimates. The training grid is reused.
//! Bound projection scratch, the CNE5 decoder and mixed time-series history separately.
use super::*;
use qsuite_factor_types::{
    combine::FeatureNeutralizeConfig,
    gru::{BuiltinFeatureSet, GruTrainConfig},
};

const MIB: u64 = 1024 * 1024;

pub fn feature_workspace_bytes(
    config: Option<&FeatureNeutralizeConfig>,
    days: u64,
    securities: u64,
    columns: u64,
) -> u64 {
    let Some(cfg) = config else { return 0 };
    let k = cfg.style_indices().len() as u64;
    let width = columns.max(1);
    // Double precision input and residuals, validity bitmaps, compact indices,
    // fallback QR, group statistics and the current cross-section.
    let scratch = securities
        .saturating_mul(width.saturating_mul(24).saturating_add(512 + 24 * k))
        .saturating_add(securities.div_ceil(8).saturating_mul(width))
        .saturating_add(4 * MIB);
    let input = if cfg.is_cne5() {
        // Date, security, optional sector, selected f32 columns and decoder buffers.
        days.min(262)
            .saturating_mul(securities)
            .saturating_mul(8 + 4 * u64::from(cfg.controls_sector()) + 4 * k)
            .saturating_add(24 * MIB)
    } else {
        days.saturating_mul(securities).saturating_mul(8)
    };
    input.saturating_add(scratch)
}

// A projected TS stream keeps at most one f64 window. Reserve the dense case
// even though market-wide broadcasts are compressed to a single cell per row.
fn ts_history_bytes(
    config: Option<&FeatureNeutralizeConfig>,
    securities: u64,
    columns: usize,
    window: Option<usize>,
) -> u64 {
    if config.is_none() || columns == 0 {
        return 0;
    }
    let window = window.unwrap_or(qsuite_factor_types::combine::DEFAULT_TS_NORM_WINDOW);
    securities
        .saturating_mul(8)
        .saturating_add(32) // boxed slice and deque capacity
        .saturating_mul(window as u64)
        .saturating_mul(columns as u64)
}

pub(super) fn training_history_bytes(config: &qsuite_combine::CombineConfig, sec: u64) -> u64 {
    // Recursive expressions can keep independent training and prediction streams.
    ts_history_bytes(
        config.feature_neutralize.as_ref(),
        sec,
        config.ts_zscore_factor_ids.as_ref().map_or(0, Vec::len),
        config.ts_norm_window,
    )
    .saturating_mul(2)
}

fn gru_columns(config: &GruTrainConfig, extras: usize) -> u64 {
    let builtin = match config.feature_set {
        BuiltinFeatureSet::None => 0,
        BuiltinFeatureSet::OhlcvBasic => 8,
        BuiltinFeatureSet::PriceVolumeStd => 16,
    };
    (extras as u64).saturating_add(builtin)
}

impl WireFactorSource {
    pub(super) fn own_feature_bytes(&self, days: u64, sec: u64) -> u64 {
        match self {
            Self::Expr { .. } => 0,
            Self::Combine {
                feature_neutralize,
                input_exprs,
                extra_exprs,
                leg_sources,
                ts_zscore_col_indices,
                ts_norm_window,
                ..
            } => feature_workspace_bytes(
                feature_neutralize.as_ref(),
                days,
                sec,
                input_exprs
                    .len()
                    .saturating_add(extra_exprs.len())
                    .max(leg_sources.len()) as u64,
            )
            .saturating_add(ts_history_bytes(
                feature_neutralize.as_ref(),
                sec,
                ts_zscore_col_indices.len(),
                *ts_norm_window,
            )),
            Self::Gru {
                gru_config,
                extra_factors,
                ..
            } => feature_workspace_bytes(
                gru_config.feature_neutralize.as_ref(),
                days.saturating_add(gru_config.seq_len.saturating_sub(1) as u64),
                sec,
                gru_columns(gru_config, extra_factors.len()),
            ),
        }
    }

    pub fn feature_bytes(&self, days: u64, sec: u64) -> u64 {
        let own = self.own_feature_bytes(days, sec);
        if let Self::Combine { leg_sources, .. } = self {
            own.saturating_add(
                leg_sources
                    .iter()
                    .map(|l| l.feature_bytes(days, sec))
                    .max()
                    .unwrap_or(0),
            )
        } else {
            own
        }
    }
}

impl EvalCombineRequest {
    pub fn estimate_private_bytes(&self, days: u64, sec: u64) -> u64 {
        let columns = self
            .inputs
            .len()
            .saturating_add(self.extra_inputs.len())
            .max(self.leg_sources.len()) as u64;
        let base = if self.leg_sources.is_empty() {
            days.saturating_mul(sec)
                .saturating_mul(self.inputs.len().max(1) as u64)
                .saturating_mul(4)
                .min(512 * MIB)
                .saturating_add(sample_bytes(self.sampling.is_some(), days, sec))
        } else {
            estimate_meta_combine_bytes(&self.leg_sources, days, sec, self.sampling.is_some())
        };
        base.saturating_add(feature_workspace_bytes(
            self.feature_neutralize.as_ref(),
            days,
            sec,
            columns,
        ))
        .saturating_add(self.feature_history_bytes(sec))
    }

    fn feature_history_bytes(&self, sec: u64) -> u64 {
        ts_history_bytes(
            self.feature_neutralize.as_ref(),
            sec,
            self.ts_zscore_col_indices.len(),
            self.ts_norm_window,
        )
    }

    pub(crate) fn feature_demand(&self, days: u64, sec: u64) -> FeatureDemand {
        let mut own = FeatureDemand::estimate(
            self.feature_neutralize.as_ref(),
            days,
            sec,
            self.inputs
                .len()
                .saturating_add(self.extra_inputs.len())
                .max(self.leg_sources.len()) as u64,
        );
        own.peak_bytes = own
            .peak_bytes
            .saturating_add(self.feature_history_bytes(sec));
        self.leg_sources.iter().fold(own, |sum, leg| {
            sum.merge(FeatureDemand::source(leg, days, sec))
        })
    }
}

// Supply uses a 5,000-stock reference grid until the real security axis is
// known. Forecast work is distinct from the worker's measured core seconds.
#[derive(Clone, Copy, Default)]
pub struct FeatureDemand {
    pub core_millis: u64,
    pub peak_bytes: u64,
}

impl FeatureDemand {
    pub fn estimate(
        cfg: Option<&FeatureNeutralizeConfig>,
        days: u64,
        securities: u64,
        columns: u64,
    ) -> Self {
        let Some(cfg) = cfg else {
            return Self::default();
        };
        let k = cfg.style_indices().len() as u64;
        // Approximate microseconds per 5k-stock column-day and per daily
        // compressed observation scan, calibrated against the design benchmark.
        // Independent 1% gaps, including both precision checks. Sector-size
        // projects on a single log-cap column without reading the CNE5 files.
        let compute = days
            .saturating_mul(columns)
            .saturating_mul(60 + 7 * k.max(1));
        let scan = if cfg.is_cne5() {
            days.saturating_mul(70 + 40 * k)
        } else {
            0
        };
        Self {
            core_millis: compute
                .saturating_add(scan)
                .saturating_mul(securities)
                .div_ceil(5_000_000),
            peak_bytes: feature_workspace_bytes(Some(cfg), days, securities, columns),
        }
    }

    pub fn merge(self, other: Self) -> Self {
        Self {
            core_millis: self.core_millis.saturating_add(other.core_millis),
            peak_bytes: self.peak_bytes.max(other.peak_bytes),
        }
    }

    pub fn apply(self, spec: &mut ComputeDemandSpec, units: usize) {
        if self.core_millis != 0 {
            spec.feature_millis_per_unit = Some(self.core_millis.div_ceil(units.max(1) as u64));
            spec.min_memory_mb = spec
                .min_memory_mb
                .saturating_add(self.peak_bytes.div_ceil(MIB));
        }
    }

    pub fn gru(
        config: &GruTrainConfig,
        extras: usize,
        slices: &[WireFactorSetSlice],
        days: u64,
        sec: u64,
    ) -> Self {
        let active = slices
            .iter()
            .map(|s| s.factor_ids.len())
            .max()
            .unwrap_or(extras);
        Self::estimate(
            config.feature_neutralize.as_ref(),
            days.saturating_add(config.required_history_days() as u64)
                .saturating_add(config.seq_len.saturating_sub(1) as u64),
            sec,
            gru_columns(config, active),
        )
    }

    pub(crate) fn eval_gru(task: &GruEvalTask, days: u64, sec: u64) -> Self {
        let source = |s: &WireFactorSource| Self::source(s, days, sec);
        let group = |sources: &[(i64, WireFactorSource)]| {
            sources
                .iter()
                .fold(Self::default(), |sum, (_, s)| sum.merge(source(s)))
        };
        match task {
            GruEvalTask::Prepare | GruEvalTask::CorrPairSpill { .. } => Self::default(),
            GruEvalTask::Evaluate(s) => source(s),
            GruEvalTask::Fingerprints { sources } => group(sources),
            GruEvalTask::Screen { history, .. } => {
                history.iter().fold(Self::default(), |sum, (_, s)| match s {
                    GruReference::Cached(_) => sum,
                    GruReference::Source(s) => sum.merge(source(s)),
                })
            }
            GruEvalTask::Exact { candidate, history } => source(candidate).merge(group(history)),
            GruEvalTask::CorrMatrix { queries, targets } => group(queries).merge(group(targets)),
        }
    }

    pub fn source(source: &WireFactorSource, days: u64, sec: u64) -> Self {
        match source {
            WireFactorSource::Expr { .. } => Self::default(),
            WireFactorSource::Gru {
                gru_config,
                extra_factors,
                ..
            } => Self::estimate(
                gru_config.feature_neutralize.as_ref(),
                days.saturating_add(gru_config.seq_len.saturating_sub(1) as u64),
                sec,
                gru_columns(gru_config, extra_factors.len()),
            ),
            WireFactorSource::Combine {
                feature_neutralize,
                input_exprs,
                extra_exprs,
                leg_sources,
                ts_zscore_col_indices,
                ts_norm_window,
                ..
            } => {
                let mut own = Self::estimate(
                    feature_neutralize.as_ref(),
                    days,
                    sec,
                    input_exprs
                        .len()
                        .saturating_add(extra_exprs.len())
                        .max(leg_sources.len()) as u64,
                );
                own.peak_bytes = own.peak_bytes.saturating_add(ts_history_bytes(
                    feature_neutralize.as_ref(),
                    sec,
                    ts_zscore_col_indices.len(),
                    *ts_norm_window,
                ));
                leg_sources
                    .iter()
                    .fold(own, |sum, l| sum.merge(Self::source(l, days, sec)))
            }
        }
    }
}

impl RunCombineRequest {
    pub fn feature_demand(&self, days: u64, sec: u64) -> FeatureDemand {
        let active = self
            .factor_set_slices
            .iter()
            .map(|s| s.factor_ids.len())
            .max()
            .unwrap_or(self.inputs.len());
        let columns = active
            .saturating_add(self.extra_inputs.len())
            .max(self.leg_sources.len());
        let mut own = FeatureDemand::estimate(
            self.combine_config.feature_neutralize.as_ref(),
            days.saturating_add(self.combine_config.required_history_days() as u64),
            sec,
            columns as u64,
        );
        own.peak_bytes = own
            .peak_bytes
            .saturating_add(training_history_bytes(&self.combine_config, sec));
        self.leg_sources.iter().fold(own, |sum, l| {
            sum.merge(FeatureDemand::source(&l.source, days, sec))
        })
    }
}
