#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
fn check_stop(stop: &AtomicBool) -> Result<(), GruError> {
    if stop.load(Ordering::Acquire) {
        Err(GruError::Cancelled)
    } else {
        Ok(())
    }
}
fn check_stop_pair(stop: &AtomicBool, abort: &AtomicBool) -> Result<(), GruError> {
    if stop.load(Ordering::Acquire) || abort.load(Ordering::Acquire) {
        Err(GruError::Cancelled)
    } else {
        Ok(())
    }
}
use candle_core::{Device, Tensor};
use candle_nn::{AdamW, Optimizer, ParamsAdamW};
use qsuite_combine::{
    fill_forward_label_row, schedule, schedule_strict, select_fold_index, standardize,
};
use qsuite_data_engine::DataEngine;
use qsuite_eval::EvalConfigExt;
use qsuite_eval::{EvalConfig, EvalContext, FactorEvalReport, FingerprintConfig};
use qsuite_factor::{CheckedFactor, FactorSpec, check_factor, fill_base_investable_row};
use rand::{SeedableRng, seq::SliceRandom};
use rand_chacha::ChaCha8Rng;
use std::{
    collections::BTreeMap,
    ops::Range,
    time::{Duration, Instant},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GruTrainPhase {
    Preparing,
    Training,
    Predicting,
    Evaluating,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct GruTrainProgress {
    pub phase: GruTrainPhase,
    pub fold_index: usize,
    pub folds_total: usize,
    pub seed_index: usize,
    pub seeds_total: usize,
    pub seed: u64,
    pub epoch: usize,
    pub epochs_total: usize,
    pub completed_fold_seeds: usize,
    pub total_fold_seeds: usize,
    pub fraction: f64,
}

const PROGRESS_THROTTLE: Duration = Duration::from_secs(1);

struct ProgressEmitter<'a> {
    callback: Option<&'a mut dyn FnMut(GruTrainProgress)>,
    last_emit: Option<Instant>,
    max_fraction: f64,
    emitted_any: bool,
}

impl<'a> ProgressEmitter<'a> {
    fn new(callback: Option<&'a mut dyn FnMut(GruTrainProgress)>) -> Self {
        Self {
            callback,
            last_emit: None,
            max_fraction: 0.0,
            emitted_any: false,
        }
    }

    fn emit(&mut self, mut progress: GruTrainProgress, force: bool) {
        let Some(cb) = self.callback.as_mut() else {
            return;
        };
        let now = Instant::now();
        let due = !self.emitted_any
            || force
            || self
                .last_emit
                .is_none_or(|prev| now.saturating_duration_since(prev) >= PROGRESS_THROTTLE);
        if !due {
            return;
        }
        let clamped = if progress.fraction.is_finite() {
            progress.fraction.clamp(0.0, 1.0)
        } else {
            0.0
        };
        self.max_fraction = self.max_fraction.max(clamped);
        progress.fraction = self.max_fraction;
        self.emitted_any = true;
        self.last_emit = Some(now);
        cb(progress);
    }
}

use crate::{
    FeaturePreprocess, GruError, GruFoldSummary, GruHyperParams, GruInferenceView, GruLoss,
    GruModel, GruModelEntry, GruSeedSummary, GruSlice, GruTrainConfig, LabelMode, TsGruFoldSummary,
    TsGruModelEntry,
    features::{
        FoldTensorCache, PredictDaySection, RollingFeatureWindow, feature_fields_for_config,
        pack_cached_days_tfb, pack_predict_days_tfb,
    },
    model::clip_gradients,
    required_warmup_days, resolve_device,
};

const CPU_TRAIN_MICRO_BATCH_DAYS: usize = 1;
const VAL_BATCH_DAYS: usize = 1;
const PREDICT_BATCH_DAYS: usize = 1;

const MIB: u64 = 1024 * 1024;
const GIB: u64 = 1024 * MIB;

#[derive(Debug, Clone, Copy)]
pub struct GruRuntimeOptions {
    pub compute_threads: Option<usize>,
    pub train_memory_budget_bytes: usize,
}

impl Default for GruRuntimeOptions {
    fn default() -> Self {
        Self {
            compute_threads: None,
            train_memory_budget_bytes: adaptive_gru_memory_limit_bytes(0),
        }
    }
}

/// Computes an adaptive per-task GRU training cache memory budget from the worker's safe limit.
pub fn adaptive_gru_memory_limit_bytes(worker_memory_limit_bytes: u64) -> usize {
    if worker_memory_limit_bytes == 0 {
        return GIB as usize;
    }
    let bytes = if worker_memory_limit_bytes < 2 * GIB {
        (worker_memory_limit_bytes / 4).max(128 * MIB)
    } else {
        (worker_memory_limit_bytes / 4).clamp(GIB, 16 * GIB)
    };
    usize::try_from(bytes).unwrap_or(usize::MAX)
}

/// Estimates peak memory bytes for one fold's cached tensors plus one autograd batch.
pub fn estimate_gru_fold_bytes(
    config: &GruTrainConfig,
    securities: usize,
    features: usize,
) -> usize {
    let window_days = config
        .train_window
        .saturating_add(config.valid_window)
        .max(1);
    let cache_bytes = window_days
        .saturating_mul(securities)
        .saturating_mul(config.seq_len.max(1))
        .saturating_mul(features.max(1))
        .saturating_mul(std::mem::size_of::<f32>());
    let width = (config.gru.hidden_size.saturating_mul(3))
        .max(features)
        .max(1);
    let effective_batch_days = if matches!(config.gru.device, crate::DevicePreference::Cpu) {
        config
            .gru
            .days_per_batch
            .clamp(1, CPU_TRAIN_MICRO_BATCH_DAYS)
    } else {
        config.gru.days_per_batch.max(1)
    };
    let autograd_bytes = effective_batch_days
        .saturating_mul(securities)
        .saturating_mul(config.seq_len.max(1))
        .saturating_mul(width)
        .saturating_mul(16);
    cache_bytes.saturating_add(autograd_bytes)
}

pub(crate) fn plan_gru_parallelism(
    is_cpu: bool,
    effective_threads: usize,
    physical_cores: usize,
    folds_in_range: usize,
    seeds: usize,
    est_fold_bytes: usize,
    budget_bytes: usize,
) -> (usize, usize) {
    if !is_cpu {
        return (1, 1);
    }
    let worker_budget = effective_threads.min(physical_cores).max(1);
    let max_folds_by_mem = (budget_bytes / est_fold_bytes.max(1)).max(1);
    let fold_concurrency = folds_in_range
        .max(1)
        .min(worker_budget)
        .min(max_folds_by_mem)
        .max(1);
    let seed_concurrency = seeds.max(1).min(worker_budget / fold_concurrency).max(1);
    (fold_concurrency, seed_concurrency)
}

#[derive(Debug)]
pub struct GruTrainOutput {
    pub fingerprint: Option<qsuite_eval::FactorFingerprint>,
    pub oos_signals: Vec<f64>,
    pub eval: FactorEvalReport,
    pub folds: Vec<GruFoldSummary>,
    pub fold_models: Vec<GruModelEntry>,
    pub oos_predicted_cells: usize,
    pub spec_hash: String,
}

fn check_extras(specs: &[FactorSpec]) -> Result<Vec<CheckedFactor>, GruError> {
    Ok(specs.iter().map(check_factor).collect::<Result<_, _>>()?)
}

fn total_warmup(config: &GruTrainConfig, extras: &[CheckedFactor]) -> Result<usize, GruError> {
    config.validate(extras.len())?;
    gru_inference_warmup(config, extras.iter().map(|extra| extra.warmup_days))
        .checked_add(config.required_history_days())
        .ok_or_else(|| GruError::InvalidConfig("total warmup exceeds the supported range".into()))
}

pub fn gru_inference_warmup(
    config: &GruTrainConfig,
    extra_warmups: impl IntoIterator<Item = usize>,
) -> usize {
    required_warmup_days(
        config.feature_set,
        extra_warmups.into_iter().max().unwrap_or(0),
        config.seq_len,
    )
}

pub fn gru_training_warmup(
    config: &GruTrainConfig,
    extra_factors: &[FactorSpec],
) -> Result<usize, GruError> {
    total_warmup(config, &check_extras(extra_factors)?)
}

pub fn run_gru_train(
    engine: &mut DataEngine,
    extra_factors: &[FactorSpec],
    eval_config: &EvalConfig,
    config: &GruTrainConfig,
) -> Result<GruTrainOutput, GruError> {
    run_gru_train_with_fingerprint(
        engine,
        extra_factors,
        eval_config,
        config,
        Some(&FingerprintConfig::default()),
    )
}

pub fn run_gru_train_with_fingerprint(
    engine: &mut DataEngine,
    extra_factors: &[FactorSpec],
    eval_config: &EvalConfig,
    config: &GruTrainConfig,
    fingerprint: Option<&FingerprintConfig>,
) -> Result<GruTrainOutput, GruError> {
    run_gru_train_cancellable(
        engine,
        extra_factors,
        eval_config,
        config,
        fingerprint,
        &AtomicBool::new(false),
    )
}
pub fn run_gru_train_cancellable(
    engine: &mut DataEngine,
    extra_factors: &[FactorSpec],
    eval_config: &EvalConfig,
    config: &GruTrainConfig,
    fingerprint: Option<&FingerprintConfig>,
    stop: &AtomicBool,
) -> Result<GruTrainOutput, GruError> {
    run_gru_train_cancellable_with_progress(
        engine,
        extra_factors,
        eval_config,
        config,
        fingerprint,
        stop,
        None,
    )
}

pub fn run_gru_train_cancellable_with_progress(
    engine: &mut DataEngine,
    extra_factors: &[FactorSpec],
    eval_config: &EvalConfig,
    config: &GruTrainConfig,
    fingerprint: Option<&FingerprintConfig>,
    stop: &AtomicBool,
    on_progress: Option<&mut dyn FnMut(GruTrainProgress)>,
) -> Result<GruTrainOutput, GruError> {
    run_gru_train_with_options(
        engine,
        extra_factors,
        eval_config,
        config,
        fingerprint,
        GruRuntimeOptions::default(),
        stop,
        on_progress,
    )
}

#[derive(Debug, Clone)]
pub struct GruScheduleInfo {
    pub total_folds: usize,
    pub obs_days: usize,
    pub securities_count: usize,
    pub feature_count: usize,
    pub spec_hash: String,
}

#[derive(Debug)]
pub struct GruShardOutput {
    pub fold_start: usize,
    pub fold_end: usize,
    pub oos_row_start: usize,
    pub oos_row_end: usize,
    pub securities_count: usize,
    pub oos_predicted_cells: usize,
    pub spec_hash: String,
    pub folds: Vec<GruFoldSummary>,
    pub fold_models: Vec<GruModelEntry>,
    pub oos_signals_slice: Vec<f64>,
}

#[derive(Debug)]
pub struct GruShardFinalInput {
    pub fold_start: usize,
    pub fold_end: usize,
    pub oos_row_start: usize,
    pub oos_row_end: usize,
    pub securities_count: usize,
    pub oos_predicted_cells: usize,
    pub folds: Vec<GruFoldSummary>,
    pub fold_models: Vec<GruModelEntry>,
    pub oos_signals_slice: Vec<f64>,
}

fn validate_cross_sectional_gru_config(config: &GruTrainConfig) -> Result<(), GruError> {
    if config.gru.loss == GruLoss::NetSharpe
        || config.label_mode == LabelMode::VolScaledReturn
        || config.preprocess == crate::FeaturePreprocess::TsZscore
    {
        return Err(GruError::InvalidConfig(
            "net_sharpe, vol_scaled_return, and ts_zscore require crypto GRU (train_crypto_gru)"
                .into(),
        ));
    }
    Ok(())
}

fn builtin_feature_count(set: crate::BuiltinFeatureSet) -> usize {
    match set {
        crate::BuiltinFeatureSet::None => 0,
        crate::BuiltinFeatureSet::OhlcvBasic => crate::features::OHLCV_BASIC_FEATURES.len(),
        crate::BuiltinFeatureSet::PriceVolumeStd => {
            crate::features::OHLCV_BASIC_FEATURES.len()
                + crate::features::PRICE_VOLUME_EXTRA_FEATURES.len()
        }
    }
}

fn validate_gru_slices(
    config: &GruTrainConfig,
    extras_len: usize,
    slices: &[GruSlice],
) -> Result<(), GruError> {
    let mut prev_date: Option<qsuite_core::TradeDate> = None;
    for slice in slices {
        if let Some(prev) = prev_date
            && slice.effective_date <= prev
        {
            return Err(GruError::InvalidConfig(
                "factor_set_slices must be strictly ordered by effective_date".into(),
            ));
        }
        prev_date = Some(slice.effective_date);
        let mut uniq = std::collections::BTreeSet::new();
        for &idx in &slice.extra_indices {
            if usize::from(idx) >= extras_len {
                return Err(GruError::InvalidConfig(format!(
                    "GRU slice #{} extra index {idx} out of bounds (extra_count={extras_len})",
                    slice.slice_seq
                )));
            }
            if !uniq.insert(idx) {
                return Err(GruError::InvalidConfig(format!(
                    "GRU slice #{} contains duplicate extra index {idx}",
                    slice.slice_seq
                )));
            }
        }
        config.validate(slice.extra_indices.len())?;
    }
    Ok(())
}

fn schedule_gru_with_slices(
    oos: Range<usize>,
    dates: &[qsuite_core::TradeDate],
    common: &qsuite_factor_types::combine::CombineConfig,
    slices: &[GruSlice],
) -> Vec<(qsuite_combine::Fold, Option<usize>)> {
    let raw_folds: Vec<qsuite_combine::Fold> = schedule(oos, common).collect();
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
        out.push((fold, Some(pos - 1)));
    }
    out
}

fn compute_spec_hash(
    ctx: &EvalContext,
    extras: &[CheckedFactor],
    slices: &[GruSlice],
    eval_config: &EvalConfig,
    config: &GruTrainConfig,
) -> Result<String, GruError> {
    Ok(config.spec_hash_with_slices(
        &extras
            .iter()
            .map(|extra| extra.expr_hash.as_str())
            .collect::<Vec<_>>(),
        slices,
        eval_config,
        *ctx.eval_dates()
            .last()
            .ok_or_else(|| GruError::Data("no evaluation dates".into()))?,
        ctx.panel().latest_trade_date(),
        ctx.0.manifest_id.as_str(),
    )?)
}

pub fn prepare_gru_schedule(
    engine: &mut DataEngine,
    extra_factors: &[FactorSpec],
    eval_config: &EvalConfig,
    config: &GruTrainConfig,
    stop: &AtomicBool,
) -> Result<GruScheduleInfo, GruError> {
    prepare_gru_schedule_with_slices(engine, extra_factors, &[], eval_config, config, stop)
}

pub fn prepare_gru_schedule_with_slices(
    engine: &mut DataEngine,
    extra_factors: &[FactorSpec],
    slices: &[GruSlice],
    eval_config: &EvalConfig,
    config: &GruTrainConfig,
    stop: &AtomicBool,
) -> Result<GruScheduleInfo, GruError> {
    check_stop(stop)?;
    validate_cross_sectional_gru_config(config)?;
    let extras = check_extras(extra_factors)?;
    validate_gru_slices(config, extras.len(), slices)?;
    let warmup = total_warmup(config, &extras)?;
    let mut request = eval_config.data_request(warmup, qsuite_factor::FieldSet::new())?;
    request
        .sim_context
        .as_mut()
        .expect("evaluation request")
        .history_days = Some(config.required_history_days());
    let ctx = EvalContext(engine.prepare(&request)?);
    check_stop(stop)?;
    let panel = ctx.panel();
    let oos_start = panel.eval_start_idx;
    if oos_start < warmup {
        return Err(GruError::InsufficientHistory {
            required: warmup,
            available: oos_start,
        });
    }
    let securities_count = panel.securities.len();
    let obs_days = ctx.obs_dates().len();
    if securities_count == 0 || obs_days == 0 {
        return Err(GruError::Data(
            "GRU training needs securities and observation dates".into(),
        ));
    }
    let history = config.required_history_days();
    let feature_start = oos_start - history;
    let dates = &ctx.dates()[feature_start..];
    let common = config.walk_forward();
    let total_folds =
        schedule_gru_with_slices(history..history + obs_days, dates, &common, slices).len();
    let spec_hash = compute_spec_hash(&ctx, &extras, slices, eval_config, config)?;
    let feature_count = builtin_feature_count(config.feature_set) + extras.len();
    Ok(GruScheduleInfo {
        total_folds,
        obs_days,
        securities_count,
        feature_count,
        spec_hash,
    })
}

#[allow(clippy::too_many_arguments)]
pub fn run_gru_train_with_options(
    engine: &mut DataEngine,
    extra_factors: &[FactorSpec],
    eval_config: &EvalConfig,
    config: &GruTrainConfig,
    fingerprint: Option<&FingerprintConfig>,
    options: GruRuntimeOptions,
    stop: &AtomicBool,
    on_progress: Option<&mut dyn FnMut(GruTrainProgress)>,
) -> Result<GruTrainOutput, GruError> {
    run_gru_train_with_slices_options(
        engine,
        extra_factors,
        &[],
        0,
        eval_config,
        config,
        fingerprint,
        options,
        stop,
        on_progress,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "slice- and offset-aware GRU training entry mirroring Combine continuation API"
)]
pub fn run_gru_train_with_slices_options(
    engine: &mut DataEngine,
    extra_factors: &[FactorSpec],
    slices: &[GruSlice],
    fold_index_offset: usize,
    eval_config: &EvalConfig,
    config: &GruTrainConfig,
    fingerprint: Option<&FingerprintConfig>,
    options: GruRuntimeOptions,
    stop: &AtomicBool,
    on_progress: Option<&mut dyn FnMut(GruTrainProgress)>,
) -> Result<GruTrainOutput, GruError> {
    run_gru_train_observed(
        engine,
        extra_factors,
        slices,
        fold_index_offset,
        eval_config,
        config,
        fingerprint,
        options,
        stop,
        on_progress,
        None,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "mirror training entry and forward an optional request-local observer"
)]
pub fn run_gru_train_observed(
    engine: &mut DataEngine,
    extra_factors: &[FactorSpec],
    slices: &[GruSlice],
    fold_index_offset: usize,
    eval_config: &EvalConfig,
    config: &GruTrainConfig,
    fingerprint: Option<&FingerprintConfig>,
    options: GruRuntimeOptions,
    stop: &AtomicBool,
    on_progress: Option<&mut dyn FnMut(GruTrainProgress)>,
    probe: Option<&crate::TrainObservation>,
) -> Result<GruTrainOutput, GruError> {
    check_stop(stop)?;
    validate_cross_sectional_gru_config(config)?;
    let extras = check_extras(extra_factors)?;
    validate_gru_slices(config, extras.len(), slices)?;
    let warmup = total_warmup(config, &extras)?;
    let mut emitter = ProgressEmitter::new(on_progress);
    emitter.emit(
        GruTrainProgress {
            phase: GruTrainPhase::Preparing,
            fold_index: 0,
            folds_total: 0,
            seed_index: 0,
            seeds_total: config.gru.seeds.len(),
            seed: config.gru.seeds.first().copied().unwrap_or(0),
            epoch: 0,
            epochs_total: config.gru.epochs,
            completed_fold_seeds: 0,
            total_fold_seeds: 0,
            fraction: 0.0,
        },
        true,
    );
    let mut request =
        eval_config.data_request(warmup, feature_fields_for_config(config, &extras))?;
    request
        .sim_context
        .as_mut()
        .expect("evaluation request")
        .history_days = Some(config.required_history_days());
    let ctx = EvalContext(engine.prepare(&request)?);
    train_checked(
        &ctx,
        &extras,
        slices,
        fold_index_offset,
        eval_config,
        config,
        warmup,
        fingerprint,
        options,
        stop,
        &mut emitter,
        probe,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn run_gru_shard_with_options(
    engine: &mut DataEngine,
    extra_factors: &[FactorSpec],
    eval_config: &EvalConfig,
    config: &GruTrainConfig,
    fold_range: Range<usize>,
    total_folds: usize,
    options: GruRuntimeOptions,
    stop: &AtomicBool,
    on_progress: Option<&mut dyn FnMut(GruTrainProgress)>,
) -> Result<GruShardOutput, GruError> {
    run_gru_shard_with_slices_options(
        engine,
        extra_factors,
        &[],
        0,
        eval_config,
        config,
        fold_range,
        total_folds,
        options,
        stop,
        on_progress,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "slice- and offset-aware GRU shard entry mirroring Combine shard continuation API"
)]
pub fn run_gru_shard_with_slices_options(
    engine: &mut DataEngine,
    extra_factors: &[FactorSpec],
    slices: &[GruSlice],
    fold_index_offset: usize,
    eval_config: &EvalConfig,
    config: &GruTrainConfig,
    fold_range: Range<usize>,
    total_folds: usize,
    options: GruRuntimeOptions,
    stop: &AtomicBool,
    on_progress: Option<&mut dyn FnMut(GruTrainProgress)>,
) -> Result<GruShardOutput, GruError> {
    run_gru_shard_observed(
        engine,
        extra_factors,
        slices,
        fold_index_offset,
        eval_config,
        config,
        fold_range,
        total_folds,
        options,
        stop,
        on_progress,
        None,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "mirror training entry and forward an optional request-local observer"
)]
pub fn run_gru_shard_observed(
    engine: &mut DataEngine,
    extra_factors: &[FactorSpec],
    slices: &[GruSlice],
    fold_index_offset: usize,
    eval_config: &EvalConfig,
    config: &GruTrainConfig,
    fold_range: Range<usize>,
    total_folds: usize,
    options: GruRuntimeOptions,
    stop: &AtomicBool,
    on_progress: Option<&mut dyn FnMut(GruTrainProgress)>,
    probe: Option<&crate::TrainObservation>,
) -> Result<GruShardOutput, GruError> {
    check_stop(stop)?;
    validate_cross_sectional_gru_config(config)?;
    let extras = check_extras(extra_factors)?;
    validate_gru_slices(config, extras.len(), slices)?;
    let warmup = total_warmup(config, &extras)?;
    let mut emitter = ProgressEmitter::new(on_progress);
    let mut request =
        eval_config.data_request(warmup, feature_fields_for_config(config, &extras))?;
    request
        .sim_context
        .as_mut()
        .expect("evaluation request")
        .history_days = Some(config.required_history_days());
    let ctx = EvalContext(engine.prepare(&request)?);
    let panel = ctx.panel();
    let oos_start = panel.eval_start_idx;
    if oos_start < warmup {
        return Err(GruError::InsufficientHistory {
            required: warmup,
            available: oos_start,
        });
    }
    let history = config.required_history_days();
    let feature_start = oos_start - history;
    let dates = &ctx.dates()[feature_start..];
    let common = config.walk_forward();
    let sched_len = schedule_gru_with_slices(
        history..history + ctx.obs_dates().len(),
        dates,
        &common,
        slices,
    )
    .len();
    if sched_len != total_folds {
        return Err(GruError::Data(format!(
            "GRU shard total_folds mismatch: expected {total_folds}, got {sched_len}"
        )));
    }
    run_fold_range(
        &ctx,
        &extras,
        slices,
        fold_index_offset,
        eval_config,
        config,
        warmup,
        fold_range,
        options,
        stop,
        &mut emitter,
        probe,
    )
}

pub fn finalize_gru_shards(
    engine: &mut DataEngine,
    extra_factors: &[FactorSpec],
    eval_config: &EvalConfig,
    config: &GruTrainConfig,
    fingerprint: Option<&FingerprintConfig>,
    shards: Vec<GruShardFinalInput>,
    stop: &AtomicBool,
) -> Result<GruTrainOutput, GruError> {
    finalize_gru_shards_with_slices(
        engine,
        extra_factors,
        &[],
        0,
        eval_config,
        config,
        fingerprint,
        shards,
        stop,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "slice- and offset-aware GRU shard finalizer mirroring Combine continuation API"
)]
pub fn finalize_gru_shards_with_slices(
    engine: &mut DataEngine,
    extra_factors: &[FactorSpec],
    slices: &[GruSlice],
    fold_index_offset: usize,
    eval_config: &EvalConfig,
    config: &GruTrainConfig,
    fingerprint: Option<&FingerprintConfig>,
    mut shards: Vec<GruShardFinalInput>,
    stop: &AtomicBool,
) -> Result<GruTrainOutput, GruError> {
    check_stop(stop)?;
    validate_cross_sectional_gru_config(config)?;
    if shards.is_empty() {
        return Err(GruError::Data("no GRU shards provided".into()));
    }
    let extras = check_extras(extra_factors)?;
    validate_gru_slices(config, extras.len(), slices)?;
    let warmup = total_warmup(config, &extras)?;
    let mut fields = qsuite_factor::FieldSet::new();
    if config.scope_universe.is_some() {
        fields.insert(qsuite_factor::BuiltinField::AdjVolume);
    }
    let mut request = eval_config.data_request(warmup, fields)?;
    request
        .sim_context
        .as_mut()
        .expect("evaluation request")
        .history_days = Some(config.required_history_days());
    let ctx = EvalContext(engine.prepare(&request)?);
    check_stop(stop)?;
    let panel = ctx.panel();
    let oos_start = panel.eval_start_idx;
    if oos_start < warmup {
        return Err(GruError::InsufficientHistory {
            required: warmup,
            available: oos_start,
        });
    }
    let n = panel.securities.len();
    let obs_days = ctx.obs_dates().len();
    if n == 0 || obs_days == 0 {
        return Err(GruError::Data(
            "GRU finalize needs securities and observation dates".into(),
        ));
    }
    let history = config.required_history_days();
    let feature_start = oos_start - history;
    let dates = &ctx.dates()[feature_start..];
    let common = config.walk_forward();
    let sched = schedule_gru_with_slices(history..history + obs_days, dates, &common, slices);
    let expected_total_folds = sched.len();
    let seeds_len = config.gru.seeds.len();
    let inference_warmup = gru_inference_warmup(config, extras.iter().map(|e| e.warmup_days));
    let spec_hash = compute_spec_hash(&ctx, &extras, slices, eval_config, config)?;

    shards.sort_by_key(|s| s.fold_start);
    let mut oos_signals = vec![f64::NAN; obs_days * n];
    let mut folds = Vec::with_capacity(expected_total_folds);
    let mut fold_models = Vec::with_capacity(expected_total_folds.saturating_mul(seeds_len));
    let mut oos_predicted_cells = 0usize;
    let mut next_fold = 0usize;

    for shard in shards {
        check_stop(stop)?;
        if shard.fold_start != next_fold
            || shard.fold_end <= shard.fold_start
            || shard.fold_end > expected_total_folds
        {
            return Err(GruError::Data(format!(
                "GRU shard coverage mismatch at fold {next_fold}: got {}..{}",
                shard.fold_start, shard.fold_end
            )));
        }
        let fold_count = shard.fold_end - shard.fold_start;
        let expected_row_start = sched[shard.fold_start].0.pred.start - history;
        let expected_row_end = sched[shard.fold_end - 1].0.pred.end - history;
        let expected_len = expected_row_end
            .checked_sub(expected_row_start)
            .and_then(|rows| rows.checked_mul(n))
            .ok_or_else(|| GruError::Data("GRU shard signal size overflow".into()))?;
        if shard.securities_count != n
            || shard.oos_row_start != expected_row_start
            || shard.oos_row_end != expected_row_end
            || shard.oos_signals_slice.len() != expected_len
            || shard.folds.len() != fold_count
            || shard.fold_models.len() != fold_count.saturating_mul(seeds_len)
        {
            return Err(GruError::Data(format!(
                "GRU shard {}..{} metadata or payload mismatch",
                shard.fold_start, shard.fold_end
            )));
        }
        for (offset, fold) in shard.folds.iter().enumerate() {
            if fold.fold_index != fold_index_offset + shard.fold_start + offset {
                return Err(GruError::Data(format!(
                    "GRU shard fold index mismatch: expected {}, got {}",
                    fold_index_offset + shard.fold_start + offset,
                    fold.fold_index
                )));
            }
        }
        let target_start = shard.oos_row_start * n;
        oos_signals[target_start..target_start + expected_len]
            .copy_from_slice(&shard.oos_signals_slice);
        oos_predicted_cells = oos_predicted_cells.saturating_add(shard.oos_predicted_cells);
        folds.extend(shard.folds);
        fold_models.extend(shard.fold_models);
        next_fold = shard.fold_end;
    }
    if next_fold != expected_total_folds {
        return Err(GruError::Data(format!(
            "GRU shard coverage incomplete: got {next_fold}/{expected_total_folds} folds"
        )));
    }
    let mut eval =
        ctx.evaluate_signal_matrix(&oos_signals, &spec_hash, inference_warmup, eval_config)?;
    ctx.record_scope_coverage(&mut eval, &oos_signals, common.sampling())?;
    Ok(GruTrainOutput {
        fingerprint: fingerprint
            .map(|fp| ctx.fingerprint_from_signal(&oos_signals, inference_warmup, eval_config, fp))
            .transpose()?,
        oos_signals,
        eval,
        folds,
        fold_models,
        oos_predicted_cells,
        spec_hash,
    })
}

struct FoldWork {
    fold_index: usize,
    slice_seq: Option<usize>,
    active_extra_indices: Option<Vec<u16>>,
    feature_count: usize,
    train_start: qsuite_core::TradeDate,
    train_end: qsuite_core::TradeDate,
    valid_start: Option<qsuite_core::TradeDate>,
    valid_end: Option<qsuite_core::TradeDate>,
    pred_start: qsuite_core::TradeDate,
    pred_end: qsuite_core::TradeDate,
    pred_day_start: usize,
    train_samples: usize,
    valid_samples: usize,
    pool_summary: Option<qsuite_factor_types::combine::PoolSummary>,
    feature_neutralize: Option<qsuite_combine::FeatureNeutralizeSummary>,
    cache: Arc<FoldTensorCache>,
    pred_batches: Vec<PredictDaySection>,
}

struct FoldOutput {
    fold_index: usize,
    pred_day_start: usize,
    pred_rows: Vec<f64>,
    pred_samples: usize,
    summary: GruFoldSummary,
    models: Vec<GruModelEntry>,
}

#[expect(clippy::too_many_arguments)]
fn build_fold_cache(
    grid: &RollingFeatureWindow<'_>,
    labels: &[f32],
    feature_start: usize,
    securities: usize,
    train_range: Range<usize>,
    valid_range: Option<Range<usize>>,
    loss: GruLoss,
    active_extra_indices: Option<&[u16]>,
) -> (Arc<FoldTensorCache>, usize, usize) {
    let min_samples = if loss == GruLoss::IcLoss { 10 } else { 1 };
    let fold_features = grid.fold_feature_count(active_extra_indices);
    let mut train_days = Vec::with_capacity(train_range.len());
    let mut train_samples = 0usize;
    for day in train_range {
        let label_row = &labels[day * securities..(day + 1) * securities];
        if let Some(section) = grid.extract_labeled_day_section_active(
            feature_start + day,
            label_row,
            min_samples,
            active_extra_indices,
        ) {
            train_samples += section.securities;
            train_days.push(section);
        }
    }
    let mut valid_days = Vec::new();
    let mut valid_samples = 0usize;
    if let Some(range) = valid_range {
        valid_days.reserve(range.len());
        for day in range {
            let label_row = &labels[day * securities..(day + 1) * securities];
            if let Some(section) = grid.extract_labeled_day_section_active(
                feature_start + day,
                label_row,
                min_samples,
                active_extra_indices,
            ) {
                valid_samples += section.securities;
                valid_days.push(section);
            }
        }
    }
    (
        Arc::new(FoldTensorCache {
            steps: train_days
                .first()
                .or_else(|| valid_days.first())
                .map_or(0, |d| {
                    d.values.len() / (d.securities.max(1) * fold_features.max(1))
                }),
            features: fold_features,
            train_days,
            valid_days,
        }),
        train_samples,
        valid_samples,
    )
}

enum FoldMsg {
    Progress(GruTrainProgress, bool),
    Done(Box<Result<FoldOutput, GruError>>),
}

#[allow(clippy::too_many_arguments)]
fn execute_fold_work(
    work: FoldWork,
    config: &GruTrainConfig,
    securities: usize,
    device: &Device,
    folds_total: usize,
    total_fold_seeds: usize,
    seed_concurrency: usize,
    completed: &AtomicUsize,
    stop: &AtomicBool,
    abort: &AtomicBool,
    tx: Option<&mpsc::Sender<FoldMsg>>,
    inline_emitter: Option<&mut ProgressEmitter<'_>>,
    probe: Option<&crate::TrainObservation>,
) -> Result<FoldOutput, GruError> {
    let _fold = probe.map(|p| p.folds.enter());
    let feature_count = work.feature_count;
    let seeds_total = config.gru.seeds.len();
    let denom = total_fold_seeds.max(1) as f64;
    let inline_cell = inline_emitter.map(std::cell::RefCell::new);

    let emit_progress = |p: GruTrainProgress, force: bool| {
        if let Some(cell) = &inline_cell {
            cell.borrow_mut().emit(p, force);
        } else if let Some(tx) = tx {
            let _ = tx.send(FoldMsg::Progress(p, force));
        }
    };

    let train_one_seed = |seed_index: usize,
                          seed: u64,
                          emit: &mut dyn FnMut(GruTrainProgress, bool)|
     -> Result<(usize, GruModel, GruSeedSummary, Vec<u8>), GruError> {
        check_stop_pair(stop, abort)?;
        let _seed = probe.map(|p| p.seeds.enter());
        let done = completed.load(Ordering::Relaxed);
        emit(
            GruTrainProgress {
                phase: GruTrainPhase::Training,
                fold_index: work.fold_index,
                folds_total,
                seed_index,
                seeds_total,
                seed,
                epoch: 0,
                epochs_total: config.gru.epochs,
                completed_fold_seeds: done,
                total_fold_seeds,
                fraction: done as f64 / denom,
            },
            true,
        );
        let model = GruModel::new(feature_count, &config.gru, seed, device)?;
        let summary = fit_seed(
            &model,
            &work.cache,
            &config.gru,
            seed,
            device,
            stop,
            abort,
            emit,
            work.fold_index,
            folds_total,
            seed_index,
            seeds_total,
            completed,
            total_fold_seeds,
        )?;
        let done = completed.fetch_add(1, Ordering::Relaxed) + 1;
        emit(
            GruTrainProgress {
                phase: GruTrainPhase::Training,
                fold_index: work.fold_index,
                folds_total,
                seed_index,
                seeds_total,
                seed,
                epoch: summary.epochs_run,
                epochs_total: config.gru.epochs,
                completed_fold_seeds: done,
                total_fold_seeds,
                fraction: done as f64 / denom,
            },
            true,
        );
        let bytes = model.to_bytes()?;
        Ok((seed_index, model, summary, bytes))
    };

    let mut seed_results: Vec<(usize, GruModel, GruSeedSummary, Vec<u8>)> =
        if seed_concurrency > 1 && seeds_total > 1 {
            let tx_seed = tx.expect("concurrent seeds require progress channel");
            let next_seed = AtomicUsize::new(0);
            let next_seed_ref = &next_seed;
            let workers = seed_concurrency.min(seeds_total);
            let parts: Vec<Result<Vec<_>, GruError>> = std::thread::scope(|scope| {
                let handles: Vec<_> = (0..workers)
                    .map(|_| {
                        let tx_local = tx_seed.clone();
                        scope.spawn(move || {
                            let mut local = Vec::new();
                            let mut emit = |p: GruTrainProgress, force: bool| {
                                let _ = tx_local.send(FoldMsg::Progress(p, force));
                            };
                            loop {
                                let idx = next_seed_ref.fetch_add(1, Ordering::Relaxed);
                                let Some(&seed) = config.gru.seeds.get(idx) else {
                                    break;
                                };
                                match train_one_seed(idx, seed, &mut emit) {
                                    Ok(item) => local.push(item),
                                    Err(err) => {
                                        abort.store(true, Ordering::Release);
                                        return Err(err);
                                    }
                                }
                            }
                            Ok(local)
                        })
                    })
                    .collect();
                handles
                    .into_iter()
                    .map(|h| h.join().expect("GRU seed worker"))
                    .collect()
            });
            let mut merged = Vec::with_capacity(seeds_total);
            for part in parts {
                merged.extend(part?);
            }
            merged.sort_by_key(|(idx, _, _, _)| *idx);
            merged
        } else {
            let mut merged = Vec::with_capacity(seeds_total);
            let mut emit = |p: GruTrainProgress, force: bool| emit_progress(p, force);
            for (seed_index, &seed) in config.gru.seeds.iter().enumerate() {
                merged.push(train_one_seed(seed_index, seed, &mut emit)?);
            }
            merged
        };

    let mut models = Vec::with_capacity(seed_results.len());
    let mut seeds = Vec::with_capacity(seed_results.len());
    let mut fold_models = Vec::with_capacity(seed_results.len());
    for (_, model, summary, safetensors_bytes) in seed_results.drain(..) {
        fold_models.push(GruModelEntry {
            fold_index: work.fold_index,
            seed: summary.seed,
            pred_start: work.pred_start,
            pred_end: work.pred_end,
            best_epoch: summary.best_epoch,
            active_extra_indices: work.active_extra_indices.clone(),
            safetensors_bytes,
        });
        seeds.push(summary);
        models.push(model);
    }

    let done = completed.load(Ordering::Relaxed);
    emit_progress(
        GruTrainProgress {
            phase: GruTrainPhase::Predicting,
            fold_index: work.fold_index,
            folds_total,
            seed_index: seeds_total,
            seeds_total,
            seed: config.gru.seeds.last().copied().unwrap_or(0),
            epoch: 0,
            epochs_total: config.gru.epochs,
            completed_fold_seeds: done,
            total_fold_seeds,
            fraction: done as f64 / denom,
        },
        true,
    );

    let mut pred_rows = vec![f64::NAN; work.pred_batches.len() * securities];
    let mut pred_samples = 0usize;
    let views: Vec<GruInferenceView> = models
        .iter()
        .map(GruModel::inference_view)
        .collect::<Result<Vec<_>, _>>()?;
    pred_samples += predict_tfb_chunks(
        &views,
        &work.pred_batches,
        config.seq_len,
        feature_count,
        securities,
        device,
        PREDICT_BATCH_DAYS,
        stop,
        abort,
        &mut pred_rows,
    )?;

    Ok(FoldOutput {
        fold_index: work.fold_index,
        pred_day_start: work.pred_day_start,
        pred_rows,
        pred_samples,
        summary: GruFoldSummary {
            pool: work.pool_summary,
            feature_neutralize: work.feature_neutralize,
            fold_index: work.fold_index,
            slice_seq: work.slice_seq,
            train_start: work.train_start,
            train_end: work.train_end,
            valid_start: work.valid_start,
            valid_end: work.valid_end,
            pred_start: work.pred_start,
            pred_end: work.pred_end,
            train_samples: work.train_samples,
            valid_samples: work.valid_samples,
            pred_samples,
            seeds,
        },
        models: fold_models,
    })
}

#[expect(clippy::too_many_arguments)]
fn train_checked(
    ctx: &EvalContext,
    extras: &[CheckedFactor],
    slices: &[GruSlice],
    fold_index_offset: usize,
    eval_config: &EvalConfig,
    config: &GruTrainConfig,
    warmup: usize,
    fingerprint: Option<&FingerprintConfig>,
    options: GruRuntimeOptions,
    stop: &AtomicBool,
    emitter: &mut ProgressEmitter<'_>,
    probe: Option<&crate::TrainObservation>,
) -> Result<GruTrainOutput, GruError> {
    let n = ctx.panel().securities.len();
    let obs_days = ctx.obs_dates().len();
    let history = config.required_history_days();
    let feature_start = ctx.panel().eval_start_idx - history;
    let dates = &ctx.dates()[feature_start..];
    let common = config.walk_forward();
    let folds_total =
        schedule_gru_with_slices(history..history + obs_days, dates, &common, slices).len();
    let inference_warmup = gru_inference_warmup(config, extras.iter().map(|e| e.warmup_days));
    let shard = run_fold_range(
        ctx,
        extras,
        slices,
        fold_index_offset,
        eval_config,
        config,
        warmup,
        0..folds_total,
        options,
        stop,
        emitter,
        probe,
    )?;
    let seeds_total = config.gru.seeds.len();
    let total_fold_seeds = folds_total.saturating_mul(seeds_total);
    emitter.emit(
        GruTrainProgress {
            phase: GruTrainPhase::Evaluating,
            fold_index: folds_total,
            folds_total,
            seed_index: seeds_total,
            seeds_total,
            seed: config.gru.seeds.last().copied().unwrap_or(0),
            epoch: 0,
            epochs_total: config.gru.epochs,
            completed_fold_seeds: total_fold_seeds,
            total_fold_seeds,
            fraction: 1.0,
        },
        true,
    );
    // Pad the predicted fold slice onto the full evaluation matrix so rolling
    // factor sets whose first effective slice starts after eval.start keep NaN
    // in leading/trailing uncovered rows, matching finalize_gru_shards_with_slices.
    let mut oos_signals = vec![f64::NAN; obs_days * n];
    let target_start = shard.oos_row_start * n;
    oos_signals[target_start..target_start + shard.oos_signals_slice.len()]
        .copy_from_slice(&shard.oos_signals_slice);
    let mut eval = ctx.evaluate_signal_matrix(
        &oos_signals,
        &shard.spec_hash,
        inference_warmup,
        eval_config,
    )?;
    ctx.record_scope_coverage(&mut eval, &oos_signals, common.sampling())?;
    Ok(GruTrainOutput {
        fingerprint: fingerprint
            .map(|fp| ctx.fingerprint_from_signal(&oos_signals, inference_warmup, eval_config, fp))
            .transpose()?,
        oos_signals,
        eval,
        folds: shard.folds,
        fold_models: shard.fold_models,
        oos_predicted_cells: shard.oos_predicted_cells,
        spec_hash: shard.spec_hash,
    })
}

#[expect(clippy::too_many_arguments)]
fn run_fold_range(
    ctx: &EvalContext,
    extras: &[CheckedFactor],
    slices: &[GruSlice],
    fold_index_offset: usize,
    eval_config: &EvalConfig,
    config: &GruTrainConfig,
    warmup: usize,
    fold_range: Range<usize>,
    options: GruRuntimeOptions,
    stop: &AtomicBool,
    emitter: &mut ProgressEmitter<'_>,
    probe: Option<&crate::TrainObservation>,
) -> Result<GruShardOutput, GruError> {
    let panel = ctx.panel();
    let oos_start = panel.eval_start_idx;
    if oos_start < warmup {
        return Err(GruError::InsufficientHistory {
            required: warmup,
            available: oos_start,
        });
    }
    let n = panel.securities.len();
    if n == 0 || ctx.obs_dates().is_empty() {
        return Err(GruError::Data(
            "GRU training needs securities and observation dates".into(),
        ));
    }
    let history = config.required_history_days();
    let feature_start = oos_start - history;
    let dates = &ctx.dates()[feature_start..];
    let spec_hash = compute_spec_hash(ctx, extras, slices, eval_config, config)?;
    let common = config.walk_forward();
    let scheduled = schedule_gru_with_slices(
        history..history + ctx.obs_dates().len(),
        dates,
        &common,
        slices,
    );
    if scheduled.is_empty() {
        return Err(GruError::Data(
            "no walk-forward folds overlap active rolling factor set slices".into(),
        ));
    }
    if fold_range.start >= fold_range.end || fold_range.end > scheduled.len() {
        return Err(GruError::InvalidConfig(format!(
            "invalid GRU fold range {}..{} for {} total folds",
            fold_range.start,
            fold_range.end,
            scheduled.len()
        )));
    }
    let folds_in_range = fold_range.len();
    let oos_row_start = scheduled[fold_range.start].0.pred.start - history;
    let oos_row_end = scheduled[fold_range.end - 1].0.pred.end - history;
    let seq_lookback = config.seq_len.saturating_sub(1);
    let first_fold = &scheduled[fold_range.start].0;
    let min_train_row = (feature_start + first_fold.train.start).saturating_sub(seq_lookback);
    let min_pred_row = (feature_start + first_fold.pred.start).saturating_sub(seq_lookback);

    let device = resolve_device(config.gru.device)?;
    if let Some(probe) = probe {
        let _ = probe.device.set(match &device {
            Device::Cpu => "cpu",
            Device::Metal(_) => "metal",
            Device::Cuda(_) => "cuda",
        });
    }
    let is_cpu = matches!(device, Device::Cpu);
    let pool = ctx.sample_pool_from(
        config.walk_forward().sampling(),
        true,
        min_train_row.min(min_pred_row),
    )?;
    let first_obs_idx = ctx
        .obs_dates()
        .first()
        .and_then(|d| panel.cn_a_dates().binary_search(d).ok())
        .unwrap_or(oos_start);
    let oos_feature_start = first_obs_idx
        .min(oos_start)
        .saturating_sub(config.seq_len.saturating_sub(1));
    let any_depends_on_start = config.feature_neutralize.is_none() && {
        let probe = RollingFeatureWindow::new_for_range(
            panel,
            ctx.mask(),
            extras,
            config,
            0,
            0,
            pool.as_ref(),
            stop,
        )?;
        probe.any_depends_on_start()
    };
    let needs_oos_window = oos_feature_start > 0 && any_depends_on_start;
    let train_start_row = if needs_oos_window {
        min_train_row
    } else {
        min_train_row.min(min_pred_row)
    };
    let mut train_window = RollingFeatureWindow::new_for_range(
        panel,
        ctx.mask(),
        extras,
        config,
        0,
        train_start_row,
        pool.as_ref(),
        stop,
    )?;
    train_window.plan_training(
        ctx.0,
        extras,
        &scheduled[fold_range.clone()],
        slices,
        feature_start,
        oos_feature_start,
        stop,
    )?;
    let mut oos_window = needs_oos_window
        .then(|| {
            RollingFeatureWindow::new_for_range(
                panel,
                ctx.mask(),
                extras,
                config,
                oos_feature_start,
                min_pred_row.max(oos_feature_start),
                pool.as_ref(),
                stop,
            )
        })
        .transpose()?;

    let filtered = pool.is_some();
    let label_rows = panel.rows() - feature_start;
    let first_label_row = first_fold.train.start;
    let mut members = vec![false; label_rows * n];
    for row in first_label_row..label_rows {
        fill_base_investable_row(
            panel,
            ctx.mask(),
            feature_start + row,
            &mut members[row * n..(row + 1) * n],
        );
    }
    let mut labels = vec![f32::NAN; members.len()];
    let mut usable = if filtered {
        vec![0usize; label_rows]
    } else {
        Vec::new()
    };
    let mut labels_built_until = first_label_row;
    // Filtered label ranks depend on eligibility under this fold's active
    // channels. Gaps that were never projected must not be cached as invalid.
    let mut label_slices =
        (filtered && config.feature_neutralize.is_some()).then(|| vec![None; label_rows]);
    let mut label_section = Vec::with_capacity(n);
    let max_label_row = (ctx.price_history.len() / n).saturating_sub(1 + config.label_horizon);
    let mut eligible_buf = if filtered { vec![false; n] } else { Vec::new() };
    let mut oos_signals_slice = vec![f64::NAN; (oos_row_end - oos_row_start) * n];
    let mut oos_predicted_cells = 0;
    let mut folds = Vec::with_capacity(folds_in_range);
    let mut fold_models = Vec::with_capacity(folds_in_range * config.gru.seeds.len());
    let seeds_total = config.gru.seeds.len();
    let total_fold_seeds = folds_in_range.saturating_mul(seeds_total);
    let feature_count = train_window.feature_count();

    let physical_cores = qsuite_combine::detect_physical_cores();
    let effective_threads = options.compute_threads.unwrap_or(physical_cores).max(1);
    let est_fold_bytes = estimate_gru_fold_bytes(config, n, feature_count);
    let (fold_concurrency, seed_concurrency) = plan_gru_parallelism(
        is_cpu,
        effective_threads,
        physical_cores,
        folds_in_range,
        seeds_total,
        est_fold_bytes,
        options.train_memory_budget_bytes,
    );
    if let Some(probe) = probe {
        let _ = probe.plan.set(
            serde_json::json!({"physical_cores":physical_cores,"compute_threads":effective_threads,
          "memory_budget":options.train_memory_budget_bytes,"fold_bytes":est_fold_bytes,
          "fold_start":fold_range.start,"fold_end":fold_range.end,"total_folds":scheduled.len(),
          "offset":fold_index_offset,"seeds":seeds_total,"fold_concurrency":fold_concurrency,
          "seed_concurrency":seed_concurrency}),
        );
    }
    let feature_threads = if is_cpu {
        effective_threads
            .min(physical_cores)
            .min(extras.len().max(1))
            .max(1)
    } else {
        1
    };

    let completed = AtomicUsize::new(0);
    let abort = AtomicBool::new(false);

    let mut commit_output = |out: FoldOutput| {
        let target_start = (out.pred_day_start - oos_row_start) * n;
        oos_signals_slice[target_start..target_start + out.pred_rows.len()]
            .copy_from_slice(&out.pred_rows);
        oos_predicted_cells += out.pred_samples;
        folds.push(out.summary);
        fold_models.extend(out.models);
    };

    let mut build_next_fold = |local_fold_index: usize| -> Result<FoldWork, GruError> {
        let (fold, slice_idx) = &scheduled[local_fold_index];
        let matched_slice = slice_idx.map(|i| &slices[i]);
        let slice_seq = matched_slice.map(|s| s.slice_seq);
        let active_extra_indices = matched_slice.map(|s| s.extra_indices.clone());
        let fold_index = fold_index_offset + local_fold_index;
        let train_end_rel = fold.valid.as_ref().map_or(fold.train.end, |v| v.end);
        let train_req_end = feature_start + train_end_rel;
        let pred_req_end = feature_start + fold.pred.end;
        let window_end = if needs_oos_window {
            train_req_end
        } else {
            train_req_end.max(pred_req_end)
        };
        train_window.advance_to(window_end, feature_threads, stop)?;
        let labels_start = if label_slices.is_some() {
            fold.train.start
        } else {
            labels_built_until
        };
        if train_end_rel > labels_start {
            let new_until = train_end_rel.min(label_rows);
            for row in labels_start..new_until {
                if row >= max_label_row {
                    break;
                }
                if let Some(previous) = label_slices.as_mut() {
                    if previous[row] == Some(*slice_idx)
                        || !(fold.train.contains(&row)
                            || fold.valid.as_ref().is_some_and(|days| days.contains(&row)))
                    {
                        continue;
                    }
                    previous[row] = Some(*slice_idx);
                    labels[row * n..(row + 1) * n].fill(f32::NAN);
                }
                let day = feature_start + row;
                let has_eligible = if let Some(pool) = &pool {
                    eligible_buf.fill(false);
                    for col in
                        train_window.sequence_members_active(day, active_extra_indices.as_deref())
                    {
                        eligible_buf[col] = pool.label(day * n + col);
                    }
                    true
                } else {
                    false
                };
                let eligible_fn = |col: usize| eligible_buf[col];
                let row_members = &members[row * n..(row + 1) * n];
                fill_forward_label_row(
                    (0..n).filter(|&col| row_members[col]).map(|col| (col, col)),
                    n,
                    &ctx.price_history,
                    row,
                    config.label_horizon,
                    config.label_mode,
                    has_eligible.then_some(&eligible_fn as &dyn Fn(usize) -> bool),
                    config.scope_universe.is_some() || config.rank_within_filtered.unwrap_or(true),
                    &mut label_section,
                    &mut labels[row * n..(row + 1) * n],
                );
                if filtered {
                    usable[row] = labels[row * n..(row + 1) * n]
                        .iter()
                        .filter(|v| v.is_finite())
                        .count();
                }
            }
            labels_built_until = new_until;
        }
        let fold_feature_count = train_window.fold_feature_count(active_extra_indices.as_deref());
        let (cache, train_samples, valid_samples) = build_fold_cache(
            &train_window,
            &labels,
            feature_start,
            n,
            fold.train.clone(),
            fold.valid.clone(),
            config.gru.loss,
            active_extra_indices.as_deref(),
        );
        if cache.train_days.is_empty() || (fold.valid.is_some() && cache.valid_days.is_empty()) {
            return Err(GruError::Data(format!(
                "fold {fold_index} has no usable training or validation sections"
            )));
        }
        let pred_grid = if let Some(oos) = oos_window.as_mut() {
            oos.advance_to(pred_req_end, feature_threads, stop)?;
            &*oos
        } else {
            &train_window
        };
        let mut pred_batches = Vec::with_capacity(fold.pred.len());
        for day in fold.pred.clone() {
            check_stop(stop)?;
            pred_batches.push(pred_grid.extract_predict_day_tfb_active(
                feature_start + day,
                active_extra_indices.as_deref(),
            ));
        }
        let pool_summary = pool.as_ref().map(|p| {
            p.summary(
                feature_start,
                fold.train.clone(),
                fold.valid.clone(),
                &usable,
            )
        });
        if local_fold_index + 1 < fold_range.end
            && let Some((next_fold, _)) = scheduled.get(local_fold_index + 1)
        {
            let next_train_keep =
                (feature_start + next_fold.train.start).saturating_sub(seq_lookback);
            let next_pred_keep =
                (feature_start + next_fold.pred.start).saturating_sub(seq_lookback);
            if let Some(oos) = oos_window.as_mut() {
                oos.release_before(next_pred_keep);
                train_window.release_before(next_train_keep);
            } else {
                train_window.release_before(next_train_keep.min(next_pred_keep));
            }
        }
        Ok(FoldWork {
            fold_index,
            slice_seq,
            active_extra_indices,
            feature_count: fold_feature_count,
            train_start: dates[fold.train.start],
            train_end: dates[fold.train.end - 1],
            valid_start: fold.valid.as_ref().map(|valid| dates[valid.start]),
            valid_end: fold.valid.as_ref().map(|valid| dates[valid.end - 1]),
            pred_start: dates[fold.pred.start],
            pred_end: dates[fold.pred.end - 1],
            pred_day_start: fold.pred.start - history,
            train_samples,
            valid_samples,
            pool_summary,
            feature_neutralize: train_window.take_summary()?,
            cache,
            pred_batches,
        })
    };

    let total_folds = scheduled.len();
    if fold_concurrency <= 1 && seed_concurrency <= 1 {
        for fold_index in fold_range.clone() {
            check_stop(stop)?;
            let work = build_next_fold(fold_index)?;
            let out = execute_fold_work(
                work,
                config,
                n,
                &device,
                total_folds,
                total_fold_seeds,
                1,
                &completed,
                stop,
                &abort,
                None,
                Some(&mut *emitter),
                probe,
            )?;
            commit_output(out);
        }
    } else {
        let worker_count = fold_concurrency.max(1);
        let mut first_err: Option<GruError> = None;
        let mut pending = BTreeMap::<usize, FoldOutput>::new();
        let mut next_commit = fold_index_offset + fold_range.start;
        let mut record_err = |err: GruError| {
            abort.store(true, Ordering::Release);
            if first_err.is_none()
                || (matches!(err, GruError::Cancelled) && stop.load(Ordering::Acquire))
            {
                first_err = Some(err);
            }
        };

        let (work_tx, work_rx) = mpsc::channel::<FoldWork>();
        let (msg_tx, msg_rx) = mpsc::channel::<FoldMsg>();
        let work_rx = Mutex::new(work_rx);
        std::thread::scope(|scope| {
            let work_rx = &work_rx;

            let mut handles = Vec::with_capacity(worker_count);
            for _ in 0..worker_count {
                let msg_tx = msg_tx.clone();
                let device = &device;
                let completed = &completed;
                let abort = &abort;
                handles.push(scope.spawn(move || {
                    loop {
                        let work = {
                            let rx = work_rx.lock().unwrap_or_else(|e| e.into_inner());
                            rx.recv()
                        };
                        let Ok(work) = work else {
                            break;
                        };
                        let res = execute_fold_work(
                            work,
                            config,
                            n,
                            device,
                            total_folds,
                            total_fold_seeds,
                            seed_concurrency,
                            completed,
                            stop,
                            abort,
                            Some(&msg_tx),
                            None,
                            probe,
                        );
                        if res.is_err() {
                            abort.store(true, Ordering::Release);
                        }
                        if msg_tx.send(FoldMsg::Done(Box::new(res))).is_err() {
                            break;
                        }
                    }
                }));
            }
            drop(msg_tx);

            let mut in_flight = 0usize;
            for fold_index in fold_range.clone() {
                while let Ok(msg) = msg_rx.try_recv() {
                    match msg {
                        FoldMsg::Progress(p, force) => emitter.emit(p, force),
                        FoldMsg::Done(res) => {
                            in_flight = in_flight.saturating_sub(1);
                            match *res {
                                Ok(out) => {
                                    pending.insert(out.fold_index, out);
                                }
                                Err(err) => record_err(err),
                            }
                        }
                    }
                }
                while let Some(out) = pending.remove(&next_commit) {
                    commit_output(out);
                    next_commit += 1;
                }
                if abort.load(Ordering::Acquire) || stop.load(Ordering::Acquire) {
                    break;
                }
                while in_flight >= worker_count {
                    let Ok(msg) = msg_rx.recv() else {
                        break;
                    };
                    match msg {
                        FoldMsg::Progress(p, force) => emitter.emit(p, force),
                        FoldMsg::Done(res) => {
                            in_flight = in_flight.saturating_sub(1);
                            match *res {
                                Ok(out) => {
                                    pending.insert(out.fold_index, out);
                                }
                                Err(err) => record_err(err),
                            }
                            while let Some(out) = pending.remove(&next_commit) {
                                commit_output(out);
                                next_commit += 1;
                            }
                        }
                    }
                    if abort.load(Ordering::Acquire) || stop.load(Ordering::Acquire) {
                        break;
                    }
                }
                if abort.load(Ordering::Acquire) || stop.load(Ordering::Acquire) {
                    break;
                }
                match build_next_fold(fold_index) {
                    Ok(work) => {
                        if work_tx.send(work).is_err() {
                            break;
                        }
                        in_flight += 1;
                    }
                    Err(err) => {
                        record_err(err);
                        break;
                    }
                }
            }
            drop(work_tx);
            while in_flight > 0 {
                let Ok(msg) = msg_rx.recv() else {
                    break;
                };
                match msg {
                    FoldMsg::Progress(p, force) => emitter.emit(p, force),
                    FoldMsg::Done(res) => {
                        in_flight = in_flight.saturating_sub(1);
                        match *res {
                            Ok(out) => {
                                pending.insert(out.fold_index, out);
                            }
                            Err(err) => record_err(err),
                        }
                    }
                }
            }
            for handle in handles {
                handle.join().expect("GRU fold worker");
            }
        });

        while let Some(out) = pending.remove(&next_commit) {
            commit_output(out);
            next_commit += 1;
        }
        if stop.load(Ordering::Acquire) {
            return Err(GruError::Cancelled);
        }
        if let Some(err) = first_err {
            return Err(err);
        }
    }

    if let Some(probe) = probe
        && let Some(log) = train_window.work_log()
    {
        let _ = probe.projection.set(log);
    }
    Ok(GruShardOutput {
        fold_start: fold_range.start,
        fold_end: fold_range.end,
        oos_row_start,
        oos_row_end,
        securities_count: n,
        oos_predicted_cells,
        spec_hash,
        folds,
        fold_models,
        oos_signals_slice,
    })
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(crate) fn fit_seed_for_test(
    model: &GruModel,
    cache: &FoldTensorCache,
    config: &GruHyperParams,
    seed: u64,
    device: &Device,
    micro_batch_days: usize,
    val_batch_days: usize,
    use_detached_val: bool,
    stop: &AtomicBool,
    abort: &AtomicBool,
    fold_index: usize,
    folds_total: usize,
    completed: &AtomicUsize,
) -> Result<GruSeedSummary, GruError> {
    let mut noop = |_p: GruTrainProgress, _force: bool| {};
    fit_seed_with_micro_batch(
        model,
        cache,
        config,
        seed,
        device,
        micro_batch_days,
        val_batch_days,
        use_detached_val,
        stop,
        abort,
        &mut noop,
        fold_index,
        folds_total,
        0,
        1,
        completed,
        folds_total,
    )
}

#[allow(clippy::too_many_arguments)]
fn fit_seed(
    model: &GruModel,
    cache: &FoldTensorCache,
    config: &GruHyperParams,
    seed: u64,
    device: &Device,
    stop: &AtomicBool,
    abort: &AtomicBool,
    emit: &mut dyn FnMut(GruTrainProgress, bool),
    fold_index: usize,
    folds_total: usize,
    seed_index: usize,
    seeds_total: usize,
    completed: &AtomicUsize,
    total_fold_seeds: usize,
) -> Result<GruSeedSummary, GruError> {
    let micro_batch_days = if matches!(device, Device::Cpu) {
        CPU_TRAIN_MICRO_BATCH_DAYS
    } else {
        config.days_per_batch.max(1)
    };
    fit_seed_with_micro_batch(
        model,
        cache,
        config,
        seed,
        device,
        micro_batch_days,
        VAL_BATCH_DAYS,
        true,
        stop,
        abort,
        emit,
        fold_index,
        folds_total,
        seed_index,
        seeds_total,
        completed,
        total_fold_seeds,
    )
}

#[allow(clippy::too_many_arguments)]
fn fit_seed_with_micro_batch(
    model: &GruModel,
    cache: &FoldTensorCache,
    config: &GruHyperParams,
    seed: u64,
    device: &Device,
    micro_batch_days: usize,
    val_batch_days: usize,
    use_detached_val: bool,
    stop: &AtomicBool,
    abort: &AtomicBool,
    emit: &mut dyn FnMut(GruTrainProgress, bool),
    fold_index: usize,
    folds_total: usize,
    seed_index: usize,
    seeds_total: usize,
    completed: &AtomicUsize,
    total_fold_seeds: usize,
) -> Result<GruSeedSummary, GruError> {
    let vars = model.variables();
    let mut optimizer = AdamW::new(
        vars.clone(),
        ParamsAdamW {
            lr: config.learning_rate,
            weight_decay: config.weight_decay,
            ..ParamsAdamW::default()
        },
    )?;
    let mut rng = ChaCha8Rng::seed_from_u64(seed);
    let mut days: Vec<usize> = (0..cache.train_days.len()).collect();
    let mut summary = GruSeedSummary {
        seed,
        epochs_run: 0,
        best_epoch: config.epochs,
        best_valid_loss: None,
    };
    let mut best_weights = None;
    let total_batches = days.len().div_ceil(config.days_per_batch.max(1)).max(1);
    let epochs_denom = config.epochs.max(1) as f64;
    let fs_denom = total_fold_seeds.max(1) as f64;
    let micro_cap = micro_batch_days.max(1);
    let val_cap = val_batch_days.max(1);
    for epoch in 1..=config.epochs {
        days.shuffle(&mut rng);
        for (batch_idx, day_indices) in days.chunks(config.days_per_batch).enumerate() {
            check_stop_pair(stop, abort)?;
            let batch_days: Vec<_> = day_indices
                .iter()
                .map(|&idx| &cache.train_days[idx])
                .collect();
            let mut gradients = if batch_days.len() <= micro_cap {
                let (x_tfb, counts) =
                    pack_cached_days_tfb(&batch_days, cache.steps, cache.features, device)?;
                let preds = model.forward_tfb(&x_tfb, Some(&mut rng))?;
                let mut losses = Vec::with_capacity(batch_days.len());
                let mut offset = 0usize;
                for (day_sec, &len) in batch_days.iter().zip(&counts) {
                    let pred_d = preds.narrow(0, offset, len)?;
                    let target_d = Tensor::from_slice(&day_sec.targets, len, device)?;
                    losses.push(section_loss(&pred_d, &target_d, config.loss)?);
                    offset += len;
                }
                let loss = Tensor::stack(&losses, 0)?.mean_all()?;
                scalar_loss(&loss)?;
                loss.backward()?
            } else {
                let inv_d = 1.0 / batch_days.len() as f64;
                let mut acc_grads: Option<candle_core::backprop::GradStore> = None;
                for chunk in batch_days.chunks(micro_cap) {
                    check_stop_pair(stop, abort)?;
                    let (x_tfb, counts) =
                        pack_cached_days_tfb(chunk, cache.steps, cache.features, device)?;
                    let preds = model.forward_tfb(&x_tfb, Some(&mut rng))?;
                    let mut losses = Vec::with_capacity(chunk.len());
                    let mut offset = 0usize;
                    for (day_sec, &len) in chunk.iter().zip(&counts) {
                        let pred_d = preds.narrow(0, offset, len)?;
                        let target_d = Tensor::from_slice(&day_sec.targets, len, device)?;
                        losses.push(section_loss(&pred_d, &target_d, config.loss)?);
                        offset += len;
                    }
                    let chunk_loss = (Tensor::stack(&losses, 0)?.sum_all()? * inv_d)?;
                    scalar_loss(&chunk_loss)?;
                    let mut chunk_grads = chunk_loss.backward()?;
                    if let Some(acc) = acc_grads.as_mut() {
                        for var in &vars {
                            if let Some(g) = chunk_grads.remove(var) {
                                let merged = if let Some(prev) = acc.remove(var) {
                                    (prev + g)?
                                } else {
                                    g
                                };
                                acc.insert(var, merged);
                            }
                        }
                    } else {
                        acc_grads = Some(chunk_grads);
                    }
                }
                acc_grads.ok_or_else(|| GruError::Data("empty GRU batch".into()))?
            };
            clip_gradients(&vars, &mut gradients, config.grad_clip)?;
            optimizer.step(&gradients)?;
            let sub =
                ((epoch - 1) as f64 + (batch_idx + 1) as f64 / total_batches as f64) / epochs_denom;
            let done = completed.load(Ordering::Relaxed);
            emit(
                GruTrainProgress {
                    phase: GruTrainPhase::Training,
                    fold_index,
                    folds_total,
                    seed_index,
                    seeds_total,
                    seed,
                    epoch,
                    epochs_total: config.epochs,
                    completed_fold_seeds: done,
                    total_fold_seeds,
                    fraction: (done as f64 + sub) / fs_denom,
                },
                false,
            );
        }
        summary.epochs_run = epoch;
        let epoch_sub = epoch as f64 / epochs_denom;
        let done = completed.load(Ordering::Relaxed);
        emit(
            GruTrainProgress {
                phase: GruTrainPhase::Training,
                fold_index,
                folds_total,
                seed_index,
                seeds_total,
                seed,
                epoch,
                epochs_total: config.epochs,
                completed_fold_seeds: done,
                total_fold_seeds,
                fraction: (done as f64 + epoch_sub) / fs_denom,
            },
            false,
        );
        if cache.valid_days.is_empty() {
            continue;
        }
        let val_view = use_detached_val
            .then(|| model.inference_view())
            .transpose()?;
        let mut validation_loss = 0.0;
        for chunk in cache.valid_days.chunks(val_cap) {
            check_stop_pair(stop, abort)?;
            let refs: Vec<_> = chunk.iter().collect();
            let (x_tfb, counts) = pack_cached_days_tfb(&refs, cache.steps, cache.features, device)?;
            let preds = if let Some(view) = &val_view {
                view.forward_tfb(&x_tfb)?
            } else {
                model.forward_tfb(&x_tfb, None)?
            };
            let mut offset = 0usize;
            for (day_sec, &len) in refs.iter().zip(&counts) {
                let pred_d = preds.narrow(0, offset, len)?;
                let target_d = Tensor::from_slice(&day_sec.targets, len, device)?;
                let loss = section_loss(&pred_d, &target_d, config.loss)?;
                validation_loss += scalar_loss(&loss)?;
                offset += len;
            }
        }
        validation_loss /= cache.valid_days.len() as f64;
        if summary
            .best_valid_loss
            .is_none_or(|best| validation_loss < best)
        {
            summary.best_valid_loss = Some(validation_loss);
            summary.best_epoch = epoch;
            best_weights = Some(model.to_bytes()?);
        } else if epoch - summary.best_epoch >= config.early_stopping_patience {
            break;
        }
    }
    if let Some(weights) = best_weights {
        model.restore(&weights)?;
    }
    Ok(summary)
}

fn scalar_loss(loss: &Tensor) -> Result<f64, GruError> {
    let value = f64::from(loss.to_scalar::<f32>()?);
    if value.is_finite() {
        Ok(value)
    } else {
        Err(GruError::Data("non-finite GRU loss".into()))
    }
}

pub(crate) fn section_loss(
    predicted: &Tensor,
    target: &Tensor,
    loss: GruLoss,
) -> Result<Tensor, GruError> {
    Ok(match loss {
        GruLoss::IcLoss => {
            let a = predicted.broadcast_sub(&predicted.mean_all()?)?;
            let b = target.broadcast_sub(&target.mean_all()?)?;
            let epsilon = 1e-8;
            let scale_a = (a.sqr()?.sum_all()? + epsilon)?.sqrt()?;
            let scale_b = (b.sqr()?.sum_all()? + epsilon)?.sqrt()?;
            ((&a * &b)?.sum_all()?.neg()? / (&scale_a * &scale_b)?)?
        }
        GruLoss::Mse => (predicted - target)?.sqr()?.mean_all()?,
        GruLoss::Huber => {
            let abs = (predicted - target)?.abs()?;
            let clipped = abs.clamp(0.0, 1.0)?;
            ((clipped.sqr()? * 0.5)? + (&abs - &clipped)?)?.mean_all()?
        }
        GruLoss::NetSharpe => {
            return Err(GruError::InvalidConfig(
                "net_sharpe loss requires crypto time-series GRU (train_crypto_gru)".into(),
            ));
        }
    })
}

/// Differentiable fee- and funding-aware negative Sharpe loss over a contiguous trajectory `[L]`.
pub(crate) fn net_sharpe_loss(
    positions: &Tensor,
    step_returns: &Tensor,
    step_funding_unit: &Tensor,
    fee_rate: f64,
    ann_bars: f64,
    turnover_penalty: f64,
) -> Result<Tensor, GruError> {
    let len = positions.dim(0)?;
    if len < 2 {
        return Err(GruError::Data(
            "net_sharpe_loss requires trajectory length >= 2".into(),
        ));
    }
    let w_curr = positions.narrow(0, 1, len - 1)?;
    let w_prev = positions.narrow(0, 0, len - 1)?;
    let r = step_returns.narrow(0, 1, len - 1)?;
    let f = step_funding_unit.narrow(0, 1, len - 1)?;
    let dw = (&w_curr - &w_prev)?;
    // Smooth absolute value sqrt(dw^2 + delta^2) with delta = 1e-4 (delta^2 = 1e-8).
    let smooth_turn = (dw.sqr()? + 1e-8_f64)?.sqrt()?;
    let gross = (&w_curr * &r)?;
    let net_r = ((&gross - (&smooth_turn * fee_rate)?)? - (&w_curr * &f)?)?;
    let mu = net_r.mean_all()?;
    let centered = net_r.broadcast_sub(&mu)?;
    let sigma = (centered.sqr()?.mean_all()? + 1e-10_f64)?.sqrt()?;
    let neg_sharpe = ((&mu / &sigma)?.neg()? * ann_bars.sqrt())?;
    if turnover_penalty > 0.0 {
        let tv = smooth_turn.mean_all()?;
        Ok((&neg_sharpe + (&tv * turnover_penalty)?)?)
    } else {
        Ok(neg_sharpe)
    }
}

pub struct TsGruTrainOutput {
    pub oos_positions: Vec<f64>,
    pub eval: qsuite_eval::TimeSeriesEvalReport,
    pub fingerprint: Option<qsuite_eval::TimeSeriesFingerprint>,
    pub folds: Vec<TsGruFoldSummary>,
    pub fold_models: Vec<TsGruModelEntry>,
    pub oos_predicted_cells: usize,
    pub spec_hash: String,
}

fn precompute_ts_step_returns_and_funding(
    view: &qsuite_data_engine::CryptoDataView,
    eval_config: &qsuite_eval::TimeSeriesEvalConfig,
) -> (Vec<f32>, Vec<f32>) {
    let rows = view.panel.rows();
    let cols = view.instrument_ids.len();
    let prices = match eval_config.exec_price {
        qsuite_eval::ExecPriceMode::Open => &view.exec_open,
        qsuite_eval::ExecPriceMode::Vwap => &view.exec_vwap,
    };
    let mut step_r = vec![0.0_f32; rows * cols];
    let mut step_f = vec![0.0_f32; rows * cols];
    for (col, inst) in view.instrument_ids.iter().enumerate() {
        let mut fr_cursor = 0_usize;
        let events = &view.funding_by_asset[col];
        for t in 0..rows.saturating_sub(1) {
            let k = t * cols + col;
            let k_next = (t + 1) * cols + col;
            let p0 = prices[k];
            let p1 = prices[k_next];
            if p0.is_finite() && p1.is_finite() && p0 > 0.0 {
                let r = p1 / p0 - 1.0;
                if r.is_finite() {
                    step_r[k] = r as f32;
                }
            }
            if inst.product_kind() == qsuite_core::CryptoProductKind::UsdtPerp
                && p0.is_finite()
                && p0 > 0.0
            {
                let t_open = view.panel.bar_times[t].as_millis();
                let t_next = view.panel.bar_times[t + 1].as_millis();
                while fr_cursor < events.len() && events[fr_cursor].funding_time_ms <= t_open {
                    fr_cursor += 1;
                }
                let mut f_sum = 0.0_f64;
                while fr_cursor < events.len() && events[fr_cursor].funding_time_ms <= t_next {
                    let ev = events[fr_cursor];
                    let mark = ev.mark_price.unwrap_or(view.mark_close[k]);
                    if mark.is_finite() && mark > 0.0 {
                        f_sum += ev.funding_rate * (mark / p0);
                    }
                    fr_cursor += 1;
                }
                if f_sum.is_finite() {
                    step_f[k] = f_sum as f32;
                }
            }
        }
    }
    (step_r, step_f)
}

/// Trains a walk-forward crypto / CTA GRU model supporting both `GruLoss::NetSharpe`
/// (contiguous trajectory batching + `tanh`/`sigmoid` position head) and regression
/// losses (`Mse`/`Huber`) with `LabelMode::VolScaledReturn`.
pub fn train_crypto_gru(
    view: &qsuite_data_engine::CryptoDataView,
    extras: &[CheckedFactor],
    config: &GruTrainConfig,
    eval_config: &qsuite_eval::TimeSeriesEvalConfig,
    build_fingerprint: bool,
    stop: &AtomicBool,
) -> Result<TsGruTrainOutput, GruError> {
    train_crypto_gru_with_options(
        view,
        extras,
        config,
        eval_config,
        build_fingerprint,
        GruRuntimeOptions::default(),
        stop,
    )
}

pub fn train_crypto_gru_with_options(
    view: &qsuite_data_engine::CryptoDataView,
    extras: &[CheckedFactor],
    config: &GruTrainConfig,
    eval_config: &qsuite_eval::TimeSeriesEvalConfig,
    build_fingerprint: bool,
    options: GruRuntimeOptions,
    stop: &AtomicBool,
) -> Result<TsGruTrainOutput, GruError> {
    if config.feature_neutralize.is_some() {
        return Err(GruError::InvalidConfig(
            "feature_neutralize is unsupported for crypto GRU".into(),
        ));
    }
    if config.scope_universe.is_some() {
        return Err(GruError::InvalidConfig(
            "scope_universe is unsupported for crypto GRU".into(),
        ));
    }
    config.validate(extras.len())?;
    eval_config
        .validate()
        .map_err(|e| GruError::InvalidConfig(e.to_string()))?;
    if !matches!(
        config.preprocess,
        FeaturePreprocess::TsZscore | FeaturePreprocess::None
    ) {
        return Err(GruError::InvalidConfig(format!(
            "crypto GRU requires preprocess=ts_zscore or none, got {}",
            config.preprocess
        )));
    }
    if config.gru.loss != GruLoss::NetSharpe && config.label_mode != LabelMode::VolScaledReturn {
        return Err(GruError::InvalidConfig(
            "crypto GRU regression requires label_mode=vol_scaled_return".into(),
        ));
    }
    let rows = view.panel.rows();
    let cols = view.instrument_ids.len();
    if cols == 0 || rows < 3 {
        return Err(GruError::Data(
            "crypto GRU needs at least 3 bars and 1 instrument".into(),
        ));
    }
    let history = config.required_history_days();
    if view.eval_start_idx < history {
        return Err(GruError::Data(format!(
            "insufficient history for crypto GRU: need {history} warmup bars, have {}",
            view.eval_start_idx
        )));
    }
    let oos_start = view.eval_start_idx;
    let oos_end = rows - 1;
    let common = config.walk_forward();
    let scheduled: Vec<_> = schedule_strict(oos_start..oos_end, &common).collect();
    if scheduled.is_empty() {
        return Err(GruError::Data("no walk-forward folds scheduled".into()));
    }

    let norm_w = eval_config.resolved_norm_window();
    let halflife = ((30 * qsuite_core::DAY_MS) / view.interval.millis()).max(1) as usize;
    let fee_rate = eval_config.fee_bps / 10_000.0;
    let ann_bars = 365.0 * (86_400_000.0 / view.interval.millis() as f64);
    let traj_len = config.gru.trajectory_len.unwrap_or(256).max(2);
    let device = resolve_device(config.gru.device)?;
    let grid = crate::features::TsFeatureGrid::build(view, extras, config, norm_w)?;
    let (step_r, step_f) = precompute_ts_step_returns_and_funding(view, eval_config);
    let prices = match eval_config.exec_price {
        qsuite_eval::ExecPriceMode::Open => &view.exec_open,
        qsuite_eval::ExecPriceMode::Vwap => &view.exec_vwap,
    };
    let vol_labels: Vec<f32> = if config.gru.loss != GruLoss::NetSharpe {
        qsuite_combine::vol_scaled_forward_labels(prices, cols, config.label_horizon, halflife)
            .into_iter()
            .map(|v| if v.is_finite() { v as f32 } else { f32::NAN })
            .collect()
    } else {
        Vec::new()
    };

    let mut oos_raw = vec![f64::NAN; rows * cols];
    let mut folds = Vec::with_capacity(scheduled.len());
    let mut fold_models = Vec::with_capacity(scheduled.len() * config.gru.seeds.len());
    let mut oos_predicted_cells = 0_usize;

    let chunk_ranges = |range: Range<usize>| -> Vec<Range<usize>> {
        let mut out = Vec::new();
        let mut s = range.start;
        while s + 1 < range.end {
            let e = (s + traj_len).min(range.end);
            if e - s >= 2 {
                out.push(s..e);
            }
            s = e;
        }
        out
    };

    struct CryptoFoldOutput {
        fold_index: usize,
        pred_range: Range<usize>,
        pred_values: Vec<f64>,
        pred_samples: usize,
        summary: TsGruFoldSummary,
        models: Vec<TsGruModelEntry>,
    }

    let is_cpu = matches!(device, Device::Cpu);
    let physical_cores = qsuite_combine::detect_physical_cores();
    let effective_threads = options.compute_threads.unwrap_or(physical_cores).max(1);
    let est_fold_bytes = estimate_gru_fold_bytes(config, cols, grid.feature_count());
    let (fold_concurrency, _) = plan_gru_parallelism(
        is_cpu,
        effective_threads,
        physical_cores,
        scheduled.len(),
        config.gru.seeds.len(),
        est_fold_bytes,
        options.train_memory_budget_bytes,
    );

    let run_crypto_fold = |fold_index: usize,
                           fold: &qsuite_combine::Fold,
                           abort: &AtomicBool|
     -> Result<CryptoFoldOutput, GruError> {
        check_stop_pair(stop, abort)?;
        let train_chunks = chunk_ranges(fold.train.clone());
        let valid_chunks = fold.valid.clone().map(chunk_ranges).unwrap_or_default();
        if train_chunks.is_empty() {
            return Err(GruError::Data(format!(
                "crypto fold {fold_index} has fewer than 2 training bars"
            )));
        }
        let mut models = Vec::with_capacity(config.gru.seeds.len());
        let mut seeds = Vec::with_capacity(config.gru.seeds.len());
        let mut local_fold_models = Vec::with_capacity(config.gru.seeds.len());
        let pred_start_ms = view.panel.bar_times[fold.pred.start].as_millis();
        let pred_end_ms = view.panel.bar_times[fold.pred.end - 1].as_millis();

        for &seed in &config.gru.seeds {
            check_stop_pair(stop, abort)?;
            let model = GruModel::new(grid.feature_count(), &config.gru, seed, &device)?;
            let vars = model.variables();
            let mut optimizer = AdamW::new(
                vars.clone(),
                ParamsAdamW {
                    lr: config.gru.learning_rate,
                    weight_decay: config.gru.weight_decay,
                    ..ParamsAdamW::default()
                },
            )?;
            let mut rng = ChaCha8Rng::seed_from_u64(seed);
            let mut order: Vec<(usize, Range<usize>)> = (0..cols)
                .flat_map(|col| train_chunks.iter().cloned().map(move |r| (col, r)))
                .collect();
            let mut summary = GruSeedSummary {
                seed,
                epochs_run: 0,
                best_epoch: config.gru.epochs,
                best_valid_loss: None,
            };
            let mut best_weights = None;

            for epoch in 1..=config.gru.epochs {
                order.shuffle(&mut rng);
                for &(col, ref range) in &order {
                    check_stop_pair(stop, abort)?;
                    let input = grid.trajectory_tensor(col, range.clone(), &device)?;
                    let logits = model.forward_trajectory(&input, Some(&mut rng))?;
                    let loss = if config.gru.loss == GruLoss::NetSharpe {
                        let pos =
                            crate::model::activate_positions(&logits, eval_config.position_mode)?;
                        // Signal emitted at bar `t` close executes at bar `t + 1` (Delay = 1 Bar).
                        let r_vec: Vec<f32> = range
                            .clone()
                            .map(|t| {
                                if t + 1 < rows - 1 {
                                    step_r[(t + 1) * cols + col]
                                } else {
                                    0.0
                                }
                            })
                            .collect();
                        let f_vec: Vec<f32> = range
                            .clone()
                            .map(|t| {
                                if t + 1 < rows - 1 {
                                    step_f[(t + 1) * cols + col]
                                } else {
                                    0.0
                                }
                            })
                            .collect();
                        let r_t = Tensor::from_vec(r_vec, range.len(), &device)?;
                        let f_t = Tensor::from_vec(f_vec, range.len(), &device)?;
                        net_sharpe_loss(
                            &pos,
                            &r_t,
                            &f_t,
                            fee_rate,
                            ann_bars,
                            config.gru.turnover_penalty,
                        )?
                    } else {
                        let y_vec: Vec<f32> =
                            range.clone().map(|t| vol_labels[t * cols + col]).collect();
                        let valid_idx: Vec<u32> = y_vec
                            .iter()
                            .enumerate()
                            .filter_map(|(i, v)| v.is_finite().then_some(i as u32))
                            .collect();
                        if valid_idx.is_empty() {
                            continue;
                        }
                        let idx_t = Tensor::from_vec(valid_idx.clone(), valid_idx.len(), &device)?;
                        let pred_v = logits.index_select(&idx_t, 0)?;
                        let tgt_v: Vec<f32> =
                            valid_idx.iter().map(|&i| y_vec[i as usize]).collect();
                        let tgt_t = Tensor::from_vec(tgt_v, valid_idx.len(), &device)?;
                        section_loss(&pred_v, &tgt_t, config.gru.loss)?
                    };
                    scalar_loss(&loss)?;
                    let mut grads = loss.backward()?;
                    clip_gradients(&vars, &mut grads, config.gru.grad_clip)?;
                    optimizer.step(&grads)?;
                }
                summary.epochs_run = epoch;
                if valid_chunks.is_empty() {
                    continue;
                }
                let val_view = model.inference_view()?;
                let mut val_sum = 0.0;
                let mut val_cnt = 0_usize;
                for col in 0..cols {
                    for range in &valid_chunks {
                        check_stop_pair(stop, abort)?;
                        let input = grid.trajectory_tensor(col, range.clone(), &device)?;
                        let logits = val_view.forward_trajectory(&input)?;
                        let loss = if config.gru.loss == GruLoss::NetSharpe {
                            let pos = crate::model::activate_positions(
                                &logits,
                                eval_config.position_mode,
                            )?;
                            let r_vec: Vec<f32> = range
                                .clone()
                                .map(|t| {
                                    if t + 1 < rows - 1 {
                                        step_r[(t + 1) * cols + col]
                                    } else {
                                        0.0
                                    }
                                })
                                .collect();
                            let f_vec: Vec<f32> = range
                                .clone()
                                .map(|t| {
                                    if t + 1 < rows - 1 {
                                        step_f[(t + 1) * cols + col]
                                    } else {
                                        0.0
                                    }
                                })
                                .collect();
                            let r_t = Tensor::from_vec(r_vec, range.len(), &device)?;
                            let f_t = Tensor::from_vec(f_vec, range.len(), &device)?;
                            net_sharpe_loss(
                                &pos,
                                &r_t,
                                &f_t,
                                fee_rate,
                                ann_bars,
                                config.gru.turnover_penalty,
                            )?
                        } else {
                            let y_vec: Vec<f32> =
                                range.clone().map(|t| vol_labels[t * cols + col]).collect();
                            let valid_idx: Vec<u32> = y_vec
                                .iter()
                                .enumerate()
                                .filter_map(|(i, v)| v.is_finite().then_some(i as u32))
                                .collect();
                            if valid_idx.is_empty() {
                                continue;
                            }
                            let idx_t =
                                Tensor::from_vec(valid_idx.clone(), valid_idx.len(), &device)?;
                            let pred_v = logits.index_select(&idx_t, 0)?;
                            let tgt_v: Vec<f32> =
                                valid_idx.iter().map(|&i| y_vec[i as usize]).collect();
                            let tgt_t = Tensor::from_vec(tgt_v, valid_idx.len(), &device)?;
                            section_loss(&pred_v, &tgt_t, config.gru.loss)?
                        };
                        val_sum += scalar_loss(&loss)?;
                        val_cnt += 1;
                    }
                }
                if val_cnt == 0 {
                    continue;
                }
                let val_loss = val_sum / val_cnt as f64;
                if summary.best_valid_loss.is_none_or(|b| val_loss < b) {
                    summary.best_valid_loss = Some(val_loss);
                    summary.best_epoch = epoch;
                    best_weights = Some(model.to_bytes()?);
                } else if epoch - summary.best_epoch >= config.gru.early_stopping_patience {
                    break;
                }
            }
            if let Some(w) = best_weights {
                model.restore(&w)?;
            }
            local_fold_models.push(TsGruModelEntry {
                fold_index,
                seed,
                pred_start_ms,
                pred_end_ms,
                best_epoch: summary.best_epoch,
                safetensors_bytes: model.to_bytes()?,
            });
            seeds.push(summary);
            models.push(model);
        }

        // OOS inference: for NetSharpe average bounded seed positions directly without cross-sectional z-score.
        let views: Vec<GruInferenceView> = models
            .iter()
            .map(GruModel::inference_view)
            .collect::<Result<Vec<_>, _>>()?;
        let mut pred_values = vec![f64::NAN; fold.pred.len() * cols];
        let mut pred_samples = 0_usize;
        for col in 0..cols {
            check_stop_pair(stop, abort)?;
            let input = grid.trajectory_tensor(col, fold.pred.clone(), &device)?;
            let mut acc = vec![0.0_f64; fold.pred.len()];
            for model_view in &views {
                let logits = model_view.forward_trajectory(&input)?;
                let out_t = if config.gru.loss == GruLoss::NetSharpe {
                    crate::model::activate_positions(&logits, eval_config.position_mode)?
                } else {
                    logits
                };
                let vals: Vec<f32> = out_t.to_vec1()?;
                for (a, v) in acc.iter_mut().zip(vals) {
                    *a += f64::from(v);
                }
            }
            let inv = 1.0 / models.len() as f64;
            for (offset, a) in acc.into_iter().enumerate() {
                let t = fold.pred.start + offset;
                let k = t * cols + col;
                if !view.halted[k] {
                    pred_values[offset * cols + col] = a * inv;
                    pred_samples += 1;
                }
            }
        }
        Ok(CryptoFoldOutput {
            fold_index,
            pred_range: fold.pred.clone(),
            pred_values,
            pred_samples,
            summary: TsGruFoldSummary {
                fold_index,
                train_start_ms: view.panel.bar_times[fold.train.start].as_millis(),
                train_end_ms: view.panel.bar_times[fold.train.end - 1].as_millis(),
                valid_start_ms: fold
                    .valid
                    .as_ref()
                    .map(|r| view.panel.bar_times[r.start].as_millis()),
                valid_end_ms: fold
                    .valid
                    .as_ref()
                    .map(|r| view.panel.bar_times[r.end - 1].as_millis()),
                pred_start_ms,
                pred_end_ms,
                train_samples: fold.train.len() * cols,
                valid_samples: fold.valid.as_ref().map_or(0, |r| r.len() * cols),
                pred_samples,
                seeds,
            },
            models: local_fold_models,
        })
    };

    let abort = AtomicBool::new(false);
    let mut ordered_outputs = BTreeMap::<usize, CryptoFoldOutput>::new();
    if fold_concurrency <= 1 {
        for (fold_index, fold) in scheduled.iter().enumerate() {
            let out = run_crypto_fold(fold_index, fold, &abort)?;
            ordered_outputs.insert(out.fold_index, out);
        }
    } else {
        let next_fold = AtomicUsize::new(0);
        let parts: Vec<Result<Vec<CryptoFoldOutput>, GruError>> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..fold_concurrency)
                .map(|_| {
                    scope.spawn(|| {
                        let mut local = Vec::new();
                        loop {
                            let idx = next_fold.fetch_add(1, Ordering::Relaxed);
                            let Some(fold) = scheduled.get(idx) else {
                                break;
                            };
                            match run_crypto_fold(idx, fold, &abort) {
                                Ok(out) => local.push(out),
                                Err(err) => {
                                    abort.store(true, Ordering::Release);
                                    return Err(err);
                                }
                            }
                        }
                        Ok(local)
                    })
                })
                .collect();
            handles
                .into_iter()
                .map(|h| h.join().expect("crypto GRU fold worker"))
                .collect()
        });
        for part in parts {
            for out in part? {
                ordered_outputs.insert(out.fold_index, out);
            }
        }
    }

    for (_, out) in ordered_outputs {
        let start = out.pred_range.start * cols;
        oos_raw[start..start + out.pred_values.len()].copy_from_slice(&out.pred_values);
        oos_predicted_cells += out.pred_samples;
        folds.push(out.summary);
        fold_models.extend(out.models);
    }

    let hash_bytes = serde_json::to_vec(&(
        "crypto_gru",
        config,
        extras
            .iter()
            .map(|e| e.expr_hash.as_str())
            .collect::<Vec<_>>(),
        eval_config.interval.as_str(),
        eval_config.start_time_ms,
        eval_config.end_time_ms,
        view.data_cutoff_time_ms,
    ))
    .map_err(|e| GruError::Data(e.to_string()))?;
    let spec_hash = {
        use sha2::{Digest, Sha256};
        format!("{:x}", Sha256::digest(hash_bytes))
    };

    let (oos_positions, valid_mask) = if config.gru.loss == GruLoss::NetSharpe {
        // Apply Delay = 1 Bar so signal generated at bar `t - 1` close is held during bar `t`.
        let mut pos = vec![0.0; rows * cols];
        let mut mask = vec![false; (rows - oos_start) * cols];
        for t in oos_start..rows {
            for col in 0..cols {
                if t > 0 {
                    let v = oos_raw[(t - 1) * cols + col];
                    if v.is_finite() {
                        pos[t * cols + col] = v;
                        mask[(t - oos_start) * cols + col] = true;
                    }
                }
            }
        }
        (pos, mask)
    } else {
        let pos = qsuite_eval::map_signals_to_positions(
            &oos_raw,
            cols,
            oos_start,
            norm_w,
            eval_config.z_max,
            eval_config.position_mode,
        );
        let mask: Vec<bool> = oos_raw[oos_start * cols..]
            .iter()
            .map(|v| v.is_finite())
            .collect();
        (pos, mask)
    };
    let eval = qsuite_eval::evaluate_time_series_positions(
        view,
        &oos_positions,
        Some(&valid_mask),
        &spec_hash,
        eval_config,
    )?;
    let fingerprint =
        build_fingerprint.then(|| qsuite_eval::build_time_series_fingerprint(&eval, 2048));

    Ok(TsGruTrainOutput {
        oos_positions,
        eval,
        fingerprint,
        folds,
        fold_models,
        oos_predicted_cells,
        spec_hash,
    })
}

#[allow(clippy::too_many_arguments)]
fn predict_tfb_chunks(
    views: &[GruInferenceView],
    days: &[PredictDaySection],
    steps: usize,
    features: usize,
    securities: usize,
    device: &Device,
    batch_days: usize,
    stop: &AtomicBool,
    abort: &AtomicBool,
    out_rows: &mut [f64],
) -> Result<usize, GruError> {
    let mut total_samples = 0usize;
    let inv_models = 1.0 / views.len().max(1) as f64;
    let cap = batch_days.max(1);
    for (chunk_idx, chunk) in days.chunks(cap).enumerate() {
        check_stop_pair(stop, abort)?;
        let non_empty: Vec<(usize, &PredictDaySection)> = chunk
            .iter()
            .enumerate()
            .filter(|(_, d)| !d.securities.is_empty())
            .collect();
        if non_empty.is_empty() {
            continue;
        }
        let refs: Vec<_> = non_empty.iter().map(|(_, d)| *d).collect();
        let (x_tfb, counts) = pack_predict_days_tfb(&refs, steps, features, device)?;
        let base_day = chunk_idx * cap;
        for (local_idx, day_sec) in &non_empty {
            let row = &mut out_rows
                [(base_day + local_idx) * securities..(base_day + local_idx + 1) * securities];
            for &col in &day_sec.securities {
                if day_sec.output.as_ref().is_none_or(|output| output[col]) {
                    row[col] = 0.0;
                    total_samples += 1;
                }
            }
        }
        for view in views {
            let all_preds = view.predict_tfb(&x_tfb)?;
            let mut offset = 0usize;
            for ((local_idx, day_sec), &len) in non_empty.iter().zip(&counts) {
                let mut section: Vec<(usize, f64)> = day_sec
                    .securities
                    .iter()
                    .copied()
                    .zip(
                        all_preds[offset..offset + len]
                            .iter()
                            .map(|&v| f64::from(v)),
                    )
                    .collect();
                if section.iter().any(|&(_, value)| !value.is_finite()) {
                    return Err(GruError::Data("non-finite GRU prediction".into()));
                }
                if let Some(reference) = &day_sec.reference {
                    let (scale, mean, std) = qsuite_factor::stats::standardize_moments(
                        reference.iter().map(|&idx| section[idx].1),
                    );
                    for (_, score) in &mut section {
                        *score = qsuite_factor::stats::apply_standardize(*score, scale, mean, std);
                    }
                } else {
                    standardize(&mut section);
                }
                let row = &mut out_rows
                    [(base_day + local_idx) * securities..(base_day + local_idx + 1) * securities];
                for (col, score) in section {
                    if day_sec.output.as_ref().is_none_or(|output| output[col]) {
                        row[col] += score * inv_models;
                    }
                }
                offset += len;
            }
        }
    }
    Ok(total_samples)
}

pub fn predict_gru_signals(
    engine: &mut DataEngine,
    eval_config: &EvalConfig,
    extra_factors: &[FactorSpec],
    config: &GruTrainConfig,
    fold_models: &[GruModelEntry],
) -> Result<Vec<f64>, GruError> {
    predict_gru_signals_cancellable(
        engine,
        eval_config,
        extra_factors,
        config,
        fold_models,
        &AtomicBool::new(false),
    )
}
pub fn predict_gru_signals_cancellable(
    engine: &mut DataEngine,
    eval_config: &EvalConfig,
    extra_factors: &[FactorSpec],
    config: &GruTrainConfig,
    fold_models: &[GruModelEntry],
    stop: &AtomicBool,
) -> Result<Vec<f64>, GruError> {
    check_stop(stop)?;
    if config.gru.loss == GruLoss::NetSharpe
        || config.label_mode == LabelMode::VolScaledReturn
        || config.preprocess == crate::FeaturePreprocess::TsZscore
    {
        return Err(GruError::InvalidConfig(
            "net_sharpe, vol_scaled_return, and ts_zscore require crypto GRU (train_crypto_gru)"
                .into(),
        ));
    }
    let extras = check_extras(extra_factors)?;
    config.validate(extras.len())?;
    let warmup = gru_inference_warmup(config, extras.iter().map(|e| e.warmup_days));
    let ctx = EvalContext::prepare(
        engine,
        eval_config,
        warmup,
        feature_fields_for_config(config, &extras),
    )?;
    predict_gru_signals_on_view(ctx.0, ctx.obs_dates(), &extras, config, fold_models, stop)
}

pub type GruDailySignals = BTreeMap<qsuite_core::TradeDate, Vec<(qsuite_core::SecurityId, f64)>>;

pub fn check_gru_extras(inputs: &[FactorSpec]) -> Result<Vec<CheckedFactor>, GruError> {
    check_extras(inputs)
}

pub fn predict_gru_signals_for_backtest(
    engine: &mut DataEngine,
    eval: &EvalConfig,
    inputs: &[FactorSpec],
    config: &GruTrainConfig,
    models: &[GruModelEntry],
    stop: &AtomicBool,
) -> Result<GruDailySignals, GruError> {
    check_stop(stop)?;
    let extras = check_extras(inputs)?;
    config.validate(extras.len())?;
    let view = engine.prepare(&qsuite_data_engine::DataRequest {
        eval_start: eval.start,
        eval_end: eval.end,
        universe: eval.universe.clone(),
        benchmark: eval.benchmark,
        min_list_days: eval.min_list_days,
        warmup_days: gru_inference_warmup(config, extras.iter().map(|e| e.warmup_days)),
        fields: feature_fields_for_config(config, &extras),
        sim_context: None,
    })?;
    predict_gru_signals_on_view_for_backtest(view, &extras, config, models, Some(1), stop, None)
}

pub fn predict_gru_signals_on_view_for_backtest(
    view: &qsuite_data_engine::DataView,
    extras: &[CheckedFactor],
    config: &GruTrainConfig,
    models: &[GruModelEntry],
    compute_threads: Option<usize>,
    stop: &AtomicBool,
    on_progress: Option<&mut dyn FnMut(usize, usize)>,
) -> Result<GruDailySignals, GruError> {
    let panel = view.panel();
    let dates = &view.dates()[panel.eval_start_idx..];
    let mut config = config.clone();
    config.gru.device = crate::DevicePreference::Auto;
    let scores = predict_gru_signals_on_view_with_threads(
        view,
        dates,
        extras,
        &config,
        models,
        compute_threads,
        stop,
        on_progress,
    )?;
    let mut daily = BTreeMap::new();
    for (&date, row) in dates
        .iter()
        .zip(scores.chunks(panel.securities.len().max(1)))
    {
        let values: Vec<_> = panel
            .securities
            .iter()
            .zip(row)
            .filter(|(_, v)| v.is_finite())
            .map(|(security, &v)| (security.security_id, v))
            .collect();
        if !values.is_empty() {
            daily.insert(date, values);
        }
    }
    Ok(daily)
}

fn predict_gru_signals_on_view(
    view: &qsuite_data_engine::DataView,
    obs_dates: &[qsuite_core::TradeDate],
    extras: &[CheckedFactor],
    config: &GruTrainConfig,
    fold_models: &[GruModelEntry],
    stop: &AtomicBool,
) -> Result<Vec<f64>, GruError> {
    predict_gru_signals_on_view_with_threads(
        view,
        obs_dates,
        extras,
        config,
        fold_models,
        Some(1),
        stop,
        None,
    )
}

#[expect(clippy::too_many_arguments)]
pub fn predict_gru_signals_on_view_with_threads(
    view: &qsuite_data_engine::DataView,
    obs_dates: &[qsuite_core::TradeDate],
    extras: &[CheckedFactor],
    config: &GruTrainConfig,
    fold_models: &[GruModelEntry],
    compute_threads: Option<usize>,
    stop: &AtomicBool,
    mut on_progress: Option<&mut dyn FnMut(usize, usize)>,
) -> Result<Vec<f64>, GruError> {
    let (panel, mask) = (view.panel(), view.mask());
    let mut by_fold = BTreeMap::<_, Vec<_>>::new();
    for model in fold_models {
        by_fold.entry(model.fold_index).or_default().push(model);
    }
    let mut folds = Vec::new();
    for (index, models) in by_fold {
        let first = models[0];
        let seeds: BTreeMap<_, _> = models.iter().map(|&model| (model.seed, model)).collect();
        if seeds.len() != models.len()
            || seeds.len() != config.gru.seeds.len()
            || first.pred_start > first.pred_end
            || models.iter().any(|model| {
                model.pred_start != first.pred_start
                    || model.pred_end != first.pred_end
                    || model.active_extra_indices != first.active_extra_indices
            })
        {
            return Err(GruError::Data(format!(
                "invalid model set for fold {index}"
            )));
        }
        if let Some(indices) = &first.active_extra_indices {
            let mut uniq = std::collections::BTreeSet::new();
            for &extra_idx in indices {
                if usize::from(extra_idx) >= extras.len() || !uniq.insert(extra_idx) {
                    return Err(GruError::Data(format!(
                        "invalid active_extra_indices for fold {index}"
                    )));
                }
            }
        }
        let ordered = config
            .gru
            .seeds
            .iter()
            .map(|seed| {
                seeds.get(seed).copied().ok_or_else(|| {
                    GruError::Data(format!("missing model for fold {index} seed {seed}"))
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        folds.push(((first.pred_start, first.pred_end), ordered));
    }
    if folds.is_empty() {
        return Err(GruError::InvalidConfig(
            "at least one fold model is required".into(),
        ));
    }
    let threads = compute_threads.unwrap_or(1).max(1);
    let first_obs_idx = obs_dates
        .first()
        .and_then(|d| panel.cn_a_dates().binary_search(d).ok())
        .unwrap_or(panel.eval_start_idx);
    let oos_feature_start = first_obs_idx
        .min(panel.eval_start_idx)
        .saturating_sub(config.seq_len.saturating_sub(1));
    let pool = view.sample_pool_from(config.walk_forward().sampling(), false, oos_feature_start)?;
    let mut window = RollingFeatureWindow::new_for_range(
        panel,
        mask,
        extras,
        config,
        oos_feature_start,
        oos_feature_start,
        pool.as_ref(),
        stop,
    )?;
    let device = resolve_device(config.gru.device)?;
    folds.sort_by_key(|(range, _)| range.0);
    let ranges: Vec<_> = folds.iter().map(|(range, _)| *range).collect();
    let n = panel.securities.len();
    let cells = obs_dates
        .len()
        .checked_mul(n)
        .ok_or_else(|| GruError::Data("signal matrix size overflow".into()))?;
    let mut signals = vec![f64::NAN; cells];
    let mut grouped: BTreeMap<usize, Vec<(usize, usize)>> = BTreeMap::new();
    for (offset, &date) in obs_dates.iter().enumerate() {
        check_stop(stop)?;
        let day = panel.index_of_date(date).map_err(|_| {
            GruError::Data(format!("observation date {date} is absent from the panel"))
        })?;
        if date < ranges[0].0 {
            continue;
        }
        let index = select_fold_index(&ranges, date);
        grouped.entry(index).or_default().push((offset, day));
    }
    let active: Vec<(usize, Vec<(usize, usize)>)> = grouped.into_iter().collect();
    window.plan_inference(
        view,
        active.iter().map(|(idx, entries)| {
            (
                folds[*idx].1[0].active_extra_indices.as_deref(),
                entries.as_slice(),
            )
        }),
    )?;
    let total_active = active.len();
    let seq_lookback = config.seq_len.saturating_sub(1);
    for (done, (fold_idx, day_entries)) in active.iter().enumerate() {
        check_stop(stop)?;
        let active_extra = folds[*fold_idx].1[0].active_extra_indices.as_deref();
        let feature_count = window.fold_feature_count(active_extra);
        if feature_count == 0 {
            return Err(GruError::InvalidConfig(
                "GRU fold has zero active features".into(),
            ));
        }
        let max_day = day_entries.iter().map(|&(_, d)| d).max().unwrap_or(0);
        window.advance_to(max_day + 1, threads, stop)?;
        let views = folds[*fold_idx]
            .1
            .iter()
            .map(|model| {
                GruModel::from_bytes(
                    feature_count,
                    &config.gru,
                    &model.safetensors_bytes,
                    &device,
                )?
                .inference_view()
            })
            .collect::<Result<Vec<_>, _>>()?;
        let abort = AtomicBool::new(false);
        if matches!(device, Device::Cpu) && threads > 1 && day_entries.len() > PREDICT_BATCH_DAYS {
            let chunks: Vec<&[(usize, usize)]> = day_entries.chunks(PREDICT_BATCH_DAYS).collect();
            let next = AtomicUsize::new(0);
            let next_ref = &next;
            let chunks_ref = chunks.as_slice();
            let views_ref = &views;
            let window_ref = &window;
            let abort_ref = &abort;
            let device_ref = &device;
            let workers = threads.min(chunks.len());
            type ChunkPreds = Vec<(usize, Vec<f64>)>;
            let results: Vec<Result<ChunkPreds, GruError>> = std::thread::scope(|scope| {
                let handles: Vec<_> = (0..workers)
                    .map(|_| {
                        scope.spawn(move || {
                            let mut out = Vec::new();
                            loop {
                                check_stop(stop)?;
                                let idx = next_ref.fetch_add(1, Ordering::Relaxed);
                                let Some(&chunk_entries) = chunks_ref.get(idx) else {
                                    break;
                                };
                                let day_sections: Vec<_> = chunk_entries
                                    .iter()
                                    .map(|&(_, day)| {
                                        window_ref.extract_predict_day_tfb_active(day, active_extra)
                                    })
                                    .collect();
                                let mut buf = vec![f64::NAN; chunk_entries.len() * n];
                                predict_tfb_chunks(
                                    views_ref,
                                    &day_sections,
                                    config.seq_len,
                                    feature_count,
                                    n,
                                    device_ref,
                                    PREDICT_BATCH_DAYS,
                                    stop,
                                    abort_ref,
                                    &mut buf,
                                )?;
                                for (i, &(offset, _)) in chunk_entries.iter().enumerate() {
                                    out.push((offset, buf[i * n..(i + 1) * n].to_vec()));
                                }
                            }
                            Ok(out)
                        })
                    })
                    .collect();
                handles
                    .into_iter()
                    .map(|h| h.join().expect("GRU inference worker"))
                    .collect()
            });
            for res in results {
                for (offset, row) in res? {
                    signals[offset * n..(offset + 1) * n].copy_from_slice(&row);
                }
            }
        } else {
            let day_sections: Vec<_> = day_entries
                .iter()
                .map(|&(_, day)| window.extract_predict_day_tfb_active(day, active_extra))
                .collect();
            let mut buf = vec![f64::NAN; day_entries.len() * n];
            predict_tfb_chunks(
                &views,
                &day_sections,
                config.seq_len,
                feature_count,
                n,
                &device,
                PREDICT_BATCH_DAYS,
                stop,
                &abort,
                &mut buf,
            )?;
            for (i, &(offset, _)) in day_entries.iter().enumerate() {
                signals[offset * n..(offset + 1) * n].copy_from_slice(&buf[i * n..(i + 1) * n]);
            }
        }
        if let Some(cb) = &mut on_progress {
            cb(done + 1, total_active);
        }
        if let Some((_, next_entries)) = active.get(done + 1)
            && let Some(min_next_day) = next_entries.iter().map(|&(_, d)| d).min()
        {
            window.release_before(min_next_day.saturating_sub(seq_lookback));
        }
    }
    Ok(signals)
}
