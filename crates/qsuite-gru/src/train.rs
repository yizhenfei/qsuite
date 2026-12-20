#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]

use std::sync::atomic::{AtomicBool, Ordering};
fn check_stop(stop: &AtomicBool) -> Result<(), GruError> {
    if stop.load(Ordering::Acquire) {
        Err(GruError::Cancelled)
    } else {
        Ok(())
    }
}
use candle_core::{Device, Tensor};
use candle_nn::{AdamW, Optimizer, ParamsAdamW};
use qsuite_combine::{schedule_strict, select_fold_index, standardize};
use qsuite_core::RiskStatus;
use qsuite_data_engine::DataEngine;
use qsuite_eval::EvalConfigExt;
use qsuite_eval::{EvalConfig, EvalContext, FactorEvalReport, FingerprintConfig};
use qsuite_factor::{CheckedFactor, FactorSpec, check_factor};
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
    FeatureGrid, GruError, GruFoldSummary, GruHyperParams, GruLoss, GruModel, GruModelEntry,
    GruSeedSummary, GruTrainConfig, LabelMode, SequenceBatch, features::feature_fields,
    model::clip_gradients, required_warmup_days, resolve_device,
};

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
    check_stop(stop)?;
    let extras = check_extras(extra_factors)?;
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
        eval_config.data_request(warmup, feature_fields(config.feature_set, &extras))?;
    request
        .sim_context
        .as_mut()
        .expect("evaluation request")
        .history_days = Some(config.required_history_days());
    let ctx = EvalContext(engine.prepare(&request)?);
    train_checked(
        &ctx,
        &extras,
        eval_config,
        config,
        warmup,
        fingerprint,
        stop,
        &mut emitter,
    )
}

#[allow(clippy::too_many_arguments)]
fn train_checked(
    ctx: &EvalContext,
    extras: &[CheckedFactor],
    eval_config: &EvalConfig,
    config: &GruTrainConfig,
    warmup: usize,
    fingerprint: Option<&FingerprintConfig>,
    stop: &AtomicBool,
    emitter: &mut ProgressEmitter<'_>,
) -> Result<GruTrainOutput, GruError> {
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
    let dates = &panel.dates[feature_start..];
    let spec_hash = config.spec_hash(
        &extras
            .iter()
            .map(|extra| extra.expr_hash.as_str())
            .collect::<Vec<_>>(),
        eval_config,
        *ctx.eval_dates()
            .last()
            .ok_or_else(|| GruError::Data("no evaluation dates".into()))?,
        panel.latest_trade_date,
        ctx.0.manifest_id.as_str(),
    )?;
    let device = resolve_device(config.gru.device)?;
    let pool = ctx.sample_pool(config.walk_forward().sampling(), true)?;
    let grid =
        FeatureGrid::build_with_pool(panel, ctx.mask(), extras, config, 0, Some(1), pool.as_ref())?;
    let inference_warmup = gru_inference_warmup(config, extras.iter().map(|e| e.warmup_days));
    let first_obs_idx = ctx
        .obs_dates()
        .first()
        .and_then(|d| panel.dates.binary_search(d).ok())
        .unwrap_or(oos_start);
    let oos_feature_start = first_obs_idx
        .min(oos_start)
        .saturating_sub(config.seq_len.saturating_sub(1));
    let oos_grid = (oos_feature_start > 0 && extras.iter().any(crate::features::factor_uses_sma))
        .then(|| {
            FeatureGrid::build_with_pool(
                panel,
                ctx.mask(),
                extras,
                config,
                oos_feature_start,
                Some(1),
                pool.as_ref(),
            )
        })
        .transpose()?;

    let filtered = pool.is_some();
    let members: Vec<_> = (feature_start..panel.dates.len())
        .flat_map(|day| {
            ctx.mask()
                .row(day)
                .iter()
                .enumerate()
                .map(move |(col, &member)| {
                    member
                        && (filtered
                            || panel.risk_status[day * n + col] == Some(RiskStatus::Normal))
                })
        })
        .collect();
    let eligible = pool.as_ref().map(|pool| {
        let mut allowed = vec![false; members.len()];
        for day in feature_start..panel.dates.len() {
            for col in grid.sequence_members(day) {
                allowed[(day - feature_start) * n + col] = pool.label(day * n + col);
            }
        }
        allowed
    });
    let labels = forward_labels(
        &members,
        n,
        &ctx.price_history,
        config.label_horizon,
        config.label_mode,
        eligible.as_deref(),
        config.rank_within_filtered.unwrap_or(true),
    );
    let usable: Vec<_> = if filtered {
        labels
            .chunks_exact(n)
            .map(|row| row.iter().filter(|v| v.is_finite()).count())
            .collect()
    } else {
        Vec::new()
    };
    drop(eligible);
    let labeled = LabeledGrid {
        grid: &grid,
        labels: &labels,
        feature_start,
        securities: n,
    };
    let mut oos_signals = vec![f64::NAN; ctx.obs_dates().len() * n];
    let mut oos_predicted_cells = 0;
    let mut folds = Vec::new();
    let mut fold_models = Vec::new();
    let common = config.walk_forward();
    let schedule: Vec<_> =
        schedule_strict(history..history + ctx.obs_dates().len(), &common).collect();
    let folds_total = schedule.len();
    let seeds_total = config.gru.seeds.len();
    let total_fold_seeds = folds_total.saturating_mul(seeds_total);
    let mut completed_fold_seeds = 0usize;
    let denom = total_fold_seeds.max(1) as f64;
    for (fold_index, fold) in schedule.into_iter().enumerate() {
        let (train_days, train_samples) = labeled.usable_days(fold.train.clone(), config.gru.loss);
        let (valid_days, valid_samples) = fold.valid.clone().map_or((Vec::new(), 0), |days| {
            labeled.usable_days(days, config.gru.loss)
        });
        if train_days.is_empty() || (fold.valid.is_some() && valid_days.is_empty()) {
            return Err(GruError::Data(format!(
                "fold {fold_index} has no usable training or validation sections"
            )));
        }
        let pred_start = dates[fold.pred.start];
        let pred_end = dates[fold.pred.end - 1];
        let mut models = Vec::new();
        let mut seeds = Vec::new();
        for (seed_index, &seed) in config.gru.seeds.iter().enumerate() {
            check_stop(stop)?;
            emitter.emit(
                GruTrainProgress {
                    phase: GruTrainPhase::Training,
                    fold_index,
                    folds_total,
                    seed_index,
                    seeds_total,
                    seed,
                    epoch: 0,
                    epochs_total: config.gru.epochs,
                    completed_fold_seeds,
                    total_fold_seeds,
                    fraction: completed_fold_seeds as f64 / denom,
                },
                true,
            );
            let model = GruModel::new(grid.feature_count(), &config.gru, seed, &device)?;
            let summary = fit_seed(
                &model,
                &labeled,
                &train_days,
                &valid_days,
                &config.gru,
                seed,
                &device,
                stop,
                emitter,
                fold_index,
                folds_total,
                seed_index,
                seeds_total,
                completed_fold_seeds,
                total_fold_seeds,
            )?;
            completed_fold_seeds += 1;
            emitter.emit(
                GruTrainProgress {
                    phase: GruTrainPhase::Training,
                    fold_index,
                    folds_total,
                    seed_index,
                    seeds_total,
                    seed,
                    epoch: summary.epochs_run,
                    epochs_total: config.gru.epochs,
                    completed_fold_seeds,
                    total_fold_seeds,
                    fraction: completed_fold_seeds as f64 / denom,
                },
                true,
            );
            let bytes = model.to_bytes()?;
            fold_models.push(GruModelEntry {
                fold_index,
                seed,
                pred_start,
                pred_end,
                best_epoch: summary.best_epoch,
                safetensors_bytes: bytes,
            });
            seeds.push(summary);
            models.push(model);
        }
        emitter.emit(
            GruTrainProgress {
                phase: GruTrainPhase::Predicting,
                fold_index,
                folds_total,
                seed_index: seeds_total,
                seeds_total,
                seed: config.gru.seeds.last().copied().unwrap_or(0),
                epoch: 0,
                epochs_total: config.gru.epochs,
                completed_fold_seeds,
                total_fold_seeds,
                fraction: completed_fold_seeds as f64 / denom,
            },
            true,
        );
        let mut pred_samples = 0;
        let pred_grid = oos_grid.as_ref().unwrap_or(&grid);
        for day in fold.pred {
            check_stop(stop)?;
            let target = (day - history) * n;
            pred_samples += predict_section(
                &models,
                &pred_grid.sequence_window(feature_start + day),
                &mut oos_signals[target..target + n],
            )?;
        }
        oos_predicted_cells += pred_samples;
        folds.push(GruFoldSummary {
            pool: pool.as_ref().map(|p| {
                p.summary(
                    feature_start,
                    fold.train.clone(),
                    fold.valid.clone(),
                    &usable,
                )
            }),
            fold_index,
            train_start: dates[fold.train.start],
            train_end: dates[fold.train.end - 1],
            valid_start: fold.valid.as_ref().map(|valid| dates[valid.start]),
            valid_end: fold.valid.as_ref().map(|valid| dates[valid.end - 1]),
            pred_start,
            pred_end,
            train_samples,
            valid_samples,
            pred_samples,
            seeds,
        });
    }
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
    let eval =
        ctx.evaluate_signal_matrix(&oos_signals, &spec_hash, inference_warmup, eval_config)?;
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

struct LabeledGrid<'a> {
    grid: &'a FeatureGrid,
    labels: &'a [f32],
    feature_start: usize,
    securities: usize,
}

impl LabeledGrid<'_> {
    fn label_row(&self, day: usize) -> &[f32] {
        &self.labels[day * self.securities..(day + 1) * self.securities]
    }

    fn usable_days(&self, range: Range<usize>, loss: GruLoss) -> (Vec<usize>, usize) {
        let min_samples = if loss == GruLoss::IcLoss { 10 } else { 1 };
        let mut samples = 0;
        let days = range
            .filter(|&day| {
                let labels = self.label_row(day);
                let count = self
                    .grid
                    .sequence_members(self.feature_start + day)
                    .filter(|&col| labels[col].is_finite())
                    .count();
                if count < min_samples {
                    return false;
                }
                samples += count;
                true
            })
            .collect();
        (days, samples)
    }

    fn tensors(
        &self,
        day: usize,
        model: &GruModel,
        device: &Device,
    ) -> Result<(Tensor, Tensor), GruError> {
        let labels = self.label_row(day);
        let batch = self
            .grid
            .window_filter(self.feature_start + day, |col| labels[col].is_finite());
        let targets: Vec<_> = batch.securities.iter().map(|&col| labels[col]).collect();
        let rows = targets.len();
        Ok((
            model.input(&batch)?,
            Tensor::from_vec(targets, rows, device)?,
        ))
    }
}

#[allow(clippy::too_many_arguments)]
fn fit_seed(
    model: &GruModel,
    data: &LabeledGrid<'_>,
    train_days: &[usize],
    valid_days: &[usize],
    config: &GruHyperParams,
    seed: u64,
    device: &Device,
    stop: &AtomicBool,
    emitter: &mut ProgressEmitter<'_>,
    fold_index: usize,
    folds_total: usize,
    seed_index: usize,
    seeds_total: usize,
    completed_fold_seeds: usize,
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
    let mut days = train_days.to_vec();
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
    for epoch in 1..=config.epochs {
        days.shuffle(&mut rng);
        for (batch_idx, days) in days.chunks(config.days_per_batch).enumerate() {
            check_stop(stop)?;
            let losses = days
                .iter()
                .map(|&day| {
                    let (input, target) = data.tensors(day, model, device)?;
                    section_loss(
                        &model.forward(&input, Some(&mut rng))?,
                        &target,
                        config.loss,
                    )
                })
                .collect::<Result<Vec<_>, _>>()?;
            let loss = Tensor::stack(&losses, 0)?.mean_all()?;
            scalar_loss(&loss)?;
            let mut gradients = loss.backward()?;
            clip_gradients(&vars, &mut gradients, config.grad_clip)?;
            optimizer.step(&gradients)?;
            let sub =
                ((epoch - 1) as f64 + (batch_idx + 1) as f64 / total_batches as f64) / epochs_denom;
            emitter.emit(
                GruTrainProgress {
                    phase: GruTrainPhase::Training,
                    fold_index,
                    folds_total,
                    seed_index,
                    seeds_total,
                    seed,
                    epoch,
                    epochs_total: config.epochs,
                    completed_fold_seeds,
                    total_fold_seeds,
                    fraction: (completed_fold_seeds as f64 + sub) / fs_denom,
                },
                false,
            );
        }
        summary.epochs_run = epoch;
        let epoch_sub = epoch as f64 / epochs_denom;
        emitter.emit(
            GruTrainProgress {
                phase: GruTrainPhase::Training,
                fold_index,
                folds_total,
                seed_index,
                seeds_total,
                seed,
                epoch,
                epochs_total: config.epochs,
                completed_fold_seeds,
                total_fold_seeds,
                fraction: (completed_fold_seeds as f64 + epoch_sub) / fs_denom,
            },
            false,
        );
        if valid_days.is_empty() {
            continue;
        }
        let mut validation_loss = 0.0;
        for &day in valid_days {
            check_stop(stop)?;
            let (input, target) = data.tensors(day, model, device)?;
            let loss = section_loss(&model.forward(&input, None)?, &target, config.loss)?;
            validation_loss += scalar_loss(&loss)?;
        }
        validation_loss /= valid_days.len() as f64;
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
    })
}

fn predict_section(
    models: &[GruModel],
    batch: &SequenceBatch,
    scores: &mut [f64],
) -> Result<usize, GruError> {
    for &col in &batch.securities {
        scores[col] = 0.0;
    }
    for model in models {
        let mut section: Vec<_> = batch
            .securities
            .iter()
            .copied()
            .zip(model.predict(batch)?.into_iter().map(f64::from))
            .collect();
        if section.iter().any(|&(_, value)| !value.is_finite()) {
            return Err(GruError::Data("non-finite GRU prediction".into()));
        }
        standardize(&mut section);
        for (col, score) in section {
            scores[col] += score / models.len() as f64;
        }
    }
    Ok(batch.securities.len())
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
    let extras = check_extras(extra_factors)?;
    config.validate(extras.len())?;
    let warmup = gru_inference_warmup(config, extras.iter().map(|e| e.warmup_days));
    let ctx = EvalContext::prepare(
        engine,
        eval_config,
        warmup,
        feature_fields(config.feature_set, &extras),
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
        fields: feature_fields(config.feature_set, &extras),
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
    let dates = &panel.dates[panel.eval_start_idx..];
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
                model.pred_start != first.pred_start || model.pred_end != first.pred_end
            })
        {
            return Err(GruError::Data(format!(
                "invalid model set for fold {index}"
            )));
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
        .and_then(|d| panel.dates.binary_search(d).ok())
        .unwrap_or(panel.eval_start_idx);
    let oos_feature_start = first_obs_idx
        .min(panel.eval_start_idx)
        .saturating_sub(config.seq_len.saturating_sub(1));
    let pool = view.sample_pool(config.walk_forward().sampling(), false)?;
    let grid = FeatureGrid::build_with_pool(
        panel,
        mask,
        extras,
        config,
        oos_feature_start,
        Some(threads),
        pool.as_ref(),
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
        let day = panel.dates.binary_search(&date).map_err(|_| {
            GruError::Data(format!("observation date {date} is absent from the panel"))
        })?;
        if date < ranges[0].0 {
            continue;
        }
        let index = select_fold_index(&ranges, date);
        grouped.entry(index).or_default().push((offset, day));
    }
    let active: Vec<(usize, Vec<(usize, usize)>)> = grouped.into_iter().collect();
    let total_active = active.len();
    if matches!(device, Device::Cpu) && threads > 1 && total_active > 1 {
        let next = std::sync::atomic::AtomicUsize::new(0);
        let next_ref = &next;
        let active_ref = &active;
        let folds_ref = &folds;
        let grid_ref = &grid;
        let workers = threads.min(total_active);
        let (tx, rx) = std::sync::mpsc::channel::<()>();
        type FoldRows = Vec<(usize, Vec<f64>)>;
        let results: Vec<Result<FoldRows, GruError>> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..workers)
                .map(|_| {
                    let tx = tx.clone();
                    scope.spawn(move || {
                        let mut out = Vec::new();
                        loop {
                            if stop.load(Ordering::Acquire) {
                                return Err(GruError::Cancelled);
                            }
                            let idx = next_ref.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            let Some((fold_idx, day_entries)) = active_ref.get(idx) else {
                                break;
                            };
                            let models = folds_ref[*fold_idx]
                                .1
                                .iter()
                                .map(|model| {
                                    GruModel::from_bytes(
                                        grid_ref.feature_count(),
                                        &config.gru,
                                        &model.safetensors_bytes,
                                        &Device::Cpu,
                                    )
                                })
                                .collect::<Result<Vec<_>, _>>()?;
                            for &(offset, day) in day_entries {
                                check_stop(stop)?;
                                let mut row = vec![f64::NAN; n];
                                predict_section(&models, &grid_ref.sequence_window(day), &mut row)?;
                                out.push((offset, row));
                            }
                            let _ = tx.send(());
                        }
                        Ok(out)
                    })
                })
                .collect();
            drop(tx);
            let mut done = 0usize;
            while rx.recv().is_ok() {
                done += 1;
                if let Some(cb) = &mut on_progress {
                    cb(done, total_active);
                }
            }
            handles
                .into_iter()
                .map(|h| h.join().expect("GRU fold inference worker"))
                .collect()
        });
        for res in results {
            match res {
                Ok(rows) => {
                    for (offset, row) in rows {
                        signals[offset * n..(offset + 1) * n].copy_from_slice(&row);
                    }
                }
                Err(err) => {
                    return if stop.load(Ordering::Acquire) {
                        Err(GruError::Cancelled)
                    } else {
                        Err(err)
                    };
                }
            }
        }
    } else {
        for (done, (fold_idx, day_entries)) in active.into_iter().enumerate() {
            check_stop(stop)?;
            let models = folds[fold_idx]
                .1
                .iter()
                .map(|model| {
                    GruModel::from_bytes(
                        grid.feature_count(),
                        &config.gru,
                        &model.safetensors_bytes,
                        &device,
                    )
                })
                .collect::<Result<Vec<_>, _>>()?;
            for (offset, day) in day_entries {
                check_stop(stop)?;
                predict_section(
                    &models,
                    &grid.sequence_window(day),
                    &mut signals[offset * n..(offset + 1) * n],
                )?;
            }
            if let Some(cb) = &mut on_progress {
                cb(done + 1, total_active);
            }
        }
    }
    Ok(signals)
}
fn forward_labels(
    members: &[bool],
    n: usize,
    prices: &[f64],
    horizon: usize,
    mode: LabelMode,
    eligible: Option<&[bool]>,
    within: bool,
) -> Vec<f32> {
    let mut labels = vec![f32::NAN; members.len()];
    if n == 0 {
        return labels;
    }
    let mut section = Vec::with_capacity(n);
    for row in 0..(prices.len() / n).saturating_sub(1 + horizon) {
        section.clear();
        for col in 0..n {
            let cell = row * n + col;
            if members[cell] {
                let start = prices[(row + 1) * n + col];
                let end = prices[(row + 1 + horizon) * n + col];
                if start.is_finite() && start > 0.0 && end.is_finite() && end > 0.0 {
                    let ret = end / start - 1.0;
                    if ret.is_finite() {
                        section.push((cell, ret));
                    }
                }
            }
        }
        if let Some(eligible) = eligible {
            if within {
                section.retain(|&(k, _)| eligible[k]);
            }
            if section
                .iter()
                .filter(|&&(k, _)| eligible[k])
                .take(50)
                .count()
                < 50
            {
                continue;
            }
        }
        match mode {
            LabelMode::ExcessReturn if !section.is_empty() => {
                let n = section.len() as f64;
                let mean = section.iter().map(|&(_, ret)| ret / n).sum::<f64>();
                for (_, ret) in &mut section {
                    *ret -= mean;
                }
            }
            LabelMode::CsRank if section.len() >= 2 => qsuite_combine::rank(&mut section),
            _ => continue,
        }
        for &(cell, value) in &section {
            if eligible.is_none_or(|e| e[cell]) {
                labels[cell] = value as f32;
            }
        }
    }
    labels
}
