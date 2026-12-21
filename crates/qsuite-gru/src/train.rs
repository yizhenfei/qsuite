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
    FeaturePreprocess, GruError, GruFoldSummary, GruHyperParams, GruLoss, GruModel, GruModelEntry,
    GruSeedSummary, GruTrainConfig, LabelMode, SequenceBatch, TsGruFoldSummary, TsGruModelEntry,
    features::{RollingFeatureWindow, feature_fields},
    model::clip_gradients,
    required_warmup_days, resolve_device,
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
    let dates = &ctx.dates()[feature_start..];
    let spec_hash = config.spec_hash(
        &extras
            .iter()
            .map(|extra| extra.expr_hash.as_str())
            .collect::<Vec<_>>(),
        eval_config,
        *ctx.eval_dates()
            .last()
            .ok_or_else(|| GruError::Data("no evaluation dates".into()))?,
        panel.latest_trade_date(),
        ctx.0.manifest_id.as_str(),
    )?;
    let device = resolve_device(config.gru.device)?;
    let pool = ctx.sample_pool(config.walk_forward().sampling(), true)?;
    let mut train_window =
        RollingFeatureWindow::new(panel, ctx.mask(), extras, config, 0, pool.as_ref())?;
    let inference_warmup = gru_inference_warmup(config, extras.iter().map(|e| e.warmup_days));
    let first_obs_idx = ctx
        .obs_dates()
        .first()
        .and_then(|d| panel.cn_a_dates().binary_search(d).ok())
        .unwrap_or(oos_start);
    let oos_feature_start = first_obs_idx
        .min(oos_start)
        .saturating_sub(config.seq_len.saturating_sub(1));
    let needs_oos_window = oos_feature_start > 0 && train_window.any_depends_on_start();
    let mut oos_window = needs_oos_window
        .then(|| {
            RollingFeatureWindow::new(
                panel,
                ctx.mask(),
                extras,
                config,
                oos_feature_start,
                pool.as_ref(),
            )
        })
        .transpose()?;

    let filtered = pool.is_some();
    let label_rows = panel.rows() - feature_start;
    let mut members = vec![false; label_rows * n];
    for row in 0..label_rows {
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
    let mut labels_built_until = 0usize;
    let mut label_section = Vec::with_capacity(n);
    let max_label_row = (ctx.price_history.len() / n).saturating_sub(1 + config.label_horizon);
    let mut eligible_buf = if filtered { vec![false; n] } else { Vec::new() };
    let mut oos_signals = vec![f64::NAN; ctx.obs_dates().len() * n];
    let mut oos_predicted_cells = 0;
    let mut folds = Vec::new();
    let mut fold_models = Vec::new();
    let common = config.walk_forward();
    let schedule: Vec<_> = schedule(history..history + ctx.obs_dates().len(), &common).collect();
    let folds_total = schedule.len();
    let seeds_total = config.gru.seeds.len();
    let total_fold_seeds = folds_total.saturating_mul(seeds_total);
    let mut completed_fold_seeds = 0usize;
    let denom = total_fold_seeds.max(1) as f64;
    let seq_lookback = config.seq_len.saturating_sub(1);
    let feature_count = train_window.feature_count();
    for (fold_index, fold) in schedule.iter().enumerate() {
        let train_end_rel = fold.valid.as_ref().map_or(fold.train.end, |v| v.end);
        let train_req_end = feature_start + train_end_rel;
        let pred_req_end = feature_start + fold.pred.end;
        let window_end = if needs_oos_window {
            train_req_end
        } else {
            train_req_end.max(pred_req_end)
        };
        train_window.advance_to(window_end, 1, stop)?;
        if train_end_rel > labels_built_until {
            let new_until = train_end_rel.min(label_rows);
            for row in labels_built_until..new_until {
                if row >= max_label_row {
                    break;
                }
                let day = feature_start + row;
                let has_eligible = if let Some(pool) = &pool {
                    eligible_buf.fill(false);
                    for col in train_window.sequence_members(day) {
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
                    config.rank_within_filtered.unwrap_or(true),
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
        let labeled = LabeledGrid {
            grid: &train_window,
            labels: &labels,
            feature_start,
            securities: n,
        };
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
            let model = GruModel::new(feature_count, &config.gru, seed, &device)?;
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
        let pred_grid = if let Some(oos) = oos_window.as_mut() {
            oos.advance_to(pred_req_end, 1, stop)?;
            &*oos
        } else {
            &train_window
        };
        for day in fold.pred.clone() {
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
        if let Some(next_fold) = schedule.get(fold_index + 1) {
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
    grid: &'a RollingFeatureWindow<'a>,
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

    for (fold_index, fold) in scheduled.into_iter().enumerate() {
        check_stop(stop)?;
        let train_chunks = chunk_ranges(fold.train.clone());
        let valid_chunks = fold.valid.clone().map(chunk_ranges).unwrap_or_default();
        if train_chunks.is_empty() {
            return Err(GruError::Data(format!(
                "crypto fold {fold_index} has fewer than 2 training bars"
            )));
        }
        let mut models = Vec::with_capacity(config.gru.seeds.len());
        let mut seeds = Vec::with_capacity(config.gru.seeds.len());
        let pred_start_ms = view.panel.bar_times[fold.pred.start].as_millis();
        let pred_end_ms = view.panel.bar_times[fold.pred.end - 1].as_millis();

        for &seed in &config.gru.seeds {
            check_stop(stop)?;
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
                    check_stop(stop)?;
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
                let mut val_sum = 0.0;
                let mut val_cnt = 0_usize;
                for col in 0..cols {
                    for range in &valid_chunks {
                        check_stop(stop)?;
                        let input = grid.trajectory_tensor(col, range.clone(), &device)?;
                        let logits = model.forward_trajectory(&input, None)?;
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
            fold_models.push(TsGruModelEntry {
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
        let mut pred_samples = 0_usize;
        for col in 0..cols {
            let input = grid.trajectory_tensor(col, fold.pred.clone(), &device)?;
            let mut acc = vec![0.0_f64; fold.pred.len()];
            for model in &models {
                let logits = model.forward_trajectory(&input, None)?;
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
                    oos_raw[k] = a * inv;
                    pred_samples += 1;
                }
            }
        }
        oos_predicted_cells += pred_samples;
        folds.push(TsGruFoldSummary {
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
        });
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
        .and_then(|d| panel.cn_a_dates().binary_search(d).ok())
        .unwrap_or(panel.eval_start_idx);
    let oos_feature_start = first_obs_idx
        .min(panel.eval_start_idx)
        .saturating_sub(config.seq_len.saturating_sub(1));
    let pool = view.sample_pool(config.walk_forward().sampling(), false)?;
    let mut window = RollingFeatureWindow::new(
        panel,
        mask,
        extras,
        config,
        oos_feature_start,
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
    let total_active = active.len();
    let seq_lookback = config.seq_len.saturating_sub(1);
    let feature_count = window.feature_count();
    for (done, (fold_idx, day_entries)) in active.iter().enumerate() {
        check_stop(stop)?;
        let max_day = day_entries.iter().map(|&(_, d)| d).max().unwrap_or(0);
        window.advance_to(max_day + 1, threads, stop)?;
        let models = folds[*fold_idx]
            .1
            .iter()
            .map(|model| {
                GruModel::from_bytes(
                    feature_count,
                    &config.gru,
                    &model.safetensors_bytes,
                    &device,
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        if matches!(device, Device::Cpu) && threads > 1 && day_entries.len() > 1 {
            let next = std::sync::atomic::AtomicUsize::new(0);
            let next_ref = &next;
            let entries_ref = day_entries.as_slice();
            let models_ref = &models;
            let window_ref = &window;
            let workers = threads.min(day_entries.len());
            type DayPreds = Vec<(usize, Vec<f64>)>;
            let results: Vec<Result<DayPreds, GruError>> = std::thread::scope(|scope| {
                let handles: Vec<_> = (0..workers)
                    .map(|_| {
                        scope.spawn(move || {
                            let mut out = Vec::new();
                            loop {
                                check_stop(stop)?;
                                let idx = next_ref.fetch_add(1, Ordering::Relaxed);
                                let Some(&(offset, day)) = entries_ref.get(idx) else {
                                    break;
                                };
                                let mut row = vec![f64::NAN; n];
                                predict_section(
                                    models_ref,
                                    &window_ref.sequence_window(day),
                                    &mut row,
                                )?;
                                out.push((offset, row));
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
            for &(offset, day) in day_entries {
                check_stop(stop)?;
                predict_section(
                    &models,
                    &window.sequence_window(day),
                    &mut signals[offset * n..(offset + 1) * n],
                )?;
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
