#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]

mod window;
#[cfg(test)]
use crate::FeaturePreprocess;
use std::sync::atomic::{AtomicBool, Ordering};
use std::{collections::BTreeMap, ops::Range, path::Path};
use window::{Features, Samples, TrainingWindow};

use qsuite_core::{SecurityId, TradeDate};
use qsuite_data_engine::{DataEngine, DataRequest, DataView};
use qsuite_eval::{EvalConfig, EvalConfigExt, EvalContext, NeutralizeMode, UniverseSpec};
use qsuite_factor::{BuiltinField, CheckedFactor, FieldSet};
use qsuite_factor::{FactorSpec, check_factor, evaluate_on_panel_from};
use qsuite_lgbm::{Booster, ImportanceType, LgbmLibrary};
use sha2::{Digest, Sha256};

use crate::{
    CombineConfig, CombineError, CombineFactorMeta, CombineInputFactor, CombineReport,
    FeatureImportanceRow, FoldModelSnapshot, FoldSummary, LabelMode, WindowMode, preprocess,
};

#[derive(Debug, Clone)]
pub struct CombineFoldProgress {
    pub done_folds: usize,
    pub total_folds: usize,
    pub fold: FoldSummary,
}

#[derive(Debug, Clone)]
pub struct CombineProgressEvent {
    pub done_folds: usize,
    pub total_folds: usize,
    pub line: String,
}

pub struct Fold {
    pub train: Range<usize>,
    pub valid: Option<Range<usize>>,
    pub pred: Range<usize>,
}

pub fn combine_fields(checked: &[CheckedFactor]) -> FieldSet {
    let mut fields = FieldSet::from_batch(checked);
    fields.insert(BuiltinField::AdjVolume);
    fields
}

pub fn schedule(oos: Range<usize>, config: &CombineConfig) -> impl Iterator<Item = Fold> {
    let gap = config.resolved_embargo();
    (oos.clone())
        .step_by(config.retrain_every)
        .map(move |start| {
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
}

const IN_MEMORY_GRID_LIMIT_BYTES: usize = 512 * 1024 * 1024;

fn check_stop(stopped: &impl Fn() -> bool) -> Result<(), CombineError> {
    if stopped() {
        Err(CombineError::Cancelled)
    } else {
        Ok(())
    }
}

fn finite_f32(value: f64) -> f32 {
    let value = value as f32;
    if value.is_finite() { value } else { f32::NAN }
}

#[expect(clippy::too_many_arguments)]
pub fn fill_forward_label_row(
    candidates: impl IntoIterator<Item = (usize, usize)>,
    n: usize,
    prices: &[f64],
    row: usize,
    horizon: usize,
    mode: LabelMode,
    eligible: Option<&dyn Fn(usize) -> bool>,
    rank_within_filtered: bool,
    section: &mut Vec<(usize, f64)>,
    out: &mut [f32],
) {
    section.clear();
    for (out_idx, col) in candidates {
        let start = prices[(row + 1) * n + col];
        let end = prices[(row + 1 + horizon) * n + col];
        if start.is_finite() && start > 0.0 && end.is_finite() && end > 0.0 {
            let ret = end / start - 1.0;
            if ret.is_finite() {
                section.push((out_idx, ret));
            }
        }
    }
    if let Some(check) = eligible {
        if rank_within_filtered {
            section.retain(|&(out_idx, _)| check(out_idx));
        }
        if section
            .iter()
            .filter(|&&(out_idx, _)| check(out_idx))
            .take(50)
            .count()
            < 50
        {
            return;
        }
    }
    match mode {
        LabelMode::ExcessReturn if !section.is_empty() => {
            let count = section.len() as f64;
            let mean = section.iter().map(|&(_, ret)| ret / count).sum::<f64>();
            for (_, ret) in &mut *section {
                *ret -= mean;
            }
        }
        LabelMode::CsRank if section.len() >= 2 => preprocess::rank(section),
        _ => return,
    }
    for &(out_idx, value) in section.iter() {
        if eligible.is_none_or(|check| check(out_idx)) {
            out[out_idx] = finite_f32(value);
        }
    }
}

fn forward_labels(
    grid: &Samples,
    prices: &[f64],
    horizon: usize,
    mode: LabelMode,
    pool: Option<&qsuite_data_engine::SamplePool>,
    origin: usize,
) -> Vec<f32> {
    let n = grid.securities;
    let mut labels = vec![f32::NAN; grid.sample_cells.len()];
    let mut section = Vec::with_capacity(n);
    let rank_within = pool.is_some_and(|p| p.policy.rank_within_filtered);
    for row in 0..grid.rows.saturating_sub(1 + horizon) {
        let eligible_fn =
            |sample: usize| pool.is_none_or(|p| p.label(origin * n + grid.sample_cells[sample]));
        let candidates = grid
            .samples(row..row + 1)
            .map(|sample| (sample, grid.sample_cells[sample] % n));
        fill_forward_label_row(
            candidates,
            n,
            prices,
            row,
            horizon,
            mode,
            pool.map(|_| &eligible_fn as &dyn Fn(usize) -> bool),
            rank_within,
            &mut section,
            &mut labels,
        );
    }
    labels
}

fn combo_hash(
    factors: &[CombineFactorMeta],
    combine_config: &CombineConfig,
    eval_config: &EvalConfig,
    ctx: &EvalContext,
) -> Result<String, CombineError> {
    let hashes: Vec<_> = factors.iter().map(|factor| &factor.expr_hash).collect();
    let eval_details = (
        ctx.eval_dates()[0].to_string(),
        ctx.eval_dates().last().map(TradeDate::to_string),
        ctx.panel().latest_trade_date.to_string(),
        &eval_config.universe,
        eval_config.resolved_benchmark().to_string(),
        eval_config.min_list_days,
        eval_config
            .neutralize
            .unwrap_or_else(|| NeutralizeMode::default_for(&eval_config.universe)),
        eval_config.exec_price,
        eval_config.truncation.abs().to_bits(),
        eval_config.decay,
        eval_config.booksize.to_bits(),
        eval_config.ic_horizon,
        eval_config.quantiles,
    );
    let bytes = serde_json::to_vec(&(
        "combine_v3",
        ctx.0.manifest_id.as_str(),
        hashes,
        combine_config,
        eval_details,
    ))
    .map_err(|err| CombineError::Data(format!("cannot fingerprint combination: {err}")))?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

fn normalize_importance(rows: &mut [FeatureImportanceRow], fold_count: usize) {
    let n = fold_count as f64;
    let total_gain = rows.iter().map(|row| row.gain).sum::<f64>();
    let total_split = rows.iter().map(|row| row.split).sum::<f64>();
    for row in rows.iter_mut() {
        if total_gain > 0.0 {
            row.gain_share = row.gain / total_gain;
        }
        if total_split > 0.0 {
            row.split_share = row.split / total_split;
        }
        row.total_folds = fold_count;
        row.gain /= n;
        row.split /= n;
    }
    rows.sort_by(|a, b| b.gain.total_cmp(&a.gain));
}

pub fn run_combine(
    store: &mut DataEngine,
    inputs: &[CombineInputFactor],
    eval_config: &EvalConfig,
    combine_config: &CombineConfig,
) -> Result<CombineReport, CombineError> {
    run_combine_with_library(store, inputs, eval_config, combine_config, None)
}

pub fn run_combine_with_library(
    store: &mut DataEngine,
    inputs: &[CombineInputFactor],
    eval_config: &EvalConfig,
    combine_config: &CombineConfig,
    library_path: Option<&Path>,
) -> Result<CombineReport, CombineError> {
    run_combine_with_hooks(
        store,
        inputs,
        eval_config,
        combine_config,
        library_path,
        None,
        None,
    )
}

pub fn run_combine_with_hooks(
    store: &mut DataEngine,
    inputs: &[CombineInputFactor],
    eval_config: &EvalConfig,
    combine_config: &CombineConfig,
    library_path: Option<&Path>,
    stop: Option<&AtomicBool>,
    on_fold: Option<&mut dyn FnMut(CombineFoldProgress)>,
) -> Result<CombineReport, CombineError> {
    run_combine_with_runtime(
        store,
        inputs,
        eval_config,
        combine_config,
        library_path,
        None,
        || stop.is_some_and(|s| s.load(Ordering::Acquire)),
        on_fold,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn run_combine_with_runtime(
    store: &mut DataEngine,
    inputs: &[CombineInputFactor],
    eval_config: &EvalConfig,
    combine_config: &CombineConfig,
    library_path: Option<&Path>,
    compute_threads: Option<usize>,
    stopped: impl Fn() -> bool + Sync,
    on_fold: Option<&mut dyn FnMut(CombineFoldProgress)>,
) -> Result<CombineReport, CombineError> {
    run_inner(
        store,
        inputs,
        eval_config,
        combine_config,
        library_path,
        || Ok((compute_threads, ())),
        stopped,
        on_fold,
        None,
        IN_MEMORY_GRID_LIMIT_BYTES,
        None,
    )
    .map(|(_, report, _)| report)
}
#[allow(clippy::too_many_arguments)]
pub fn run_combine_with_progress(
    store: &mut DataEngine,
    inputs: &[CombineInputFactor],
    eval_config: &EvalConfig,
    combine_config: &CombineConfig,
    library_path: Option<&Path>,
    compute_threads: Option<usize>,
    stopped: impl Fn() -> bool + Sync,
    on_progress: Option<&mut dyn FnMut(CombineProgressEvent)>,
) -> Result<(String, CombineReport), CombineError> {
    run_combine_with_lease(
        store,
        inputs,
        eval_config,
        combine_config,
        library_path,
        || Ok((compute_threads, ())),
        stopped,
        on_progress,
    )
}

pub use window::{
    ScratchAdmission, ScratchLease, ScratchVolumeStats, combine_scratch_required_bytes,
    default_scratch_dir, estimate_combine_window_bytes, probe_scratch_volume,
    scratch_reserve_bytes,
};

#[allow(clippy::too_many_arguments)]
pub fn run_combine_with_lease<L>(
    store: &mut DataEngine,
    inputs: &[CombineInputFactor],
    eval_config: &EvalConfig,
    combine_config: &CombineConfig,
    library_path: Option<&Path>,
    acquire: impl FnOnce() -> Result<(Option<usize>, L), CombineError>,
    stopped: impl Fn() -> bool + Sync,
    on_progress: Option<&mut dyn FnMut(CombineProgressEvent)>,
) -> Result<(String, CombineReport), CombineError> {
    run_combine_with_lease_and_scratch(
        store,
        inputs,
        eval_config,
        combine_config,
        library_path,
        acquire,
        stopped,
        on_progress,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn run_combine_with_lease_and_scratch<L>(
    store: &mut DataEngine,
    inputs: &[CombineInputFactor],
    eval_config: &EvalConfig,
    combine_config: &CombineConfig,
    library_path: Option<&Path>,
    acquire: impl FnOnce() -> Result<(Option<usize>, L), CombineError>,
    stopped: impl Fn() -> bool + Sync,
    on_progress: Option<&mut dyn FnMut(CombineProgressEvent)>,
    scratch: Option<&dyn ScratchAdmission>,
) -> Result<(String, CombineReport), CombineError> {
    run_inner(
        store,
        inputs,
        eval_config,
        combine_config,
        library_path,
        acquire,
        stopped,
        None,
        on_progress,
        IN_MEMORY_GRID_LIMIT_BYTES,
        scratch,
    )
    .map(|(scope, report, _)| (scope, report))
}
#[allow(clippy::too_many_arguments)]
fn run_inner<L>(
    store: &mut DataEngine,
    inputs: &[CombineInputFactor],
    eval_config: &EvalConfig,
    combine_config: &CombineConfig,
    library_path: Option<&Path>,
    acquire: impl FnOnce() -> Result<(Option<usize>, L), CombineError>,
    stopped: impl Fn() -> bool + Sync,
    mut on_fold: Option<&mut dyn FnMut(CombineFoldProgress)>,
    mut on_progress: Option<&mut dyn FnMut(CombineProgressEvent)>,
    max_in_memory_bytes: usize,
    scratch: Option<&dyn ScratchAdmission>,
) -> Result<(String, CombineReport, Vec<f64>), CombineError> {
    let check_stop = || check_stop(&stopped);
    check_stop()?;
    combine_config.validate()?;
    if inputs.len() < 2 {
        return Err(CombineError::InvalidConfig(
            "at least two input factors are required".into(),
        ));
    }
    let checked = inputs
        .iter()
        .map(|input| check_factor(&input.spec))
        .collect::<Result<Vec<_>, _>>()?;
    let max_factor_warmup = checked
        .iter()
        .map(|factor| factor.warmup_days)
        .max()
        .unwrap_or(0);
    let history_days = combine_config.required_history_days();
    let total_warmup = max_factor_warmup.checked_add(history_days).ok_or_else(|| {
        CombineError::InvalidConfig("total warmup exceeds the supported range".into())
    })?;
    let mut request = eval_config.data_request(total_warmup, combine_fields(&checked))?;
    request
        .sim_context
        .as_mut()
        .expect("evaluation request")
        .history_days = Some(history_days);
    let ctx = EvalContext(store.prepare(&request)?);
    check_stop()?;
    let (compute_threads, _lease) = acquire()?;
    let mut params = combine_config.lgbm.clone();
    let threads = compute_threads
        .unwrap_or_else(qsuite_eval::default_compute_threads)
        .max(1);
    if params.num_threads == 0 || params.num_threads as usize > threads {
        params.num_threads = i32::try_from(threads)
            .map_err(|_| CombineError::InvalidConfig("thread count too large".into()))?;
    }
    let panel = ctx.panel();
    if panel.eval_start_idx < total_warmup {
        return Err(CombineError::InsufficientHistory {
            required: total_warmup,
            available: panel.eval_start_idx,
        });
    }
    let feature_start_idx = panel.eval_start_idx - history_days;
    let dates = &panel.dates[feature_start_idx..];
    let n = panel.securities.len();
    if n == 0 {
        return Err(CombineError::Data("market panel has no securities".into()));
    }

    let oos_start = history_days;
    let oos_end = oos_start + ctx.obs_dates().len();
    let scheduled: Vec<_> = schedule(oos_start..oos_end, combine_config).collect();
    let total_folds = scheduled.len();
    check_stop()?;
    if let Some(callback) = &mut on_progress {
        callback(CombineProgressEvent {
            done_folds: 0,
            total_folds,
            line: format!(
                "行情面板就绪（{n} 只证券 × {} 评估日，共 {total_folds} 折），正在使用 {threads} 线程并行计算 {} 项入模特征...\n",
                ctx.obs_dates().len(),
                inputs.len()
            ),
        });
        check_stop()?;
    }
    let pool = ctx.sample_pool(combine_config.sampling(), true)?;
    let mut features = Features::new(
        panel,
        ctx.mask(),
        feature_start_idx,
        &checked,
        combine_config.preprocess,
        threads,
        pool.as_ref(),
    )?;
    let mut factors = Vec::with_capacity(inputs.len());
    let mut feature_importance = Vec::with_capacity(inputs.len());
    for (input, checked) in inputs.iter().zip(checked) {
        factors.push(CombineFactorMeta {
            id: input.id,
            name: input.name.clone(),
            expr_hash: checked.expr_hash.clone(),
            warmup_days: checked.warmup_days,
        });
        feature_importance.push(FeatureImportanceRow {
            factor_id: input.id,
            name: input.name.clone(),
            expr_hash: checked.expr_hash,
            gain: 0.0,
            gain_share: 0.0,
            split: 0.0,
            split_share: 0.0,
            active_folds: 0,
            total_folds: 0,
        });
    }

    let labels = forward_labels(
        &features.layout,
        &ctx.price_history,
        combine_config.label_horizon,
        combine_config.label_mode,
        pool.as_ref(),
        feature_start_idx,
    );
    let usable: Vec<_> = if pool.is_some() {
        (0..features.layout.rows)
            .map(|day| {
                labels[features.layout.samples(day..day + 1)]
                    .iter()
                    .filter(|v| v.is_finite())
                    .count()
            })
            .collect()
    } else {
        Vec::new()
    };
    check_stop()?;
    let mut window = TrainingWindow::new_with_admission(
        &features.layout,
        &labels,
        &scheduled,
        inputs.len(),
        max_in_memory_bytes,
        scratch,
    )?;
    drop(labels);
    if window.on_disk()
        && let Some(callback) = &mut on_progress
    {
        callback(CombineProgressEvent {
            done_folds: 0,
            total_folds,
            line: format!(
                "正在填充训练临时文件，窗口上限 planned_bytes={}\n",
                window.bytes()
            ),
        });
        check_stop()?;
    }
    while features.next < oos_start {
        features.advance(oos_start, Some(&mut window), &stopped)?;
    }
    check_stop()?;
    if let Some(callback) = &mut on_progress {
        let storage = if window.on_disk() {
            "临时文件"
        } else {
            "内存"
        };
        callback(CombineProgressEvent {
            done_folds: 0,
            total_folds,
            line: format!(
                "首折特征与远期标签就绪，开始 LightGBM 滚动训练（共 {total_folds} 折，{storage}窗口上限 {} MiB，{} 项特征需要独立的样本外计算）...\n",
                window.bytes().div_ceil(1024 * 1024),
                features.extra_columns()
            ),
        });
        check_stop()?;
    }
    let oos_offset = oos_start * n;
    let mut oos_signal = vec![f64::NAN; ctx.obs_dates().len() * n];
    let mut folds = Vec::new();
    let mut fold_models = Vec::new();
    let library = LgbmLibrary::load(library_path)?;

    for (fold_index, fold) in scheduled.into_iter().enumerate() {
        check_stop()?;
        let (train_x, train_y) =
            window.dataset(fold.train.clone(), fold_index, "training", &stopped)?;
        let train_samples = train_y.len();
        let mut valid_samples = 0;
        let feature_count = inputs.len();
        let (booster, summary) = Booster::train_owned_with_cancellation(
            &library,
            train_x,
            train_y,
            || {
                let valid = fold
                    .valid
                    .as_ref()
                    .map(|rows| window.dataset(rows.clone(), fold_index, "validation", &stopped))
                    .transpose()?;
                valid_samples = valid.as_ref().map_or(0, |(_, y)| y.len());
                Ok(valid)
            },
            feature_count,
            &params,
            &stopped,
        )
        .map_err(|error| match error {
            CombineError::Lgbm(qsuite_lgbm::LgbmError::Cancelled) => CombineError::Cancelled,
            other => other,
        })?;
        let gain = booster.feature_importance(summary.best_iteration, ImportanceType::Gain)?;
        let split = booster.feature_importance(summary.best_iteration, ImportanceType::Split)?;
        for ((row, gain), split) in feature_importance.iter_mut().zip(gain).zip(split) {
            row.active_folds += usize::from(gain > 0.0);
            row.gain += gain;
            row.split += split;
        }
        let model_str = booster.save_model_to_string(summary.best_iteration)?;
        drop(booster);
        let (archived, _) = Booster::load_from_string(&library, &model_str)?;
        let mut pred_samples_len = 0;
        while features.next < fold.pred.end {
            let block = features.advance(fold.pred.end, Some(&mut window), &stopped)?;
            let samples = block.samples.clone();
            let predictions = archived.predict_row_major_f32_with_threads(
                &block.matrix(samples.clone()),
                samples.len(),
                feature_count,
                summary.best_iteration,
                Some(threads),
            )?;
            check_stop()?;
            for (&cell, prediction) in features.layout.sample_cells[samples]
                .iter()
                .zip(predictions)
            {
                if pool
                    .as_ref()
                    .is_none_or(|p| p.predicts(cell + feature_start_idx * n))
                {
                    oos_signal[cell - oos_offset] = prediction;
                    pred_samples_len += 1;
                }
            }
        }
        drop(archived);
        let pred_start = dates[fold.pred.start];
        let pred_end = dates[fold.pred.end - 1];
        fold_models.push(FoldModelSnapshot {
            fold_index,
            pred_start,
            pred_end,
            best_iteration: summary.best_iteration,
            model_str,
        });
        let fold_summary = FoldSummary {
            fold_index,
            train_start: dates[fold.train.start],
            train_end: dates[fold.train.end - 1],
            valid_start: fold.valid.as_ref().map(|rows| dates[rows.start]),
            valid_end: fold.valid.as_ref().map(|rows| dates[rows.end - 1]),
            pred_start,
            pred_end,
            train_samples,
            valid_samples,
            pred_samples: pred_samples_len,
            pool: pool.as_ref().map(|p| {
                p.summary(
                    feature_start_idx,
                    fold.train.clone(),
                    fold.valid.clone(),
                    &usable,
                )
            }),
            iterations_run: summary.iterations_run,
            best_iteration: summary.best_iteration,
            best_valid_loss: summary.best_valid_loss,
        };
        if let Some(callback) = on_fold.as_mut() {
            callback(CombineFoldProgress {
                done_folds: fold_index + 1,
                total_folds,
                fold: fold_summary.clone(),
            });
        }
        if let Some(callback) = &mut on_progress {
            let done_folds = fold_index + 1;
            callback(CombineProgressEvent {
                done_folds,
                total_folds,
                line: format!(
                    "Fold {done_folds}/{total_folds}  {pred_start}..{pred_end}  best_iteration={}  train_samples={train_samples} valid_samples={valid_samples} {}\n",
                    summary.best_iteration,
                    fold_summary
                        .pool
                        .as_ref()
                        .map(|p| p.log())
                        .unwrap_or_default()
                ),
            });
        }
        check_stop()?;
        folds.push(fold_summary);
    }
    drop(window);
    drop(features);
    normalize_importance(&mut feature_importance, folds.len());
    let combo_hash = combo_hash(&factors, combine_config, eval_config, &ctx)?;
    check_stop()?;
    let eval =
        ctx.evaluate_signal_matrix(&oos_signal, &combo_hash, max_factor_warmup, eval_config)?;
    Ok((
        ctx.panel_cache_scope(eval_config),
        CombineReport {
            combo_hash,
            factors,
            combine_config: combine_config.clone(),
            eval,
            folds,
            fold_models,
            feature_importance,
            oos_predicted_cells: oos_signal
                .iter()
                .filter(|signal| signal.is_finite())
                .count(),
        },
        oos_signal,
    ))
}

pub fn select_fold_index(folds: &[(TradeDate, TradeDate)], obs_date: TradeDate) -> usize {
    let last = folds.len() - 1;
    if obs_date > folds[last].1 {
        return last;
    }
    let started = folds.partition_point(|&(start, _)| start <= obs_date);
    folds[..started]
        .iter()
        .rposition(|&(_, end)| obs_date <= end)
        .unwrap_or_else(|| started.saturating_sub(1))
}

fn check_cancelled(stop: &AtomicBool) -> Result<(), CombineError> {
    if stop.load(Ordering::Acquire) {
        Err(CombineError::Cancelled)
    } else {
        Ok(())
    }
}
type Signals = BTreeMap<TradeDate, Vec<(SecurityId, f64)>>;

#[allow(clippy::too_many_arguments)]
pub fn predict_combo_signals(
    store: &mut DataEngine,
    start: TradeDate,
    end: TradeDate,
    universe: &UniverseSpec,
    benchmark: Option<SecurityId>,
    min_list_days: i32,
    preprocess: impl Into<crate::Projection>,
    factor_specs: &[FactorSpec],
    fold_models: &[FoldModelSnapshot],
    library_path: Option<&Path>,
) -> Result<Signals, CombineError> {
    let stop = AtomicBool::new(false);
    predict_combo_signals_impl(
        store,
        start,
        end,
        universe,
        benchmark,
        min_list_days,
        preprocess,
        factor_specs,
        fold_models,
        library_path,
        None,
        &stop,
    )
}
#[allow(clippy::too_many_arguments)]
pub fn predict_combo_signals_cancellable(
    store: &mut DataEngine,
    start: TradeDate,
    end: TradeDate,
    universe: &UniverseSpec,
    benchmark: Option<SecurityId>,
    min_list_days: i32,
    preprocess: impl Into<crate::Projection>,
    factor_specs: &[FactorSpec],
    fold_models: &[FoldModelSnapshot],
    library_path: Option<&Path>,
    stop: &AtomicBool,
) -> Result<Signals, CombineError> {
    predict_combo_signals_impl(
        store,
        start,
        end,
        universe,
        benchmark,
        min_list_days,
        preprocess,
        factor_specs,
        fold_models,
        library_path,
        None,
        stop,
    )
}
#[expect(clippy::too_many_arguments)]
pub fn predict_combo_signals_with_threads(
    store: &mut DataEngine,
    start: TradeDate,
    end: TradeDate,
    universe: &UniverseSpec,
    benchmark: Option<SecurityId>,
    min_list_days: i32,
    preprocess: impl Into<crate::Projection>,
    input_specs: &[FactorSpec],
    fold_models: &[FoldModelSnapshot],
    library_path: Option<&Path>,
    compute_threads: Option<usize>,
    stop: &AtomicBool,
) -> Result<Signals, CombineError> {
    predict_combo_signals_impl(
        store,
        start,
        end,
        universe,
        benchmark,
        min_list_days,
        preprocess,
        input_specs,
        fold_models,
        library_path,
        compute_threads,
        stop,
    )
}
#[expect(clippy::too_many_arguments)]
fn predict_combo_signals_impl(
    store: &mut DataEngine,
    start: TradeDate,
    end: TradeDate,
    universe: &UniverseSpec,
    benchmark: Option<SecurityId>,
    min_list_days: i32,
    preprocess: impl Into<crate::Projection>,
    factor_specs: &[FactorSpec],
    fold_models: &[FoldModelSnapshot],
    library_path: Option<&Path>,
    compute_threads: Option<usize>,
    stop: &AtomicBool,
) -> Result<Signals, CombineError> {
    check_cancelled(stop)?;
    if factor_specs.len() < 2 {
        return Err(CombineError::InvalidConfig(
            "at least two input factors are required".into(),
        ));
    }
    if fold_models.is_empty() {
        return Err(CombineError::InvalidConfig(
            "at least one fold model is required".into(),
        ));
    }
    let checked = factor_specs
        .iter()
        .map(check_factor)
        .collect::<Result<Vec<_>, _>>()?;
    let warmup = checked
        .iter()
        .map(|factor| factor.warmup_days)
        .max()
        .unwrap_or(0);
    let view = store.prepare(&DataRequest {
        eval_start: start,
        eval_end: Some(end),
        warmup_days: warmup,
        universe: universe.clone(),
        benchmark,
        min_list_days,
        fields: combine_fields(&checked),
        sim_context: None,
    })?;
    predict_on_view_with_runtime(
        view,
        preprocess,
        &checked,
        fold_models,
        library_path,
        compute_threads,
        || stop.load(Ordering::Acquire),
    )
}
pub fn predict_on_view(
    view: &DataView,
    preprocess: impl Into<crate::Projection>,
    checked: &[CheckedFactor],
    fold_models: &[FoldModelSnapshot],
    library_path: Option<&Path>,
) -> Result<Signals, CombineError> {
    predict_on_view_with_runtime(
        view,
        preprocess,
        checked,
        fold_models,
        library_path,
        None,
        || false,
    )
}
pub fn predict_on_view_with_runtime(
    view: &DataView,
    preprocess: impl Into<crate::Projection>,
    checked: &[CheckedFactor],
    fold_models: &[FoldModelSnapshot],
    library_path: Option<&Path>,
    compute_threads: Option<usize>,
    stopped: impl Fn() -> bool + Sync,
) -> Result<Signals, CombineError> {
    predict_on_view_with_progress(
        view,
        preprocess,
        checked,
        fold_models,
        library_path,
        compute_threads,
        stopped,
        None,
    )
}
#[expect(clippy::too_many_arguments)]
pub fn predict_on_view_with_progress(
    view: &DataView,
    preprocess: impl Into<crate::Projection>,
    checked: &[CheckedFactor],
    fold_models: &[FoldModelSnapshot],
    library_path: Option<&Path>,
    compute_threads: Option<usize>,
    stopped: impl Fn() -> bool + Sync,
    mut on_progress: Option<&mut dyn FnMut(usize, usize)>,
) -> Result<Signals, CombineError> {
    check_stop(&stopped)?;
    if checked.len() < 2 || fold_models.is_empty() {
        return Err(CombineError::InvalidConfig(
            "prediction requires two inputs and a fold model".into(),
        ));
    }
    let panel = view.panel_view();
    let mask = view.mask();
    let first = panel.eval_start_idx;
    let dates = if view.sim_context.is_some() {
        view.obs_dates()
    } else {
        &panel.dates[first..]
    };
    let library = LgbmLibrary::load(library_path)?;
    if panel.securities.is_empty() {
        return Ok(dates.iter().map(|&date| (date, Vec::new())).collect());
    }

    let threads = compute_threads
        .unwrap_or_else(qsuite_eval::default_compute_threads)
        .max(1);
    let projection = preprocess.into();
    let pool = view.sample_pool(projection.sampling, false)?;
    let mut features = Features::new(
        panel,
        mask,
        first,
        checked,
        projection.preprocess,
        threads,
        pool.as_ref(),
    )?;
    let mut models: Vec<_> = fold_models.iter().collect();
    models.sort_by_key(|model| model.pred_start);
    let folds: Vec<_> = models
        .iter()
        .map(|model| (model.pred_start, model.pred_end))
        .collect();
    let mut boosters: Vec<Option<Booster>> = Vec::with_capacity(models.len());
    boosters.resize_with(models.len(), || None);
    let mut signals = BTreeMap::new();
    while features.next < dates.len() {
        let block = features.advance(dates.len(), None, &stopped)?;
        let mut r = block.rows.start;
        while r < block.rows.end {
            check_stop(&stopped)?;
            if features.layout.samples(r..r + 1).is_empty() {
                signals.insert(dates[r], Vec::new());
                r += 1;
                continue;
            }
            let fold_idx = select_fold_index(&folds, dates[r]);
            let mut r_end = r + 1;
            while r_end < block.rows.end && select_fold_index(&folds, dates[r_end]) == fold_idx {
                r_end += 1;
            }
            let batch_samples = features.layout.samples(r..r_end);
            let snapshot = models[fold_idx];
            let booster = match &mut boosters[fold_idx] {
                Some(booster) => booster,
                slot => slot.insert(Booster::load_from_string(&library, &snapshot.model_str)?.0),
            };
            let scores = booster.predict_row_major_f32_with_threads(
                &block.matrix(batch_samples.clone()),
                batch_samples.len(),
                checked.len(),
                snapshot.best_iteration,
                Some(threads),
            )?;
            let mut offset = 0usize;
            for (row, &date) in dates.iter().enumerate().take(r_end).skip(r) {
                let day_samples = features.layout.samples(row..row + 1);
                let len = day_samples.len();
                let daily = if len == 0 {
                    Vec::new()
                } else {
                    let row_scores = &scores[offset..offset + len];
                    offset += len;
                    features.layout.sample_cells[day_samples]
                        .iter()
                        .copied()
                        .zip(row_scores.iter().copied())
                        .filter(|(cell, score)| {
                            score.is_finite()
                                && pool.as_ref().is_none_or(|p| {
                                    p.predicts(*cell + first * features.layout.securities)
                                })
                        })
                        .map(|(cell, score)| {
                            (
                                panel.securities[cell % features.layout.securities].security_id,
                                score,
                            )
                        })
                        .collect()
                };
                signals.insert(date, daily);
            }
            if let Some(callback) = &mut on_progress {
                callback(fold_idx + 1, folds.len());
            }
            r = r_end;
        }
    }
    Ok(signals)
}

pub fn signal_matrix(context: &EvalContext, signals: Signals) -> Vec<f64> {
    let dates = context.obs_dates();
    let securities = &context.panel().securities;
    let columns: std::collections::HashMap<_, _> = securities
        .iter()
        .enumerate()
        .map(|(column, security)| (security.security_id, column))
        .collect();
    let mut values = vec![f64::NAN; dates.len() * securities.len()];
    for (row, date) in dates.iter().enumerate() {
        if let Some(daily) = signals.get(date) {
            for (security, value) in daily {
                if let Some(&column) = columns.get(security) {
                    values[row * securities.len() + column] = *value;
                }
            }
        }
    }
    values
}
pub fn compute_factor_signals(
    store: &mut DataEngine,
    start: TradeDate,
    end: TradeDate,
    universe: &UniverseSpec,
    benchmark: Option<SecurityId>,
    min_list_days: i32,
    spec: &FactorSpec,
) -> Result<Signals, CombineError> {
    compute_factor_signals_cancellable(
        store,
        start,
        end,
        universe,
        benchmark,
        min_list_days,
        spec,
        &AtomicBool::new(false),
    )
}
#[allow(clippy::too_many_arguments)]
pub fn compute_factor_signals_cancellable(
    store: &mut DataEngine,
    start: TradeDate,
    end: TradeDate,
    universe: &UniverseSpec,
    benchmark: Option<SecurityId>,
    min_list_days: i32,
    spec: &FactorSpec,
    stop: &AtomicBool,
) -> Result<Signals, CombineError> {
    check_cancelled(stop)?;
    let factor = check_factor(spec)?;
    let view = store.prepare(&DataRequest {
        eval_start: start,
        eval_end: Some(end),
        warmup_days: factor.warmup_days,
        universe: universe.clone(),
        benchmark,
        min_list_days,
        fields: combine_fields(std::slice::from_ref(&factor)),
        sim_context: None,
    })?;
    let panel = view.panel_view();
    let mask = view.mask();
    let first = panel.eval_start_idx;
    let dates = &panel.dates[first..];
    let securities = panel.securities.len();
    if securities == 0 {
        return Ok(dates.iter().map(|&date| (date, Vec::new())).collect());
    }

    check_cancelled(stop)?;
    let output = evaluate_on_panel_from(&factor, panel, mask, first)?;
    dates
        .iter()
        .zip(output.values.chunks_exact(securities))
        .enumerate()
        .map(|(row, (&date, values))| {
            check_cancelled(stop)?;
            let daily = panel
                .securities
                .iter()
                .zip(values)
                .enumerate()
                .filter(|&(col, (_, score))| {
                    score.is_finite()
                        && qsuite_factor::is_base_investable(panel, mask, first + row, col)
                })
                .map(|(_, (security, &score))| (security.security_id, score))
                .collect();
            Ok((date, daily))
        })
        .collect()
}

#[cfg(test)]
#[path = "../tests/common/mod.rs"]
mod common;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failed_market_prepare_does_not_lease_compute_threads() {
        let (dir, _, dates) = common::fixture(false);
        let (eval, config) = common::configs(&dates);
        let mut empty = DataEngine::new(qsuite_store::DataStore::new(dir.path().join("empty")));
        let result = run_combine_with_lease(
            &mut empty,
            &common::inputs(),
            &eval,
            &config,
            None,
            || -> Result<(Option<usize>, ()), CombineError> { panic!("premature lease") },
            || false,
            None,
        );
        assert!(result.is_err());
    }

    #[test]
    fn spilled_walk_forward_matches_in_memory_bit_for_bit() {
        let (_dir, store, dates) = common::fixture(false);
        let (eval, mut config) = common::configs(&dates);
        let mut inputs = common::inputs().to_vec();
        inputs.insert(
            1,
            CombineInputFactor {
                id: Some(3),
                name: "smooth".into(),
                spec: FactorSpec::parse_toml("[steps]\noutput = 'ts_sma(close, 5, 2)'").unwrap(),
            },
        );
        for mode in [
            FeaturePreprocess::None,
            FeaturePreprocess::CsZscore,
            FeaturePreprocess::CsRank,
        ] {
            config.preprocess = mode;
            let run = |limit| {
                let mut progress = Vec::new();
                let output = run_inner(
                    &mut DataEngine::new(store.clone()),
                    &inputs,
                    &eval,
                    &config,
                    None,
                    || Ok((Some(2), ())),
                    || false,
                    None,
                    Some(&mut |event| progress.push(event)),
                    limit,
                    None,
                )
                .unwrap();
                let planned = progress
                    .iter()
                    .position(|event| event.line.contains("planned_bytes="));
                assert_eq!(planned.is_some(), limit == 0);
                if let Some(index) = planned {
                    assert_eq!(progress[index].done_folds, 0);
                    assert!(
                        index
                            < progress
                                .iter()
                                .position(|event| event.line.starts_with("首折特征"))
                                .unwrap()
                    );
                }
                output
            };
            let (_, memory, expected) = run(usize::MAX);
            let (_, spilled, actual) = run(0);
            assert!(expected.iter().any(|v| v.is_nan()));
            assert!(expected.iter().any(|v| v.is_finite()));
            assert!(
                expected
                    .iter()
                    .map(|v| v.to_bits())
                    .eq(actual.iter().map(|v| v.to_bits()))
            );
            assert_eq!(memory.folds, spilled.folds);
            for (a, b) in memory.folds.iter().zip(&spilled.folds) {
                assert_eq!(
                    a.best_valid_loss.map(f64::to_bits),
                    b.best_valid_loss.map(f64::to_bits)
                );
            }
            assert_eq!(memory.fold_models, spilled.fold_models);
            assert_eq!(memory.feature_importance, spilled.feature_importance);
            assert_eq!(
                serde_json::to_vec(&memory.eval).unwrap(),
                serde_json::to_vec(&spilled.eval).unwrap()
            );
        }
    }

    #[test]
    fn fold_selection_covers_boundaries_and_gaps() {
        let date = |day| TradeDate::from_ymd(2024, 1, day).unwrap();
        let folds = [
            (date(3), date(5)),
            (date(8), date(10)),
            (date(12), date(14)),
        ];
        for (day, expected) in [
            (1, 0),
            (3, 0),
            (5, 0),
            (6, 0),
            (8, 1),
            (9, 1),
            (10, 1),
            (11, 1),
            (13, 2),
            (14, 2),
            (20, 2),
        ] {
            assert_eq!(select_fold_index(&folds, date(day)), expected);
            assert_eq!(select_fold_index(&folds[1..2], date(day)), 0);
        }
    }

    #[test]
    fn fold_windows_respect_both_embargoes() {
        for window_mode in [WindowMode::Rolling, WindowMode::Expanding] {
            for valid_window in [0, 4] {
                let config = CombineConfig {
                    window_mode,
                    train_window: 10,
                    valid_window,
                    retrain_every: 5,
                    label_horizon: 2,
                    ..CombineConfig::default()
                };
                config.validate().unwrap();
                let horizon = config.label_horizon;
                let gap = config.resolved_embargo();
                let start = config.required_history_days();
                let end = start + 13;
                let folds: Vec<_> = schedule(start..end, &config).collect();
                assert_eq!(folds.len(), 3);
                for (i, fold) in folds.iter().enumerate() {
                    assert_eq!(fold.pred.start, start + i * 5);
                    assert_eq!(fold.pred.end, (start + (i + 1) * 5).min(end));
                    match window_mode {
                        WindowMode::Rolling => assert_eq!(fold.train.len(), 10),
                        WindowMode::Expanding => {
                            assert_eq!(fold.train.start, 0);
                            assert!(fold.train.len() >= 10);
                        }
                    }
                    let train_end = fold.train.end - 1;
                    let last_in_sample_obs = if let Some(valid) = &fold.valid {
                        assert_eq!(valid.len(), valid_window);
                        assert_eq!(fold.train.end + gap, valid.start);
                        assert!(train_end + 1 + horizon < valid.start);
                        valid.end - 1
                    } else {
                        assert_eq!(valid_window, 0);
                        train_end
                    };
                    assert_eq!(last_in_sample_obs + 1 + gap, fold.pred.start);
                    assert!(last_in_sample_obs + 1 + horizon < fold.pred.start);
                }
            }
        }
        // Concrete boundary check: H=5, E=6, W=480, V=60, p=552 -> train [0,480), valid [486,546), last label 551
        let concrete = CombineConfig {
            window_mode: WindowMode::Rolling,
            train_window: 480,
            valid_window: 60,
            retrain_every: 20,
            label_horizon: 5,
            embargo_days: Some(6),
            ..CombineConfig::default()
        };
        let p = concrete.required_history_days();
        assert_eq!(p, 552);
        let first = schedule(p..p + 20, &concrete).next().unwrap();
        assert_eq!(first.train, 0..480);
        assert_eq!(first.valid, Some(486..546));
        assert_eq!(first.pred, 552..572);
        assert_eq!(545 + 1 + 5, 551);

        let no_valid = CombineConfig {
            valid_window: 0,
            ..concrete
        };
        let p_nv = no_valid.required_history_days();
        assert_eq!(p_nv, 486);
        let first_nv = schedule(p_nv..p_nv + 20, &no_valid).next().unwrap();
        assert_eq!(first_nv.train, 0..480);
        assert_eq!(first_nv.valid, None);
        assert_eq!(first_nv.pred, 486..506);
        let invalid = CombineConfig {
            embargo_days: Some(3),
            label_horizon: 3,
            ..CombineConfig::default()
        };
        assert!(matches!(
            invalid.validate().map_err(CombineError::from),
            Err(CombineError::InvalidConfig(_))
        ));
    }

    #[test]
    fn preprocessing_omits_excluded_cells_and_keeps_missing_features_nan() {
        for mode in [
            FeaturePreprocess::None,
            FeaturePreprocess::CsRank,
            FeaturePreprocess::CsZscore,
        ] {
            let grid = Samples {
                rows: 2,
                securities: 5,

                row_offsets: vec![0, 4, 8],
                sample_cells: vec![0, 1, 2, 3, 5, 6, 7, 8],
            };
            let values = [
                1.0,
                2.0,
                f64::NAN,
                f64::INFINITY,
                100.0,
                2.0,
                1.0,
                f64::NAN,
                f64::NEG_INFINITY,
                100.0,
            ];
            let column = grid.preprocess(0..grid.rows, &values, mode, None);
            let expected = match mode {
                FeaturePreprocess::None => [1.0, 2.0],
                FeaturePreprocess::CsRank => [-0.5, 0.5],
                FeaturePreprocess::CsZscore => [-1.0, 1.0],
            };
            assert_eq!(column[..2], expected);
            assert_eq!(column[4..6], [expected[1], expected[0]]);
            assert!(column[2..4].iter().chain(&column[6..]).all(|x| x.is_nan()));
        }
    }

    #[test]
    fn labels_use_next_execution_and_settlement_prices() {
        let grid = Samples {
            rows: 4,
            securities: 3,

            row_offsets: vec![0, 2, 3, 6, 9],
            sample_cells: vec![0, 1, 3, 6, 7, 8, 9, 10, 11],
        };
        let prices = [
            1.0, 1.0, 1.0, 10.0, 20.0, 10.0, 11.0, 18.0, 100.0, 22.0, 9.0, 100.0,
        ];
        let labels = forward_labels(&grid, &prices, 1, LabelMode::ExcessReturn, None, 0);
        assert!((labels[0] - 0.1).abs() < f32::EPSILON);
        assert!((labels[1] + 0.1).abs() < f32::EPSILON);
        assert_eq!(labels[2], 0.0);
        assert!(labels[3..].iter().all(|label| label.is_nan()));

        let labels = forward_labels(&grid, &prices, 1, LabelMode::CsRank, None, 0);
        assert_eq!(labels[..2], [0.5, -0.5]);
        assert!(labels[2..].iter().all(|label| label.is_nan()));
    }

    #[test]
    fn batched_fold_prediction_is_bit_exact_with_daily_and_single_thread() {
        let (_dir, store, dates) = common::fixture(false);
        let (eval, mut config) = common::configs(&dates);
        let exprs = [
            "close",
            "open",
            "high",
            "low",
            "volume",
            "amount",
            "ts_ret(close, 1)",
            "ts_ret(close, 2)",
            "ts_ret(close, 3)",
            "ts_ret(close, 5)",
            "ts_mean(close, 3)",
            "ts_mean(close, 5)",
            "ts_mean(close, 7)",
            "ts_std(close, 3)",
            "ts_std(close, 5)",
            "ts_max(high, 4)",
            "ts_min(low, 4)",
            "ts_mean(volume, 3)",
            "ts_mean(amount, 4)",
            "high - low",
        ];
        assert!(exprs.len() >= 20);
        let inputs: Vec<_> = exprs
            .iter()
            .enumerate()
            .map(|(i, expr)| CombineInputFactor {
                id: Some(i as i64 + 1),
                name: format!("F{i}"),
                spec: FactorSpec::parse_toml(&format!("[steps]\noutput = '{expr}'")).unwrap(),
            })
            .collect();
        let checked: Vec<_> = inputs
            .iter()
            .map(|i| check_factor(&i.spec).unwrap())
            .collect();
        let warmup = checked.iter().map(|f| f.warmup_days).max().unwrap_or(0);
        let library = LgbmLibrary::load(None).unwrap();

        for mode in [
            FeaturePreprocess::None,
            FeaturePreprocess::CsZscore,
            FeaturePreprocess::CsRank,
        ] {
            config.preprocess = mode;
            let mut engine = DataEngine::new(store.clone());
            let report = run_combine(&mut engine, &inputs, &eval, &config).unwrap();
            assert!(report.fold_models.len() >= 2);
            let view = engine
                .prepare(&DataRequest {
                    eval_start: eval.start,
                    eval_end: eval.end,
                    warmup_days: warmup,
                    universe: eval.universe.clone(),
                    benchmark: eval.benchmark,
                    min_list_days: eval.min_list_days,
                    fields: combine_fields(&checked),
                    sim_context: None,
                })
                .unwrap();

            let mut progress_hits = 0usize;
            let batched = predict_on_view_with_progress(
                view,
                mode,
                &checked,
                &report.fold_models,
                None,
                Some(4),
                || false,
                Some(&mut |done, total| {
                    assert!(done >= 1 && done <= total);
                    progress_hits += 1;
                }),
            )
            .unwrap();
            assert!(progress_hits >= 2);

            // Reference single-day, single-thread prediction loop.
            let panel = view.panel_view();
            let mask = view.mask();
            let first = panel.eval_start_idx;
            let obs_dates = &panel.dates[first..];
            let mut features = Features::new(panel, mask, first, &checked, mode, 1, None).unwrap();
            let mut models: Vec<_> = report.fold_models.iter().collect();
            models.sort_by_key(|m| m.pred_start);
            let folds: Vec<_> = models.iter().map(|m| (m.pred_start, m.pred_end)).collect();
            let mut boosters: Vec<Option<Booster>> = Vec::with_capacity(models.len());
            boosters.resize_with(models.len(), || None);
            let mut reference = BTreeMap::new();
            while features.next < obs_dates.len() {
                let block = features.advance(obs_dates.len(), None, &|| false).unwrap();
                for row in block.rows.clone() {
                    let date = obs_dates[row];
                    let samples = features.layout.samples(row..row + 1);
                    if samples.is_empty() {
                        reference.insert(date, Vec::new());
                        continue;
                    }
                    let fold_idx = select_fold_index(&folds, date);
                    let snapshot = models[fold_idx];
                    let booster = match &mut boosters[fold_idx] {
                        Some(b) => b,
                        slot => slot.insert(
                            Booster::load_from_string(&library, &snapshot.model_str)
                                .unwrap()
                                .0,
                        ),
                    };
                    let scores = booster
                        .predict_row_major_f32_with_threads(
                            &block.matrix(samples.clone()),
                            samples.len(),
                            checked.len(),
                            snapshot.best_iteration,
                            Some(1),
                        )
                        .unwrap();
                    let daily = features.layout.sample_cells[samples]
                        .iter()
                        .copied()
                        .zip(scores)
                        .filter(|(_, s)| s.is_finite())
                        .map(|(cell, s)| {
                            (
                                panel.securities[cell % features.layout.securities].security_id,
                                s,
                            )
                        })
                        .collect();
                    reference.insert(date, daily);
                }
            }

            assert_eq!(batched.len(), reference.len());
            for (date, expected_rows) in &reference {
                let actual_rows = batched.get(date).expect("missing date in batched output");
                assert_eq!(actual_rows.len(), expected_rows.len(), "date {date}");
                for ((a_id, a_val), (e_id, e_val)) in actual_rows.iter().zip(expected_rows) {
                    assert_eq!(a_id, e_id, "date {date}");
                    assert_eq!(
                        a_val.to_bits(),
                        e_val.to_bits(),
                        "date {date} security {a_id}: {a_val} != {e_val}"
                    );
                }
            }
        }
    }
}

#[test]
fn predict_combo_signals_with_threads_validates_before_prepare() {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = DataEngine::new(qsuite_store::DataStore::new(dir.path()));
    let start: TradeDate = "2024-01-02".parse().unwrap();
    let end: TradeDate = "2024-01-10".parse().unwrap();
    let one_spec = vec![FactorSpec::parse_toml("[steps]\noutput = 'close'").unwrap()];
    let two_specs = vec![
        FactorSpec::parse_toml("[steps]\noutput = 'close'").unwrap(),
        FactorSpec::parse_toml("[steps]\noutput = 'open'").unwrap(),
    ];
    let dummy_fold = vec![FoldModelSnapshot {
        fold_index: 0,
        pred_start: start,
        pred_end: end,
        best_iteration: 1,
        model_str: String::new(),
    }];

    // Pre-cancelled stops before DataEngine::prepare (which would return Store/ManifestNotFound).
    let cancelled = AtomicBool::new(true);
    let err = predict_combo_signals_with_threads(
        &mut engine,
        start,
        end,
        &UniverseSpec::AllStock,
        None,
        0,
        FeaturePreprocess::CsRank,
        &two_specs,
        &dummy_fold,
        None,
        None,
        &cancelled,
    )
    .unwrap_err();
    assert!(matches!(err, CombineError::Cancelled), "got {err:?}");

    // Fewer than two specs rejected before prepare.
    let active = AtomicBool::new(false);
    let err = predict_combo_signals_with_threads(
        &mut engine,
        start,
        end,
        &UniverseSpec::AllStock,
        None,
        0,
        FeaturePreprocess::CsRank,
        &one_spec,
        &dummy_fold,
        None,
        None,
        &active,
    )
    .unwrap_err();
    assert!(matches!(err, CombineError::InvalidConfig(_)), "got {err:?}");

    // Empty fold_models rejected before prepare.
    let err = predict_combo_signals_with_threads(
        &mut engine,
        start,
        end,
        &UniverseSpec::AllStock,
        None,
        0,
        FeaturePreprocess::CsRank,
        &two_specs,
        &[],
        None,
        None,
        &active,
    )
    .unwrap_err();
    assert!(matches!(err, CombineError::InvalidConfig(_)), "got {err:?}");
}
