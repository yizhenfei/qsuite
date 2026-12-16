#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::{collections::BTreeMap, ops::Range, path::Path};

use qsuite_core::{RiskStatus, SecurityId, TradeDate};
use qsuite_data_engine::{DataEngine, DataRequest, DataView};
use qsuite_eval::{EvalConfig, EvalConfigExt, EvalContext, NeutralizeMode, UniverseSpec};
use qsuite_factor::{CheckedFactor, FieldSet};
use qsuite_factor::{FactorSpec, MarketPanel, UniverseMask, check_factor, evaluate_on_panel_from};
use qsuite_lgbm::{Booster, ImportanceType, LgbmLibrary};
use sha2::{Digest, Sha256};

use crate::{
    CombineConfig, CombineError, CombineFactorMeta, CombineInputFactor, CombineReport,
    FeatureImportanceRow, FeaturePreprocess, FoldModelSnapshot, FoldSummary, LabelMode, WindowMode,
    preprocess,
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

struct Fold {
    train: Range<usize>,
    valid: Option<Range<usize>>,
    pred: Range<usize>,
}

fn schedule(oos: Range<usize>, config: &CombineConfig) -> impl Iterator<Item = Fold> {
    let embargo = config.resolved_embargo();
    (oos.clone())
        .step_by(config.retrain_every)
        .map(move |start| {
            let in_sample_end = start - embargo + 1;
            let valid = (config.valid_window > 0)
                .then(|| in_sample_end - config.valid_window..in_sample_end);
            let train_end = valid
                .as_ref()
                .map_or(in_sample_end, |range| range.start - embargo + 1);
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

fn investable(panel: &MarketPanel, mask: &UniverseMask, row: usize, col: usize) -> bool {
    mask.get(row, col)
        && panel.risk_status[row * panel.securities.len() + col] == Some(RiskStatus::Normal)
}

struct FeatureGrid {
    securities: usize,
    features: usize,
    members: Vec<bool>,
    values: Vec<f32>,
}

impl FeatureGrid {
    fn new(
        panel: &MarketPanel,
        mask: &UniverseMask,
        start: usize,
        features: usize,
    ) -> Result<Self, CombineError> {
        let securities = panel.securities.len();
        let cells = (panel.dates.len() - start) * securities;
        let len = cells
            .checked_mul(features)
            .ok_or_else(|| CombineError::Data("feature matrix size overflow".into()))?;
        let members = (start..panel.dates.len())
            .flat_map(|row| (0..securities).map(move |col| investable(panel, mask, row, col)))
            .collect();
        Ok(Self {
            securities,
            features,
            members,
            values: vec![f32::NAN; len],
        })
    }

    fn preprocess(&self, values: &[f64], mode: FeaturePreprocess) -> Vec<f32> {
        let mut column = vec![f32::NAN; self.members.len()];
        let mut section = Vec::with_capacity(self.securities);
        for row_start in (0..self.members.len()).step_by(self.securities) {
            let row = row_start..row_start + self.securities;
            section.clear();
            section.extend(row.filter_map(|cell| {
                (self.members[cell] && values[cell].is_finite()).then_some((cell, values[cell]))
            }));
            match mode {
                FeaturePreprocess::None => {}
                FeaturePreprocess::CsZscore => preprocess::zscore(&mut section),
                FeaturePreprocess::CsRank => preprocess::rank(&mut section),
            }
            for &(cell, value) in &section {
                column[cell] = finite_f32(value);
            }
        }
        column
    }

    fn evaluate(
        panel: &MarketPanel,
        mask: &UniverseMask,
        start: usize,
        checked: &[CheckedFactor],
        mode: FeaturePreprocess,
        threads: usize,
        stopped: &(impl Fn() -> bool + Sync),
    ) -> Result<Self, CombineError> {
        let mut grid = Self::new(panel, mask, start, checked.len())?;
        for (wave, chunk) in checked.chunks(threads).enumerate() {
            check_stop(stopped)?;
            let columns = qsuite_eval::evaluate_batch(chunk.iter().collect(), threads, |factor| {
                check_stop(stopped)?;
                let raw = evaluate_on_panel_from(factor, panel, mask, start)?;
                Ok::<_, CombineError>(grid.preprocess(&raw.values, mode))
            });
            check_stop(stopped)?;
            for (offset, column) in columns.into_iter().enumerate() {
                let feature = wave * threads + offset;
                for (cell, value) in column?.into_iter().enumerate() {
                    grid.values[cell * grid.features + feature] = value;
                }
            }
        }
        Ok(grid)
    }

    fn cells(&self, rows: Range<usize>) -> Range<usize> {
        rows.start * self.securities..rows.end * self.securities
    }

    fn feature_rows(&self, cells: impl Iterator<Item = usize>) -> Vec<f32> {
        cells
            .flat_map(|cell| &self.values[cell * self.features..(cell + 1) * self.features])
            .copied()
            .collect()
    }

    fn dataset(
        &self,
        rows: Range<usize>,
        labels: &[f32],
        fold_index: usize,
        stage: &str,
    ) -> Result<(Vec<f32>, Vec<f32>), CombineError> {
        let cells = self.cells(rows).filter(|&cell| labels[cell].is_finite());
        let y: Vec<_> = cells.clone().map(|cell| labels[cell]).collect();
        if y.is_empty() {
            return Err(CombineError::Data(format!(
                "fold {fold_index} has no usable {stage} samples"
            )));
        }
        Ok((self.feature_rows(cells), y))
    }
}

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

fn forward_labels(grid: &FeatureGrid, prices: &[f64], horizon: usize, mode: LabelMode) -> Vec<f32> {
    let n = grid.securities;
    let mut labels = vec![f32::NAN; grid.members.len()];
    let mut section = Vec::with_capacity(n);
    for row in 0..(prices.len() / n).saturating_sub(1 + horizon) {
        section.clear();
        for col in 0..n {
            let cell = row * n + col;
            if grid.members[cell] {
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
        match mode {
            LabelMode::ExcessReturn if !section.is_empty() => {
                let n = section.len() as f64;
                let mean = section.iter().map(|&(_, ret)| ret / n).sum::<f64>();
                for (_, ret) in &mut section {
                    *ret -= mean;
                }
            }
            LabelMode::CsRank if section.len() >= 2 => preprocess::rank(&mut section),
            _ => continue,
        }
        for &(cell, value) in &section {
            labels[cell] = finite_f32(value);
        }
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
    let bytes = serde_json::to_vec(&(hashes, combine_config, eval_details))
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
        compute_threads,
        stopped,
        on_fold,
        None,
    )
    .map(|(_, report)| report)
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
    run_inner(
        store,
        inputs,
        eval_config,
        combine_config,
        library_path,
        compute_threads,
        stopped,
        None,
        on_progress,
    )
}
#[allow(clippy::too_many_arguments)]
fn run_inner(
    store: &mut DataEngine,
    inputs: &[CombineInputFactor],
    eval_config: &EvalConfig,
    combine_config: &CombineConfig,
    library_path: Option<&Path>,
    compute_threads: Option<usize>,
    stopped: impl Fn() -> bool + Sync,
    mut on_fold: Option<&mut dyn FnMut(CombineFoldProgress)>,
    mut on_progress: Option<&mut dyn FnMut(CombineProgressEvent)>,
) -> Result<(String, CombineReport), CombineError> {
    let check_stop = || check_stop(&stopped);
    check_stop()?;
    combine_config.validate()?;
    let mut params = combine_config.lgbm.clone();
    let threads = compute_threads
        .unwrap_or_else(qsuite_eval::default_compute_threads)
        .max(1);
    if params.num_threads == 0 {
        params.num_threads = i32::try_from(threads)
            .map_err(|_| CombineError::InvalidConfig("thread count too large".into()))?;
    }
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
    let mut request = eval_config.data_request(total_warmup, FieldSet::from_batch(&checked))?;
    request
        .sim_context
        .as_mut()
        .expect("evaluation request")
        .history_days = Some(history_days);
    let ctx = EvalContext(store.prepare(&request)?);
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
    let grid = FeatureGrid::evaluate(
        panel,
        ctx.mask(),
        feature_start_idx,
        &checked,
        combine_config.preprocess,
        threads,
        &stopped,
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
        &grid,
        &ctx.price_history,
        combine_config.label_horizon,
        combine_config.label_mode,
    );
    check_stop()?;
    if let Some(callback) = &mut on_progress {
        callback(CombineProgressEvent {
            done_folds: 0,
            total_folds,
            line: format!(
                "特征矩阵与远期标签构建完成，开始 LightGBM 滚动训练（共 {total_folds} 折）...\n"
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
            grid.dataset(fold.train.clone(), &labels, fold_index, "training")?;
        let valid = fold
            .valid
            .as_ref()
            .map(|rows| grid.dataset(rows.clone(), &labels, fold_index, "validation"))
            .transpose()?;
        let (booster, summary) = Booster::train_with_cancellation(
            &library,
            &train_x,
            &train_y,
            valid.as_ref().map(|(x, y)| (x.as_slice(), y.as_slice())),
            grid.features,
            &params,
            &stopped,
        )
        .map_err(|error| match error {
            qsuite_lgbm::LgbmError::Cancelled => CombineError::Cancelled,
            other => other.into(),
        })?;
        let pred_cells: Vec<_> = grid
            .cells(fold.pred.clone())
            .filter(|&cell| grid.members[cell])
            .collect();
        let pred_x = grid.feature_rows(pred_cells.iter().copied());
        let predictions = booster.predict_row_major_f32(
            &pred_x,
            pred_cells.len(),
            grid.features,
            summary.best_iteration,
        )?;
        check_stop()?;
        for (&cell, prediction) in pred_cells.iter().zip(predictions) {
            oos_signal[cell - oos_offset] = prediction;
        }
        let gain = booster.feature_importance(summary.best_iteration, ImportanceType::Gain)?;
        let split = booster.feature_importance(summary.best_iteration, ImportanceType::Split)?;
        for ((row, gain), split) in feature_importance.iter_mut().zip(gain).zip(split) {
            row.active_folds += usize::from(gain > 0.0);
            row.gain += gain;
            row.split += split;
        }
        let pred_start = dates[fold.pred.start];
        let pred_end = dates[fold.pred.end - 1];
        fold_models.push(FoldModelSnapshot {
            fold_index,
            pred_start,
            pred_end,
            best_iteration: summary.best_iteration,
            model_str: booster.save_model_to_string(summary.best_iteration)?,
        });
        let fold_summary = FoldSummary {
            fold_index,
            train_start: dates[fold.train.start],
            train_end: dates[fold.train.end - 1],
            valid_start: fold.valid.as_ref().map(|rows| dates[rows.start]),
            valid_end: fold.valid.as_ref().map(|rows| dates[rows.end - 1]),
            pred_start,
            pred_end,
            train_samples: train_y.len(),
            valid_samples: valid.as_ref().map_or(0, |(_, y)| y.len()),
            pred_samples: pred_cells.len(),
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
                    "Fold {done_folds}/{total_folds}  {pred_start}..{pred_end}  best_iteration={}\n",
                    summary.best_iteration
                ),
            });
        }
        check_stop()?;
        folds.push(fold_summary);
    }
    normalize_importance(&mut feature_importance, folds.len());
    let combo_hash = combo_hash(&factors, combine_config, eval_config, &ctx)?;
    check_stop()?;
    let eval = ctx.evaluate_signal_matrix(&oos_signal, &combo_hash, total_warmup, eval_config)?;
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
    preprocess: FeaturePreprocess,
    factor_specs: &[FactorSpec],
    fold_models: &[FoldModelSnapshot],
    library_path: Option<&Path>,
) -> Result<Signals, CombineError> {
    predict_combo_signals_cancellable(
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
        &AtomicBool::new(false),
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
    preprocess: FeaturePreprocess,
    factor_specs: &[FactorSpec],
    fold_models: &[FoldModelSnapshot],
    library_path: Option<&Path>,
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
        fields: FieldSet::from_batch(&checked),
        sim_context: None,
    })?;
    predict_on_view_with_runtime(
        view,
        preprocess,
        &checked,
        fold_models,
        library_path,
        None,
        || stop.load(Ordering::Acquire),
    )
}
pub fn predict_on_view(
    view: &DataView,
    preprocess: FeaturePreprocess,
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
    preprocess: FeaturePreprocess,
    checked: &[CheckedFactor],
    fold_models: &[FoldModelSnapshot],
    library_path: Option<&Path>,
    compute_threads: Option<usize>,
    stopped: impl Fn() -> bool + Sync,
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
    let grid = FeatureGrid::evaluate(panel, mask, first, checked, preprocess, threads, &stopped)?;
    let mut models: Vec<_> = fold_models.iter().collect();
    models.sort_by_key(|model| model.pred_start);
    let folds: Vec<_> = models
        .iter()
        .map(|model| (model.pred_start, model.pred_end))
        .collect();
    let mut boosters: Vec<Option<Booster>> = Vec::with_capacity(models.len());
    boosters.resize_with(models.len(), || None);
    let mut signals = BTreeMap::new();
    for (row, &date) in dates.iter().enumerate() {
        check_stop(&stopped)?;
        let cells: Vec<_> = grid
            .cells(row..row + 1)
            .filter(|&cell| grid.members[cell])
            .collect();
        if cells.is_empty() {
            signals.insert(date, Vec::new());
            continue;
        }

        let fold_idx = select_fold_index(&folds, date);
        let snapshot = models[fold_idx];
        let booster = match &mut boosters[fold_idx] {
            Some(booster) => booster,
            slot => slot.insert(Booster::load_from_string(&library, &snapshot.model_str)?.0),
        };
        let features = grid.feature_rows(cells.iter().copied());
        let scores = booster.predict_row_major_f32(
            &features,
            cells.len(),
            grid.features,
            snapshot.best_iteration,
        )?;
        let daily = cells
            .into_iter()
            .zip(scores)
            .filter(|(_, score)| score.is_finite())
            .map(|(cell, score)| (panel.securities[cell % grid.securities].security_id, score))
            .collect();
        signals.insert(date, daily);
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
        fields: FieldSet::from_checked(&factor),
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
                    score.is_finite() && investable(panel, mask, first + row, col)
                })
                .map(|(_, (security, &score))| (security.security_id, score))
                .collect();
            Ok((date, daily))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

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
                        assert_eq!(train_end + 1 + horizon, valid.start);
                        valid.end - 1
                    } else {
                        assert_eq!(valid_window, 0);
                        train_end
                    };
                    assert_eq!(last_in_sample_obs + 1 + horizon, fold.pred.start);
                }
            }
        }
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
    fn preprocessing_keeps_missing_and_excluded_features_nan() {
        for mode in [
            FeaturePreprocess::None,
            FeaturePreprocess::CsRank,
            FeaturePreprocess::CsZscore,
        ] {
            let mut grid = FeatureGrid {
                securities: 5,
                features: 1,
                members: vec![true, true, true, true, false, true, true, true, true, false],
                values: vec![f32::NAN; 10],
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
            grid.values = grid.preprocess(&values, mode);
            let expected = match mode {
                FeaturePreprocess::None => [1.0, 2.0],
                FeaturePreprocess::CsRank => [-0.5, 0.5],
                FeaturePreprocess::CsZscore => [-1.0, 1.0],
            };
            assert_eq!(grid.values[..2], expected);
            assert_eq!(grid.values[5..7], [expected[1], expected[0]]);
            assert!(
                grid.values[2..5]
                    .iter()
                    .chain(&grid.values[7..])
                    .all(|x| x.is_nan())
            );
        }
    }

    #[test]
    fn labels_use_next_execution_and_settlement_prices() {
        let grid = FeatureGrid {
            securities: 3,
            features: 1,
            members: vec![
                true, true, false, true, false, false, true, true, true, true, true, true,
            ],
            values: vec![],
        };
        let prices = [
            1.0, 1.0, 1.0, 10.0, 20.0, 10.0, 11.0, 18.0, 100.0, 22.0, 9.0, 100.0,
        ];
        let labels = forward_labels(&grid, &prices, 1, LabelMode::ExcessReturn);
        assert!((labels[0] - 0.1).abs() < f32::EPSILON);
        assert!((labels[1] + 0.1).abs() < f32::EPSILON);
        assert!(labels[2].is_nan());
        assert_eq!(labels[3], 0.0);
        assert!(labels[4..].iter().all(|label| label.is_nan()));

        let labels = forward_labels(&grid, &prices, 1, LabelMode::CsRank);
        assert_eq!(labels[..2], [0.5, -0.5]);
        assert!(labels[2..].iter().all(|label| label.is_nan()));
    }
}
