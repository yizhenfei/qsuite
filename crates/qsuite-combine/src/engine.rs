#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]

mod feature;
mod parallel;
mod window;
pub use parallel::CombineThreadLease;
use parallel::FoldBudget;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::{
    collections::{BTreeMap, HashMap},
    ops::Range,
    path::Path,
};
pub use window::MAX_FEATURE_THREADS;
use window::{Features, Samples, TrainingWindow};

use qsuite_core::{SecurityId, TradeDate};
use qsuite_data_engine::{DataEngine, DataRequest, DataView};
use qsuite_eval::{EvalConfig, EvalConfigExt, EvalContext, NeutralizeMode, UniverseSpec};
use qsuite_factor::{
    BuiltinField, CheckedFactor, FactorSpec, FieldSet, MISSING_GROUP, MarketPanel, RankSorter,
    check_factor, evaluate_on_panel_from, stats,
};
use qsuite_factor_types::combine::{
    CombineColumns, CombineSlice, Fold, schedule, schedule_with_slices,
};
use qsuite_lgbm::{Booster, Dataset, ImportanceType, LgbmLibrary};
use sha2::{Digest, Sha256};

use crate::post_neutralize::PostNeutralizer;
use crate::{
    CombineConfig, CombineError, CombineFactorMeta, CombineInputFactor, CombineReport,
    FeatureImportanceRow, FeaturePreprocess, FoldMemberModel, FoldModelSnapshot, FoldSummary,
    LabelMode, LabelNeutralize, LinearMethod, PostNeutralizeConfig, SampleWeightMode,
    TsCombineReport, TsFoldModelSnapshot, TsFoldSummary, preprocess, validate_fold_models,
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

pub fn combine_fields(checked: &[CheckedFactor]) -> FieldSet {
    let mut fields = FieldSet::from_batch(checked);
    fields.insert(BuiltinField::AdjVolume);
    fields
}

pub fn combine_fields_for_projection(
    checked: &[CheckedFactor],
    post_neutralize: Option<&PostNeutralizeConfig>,
    feature_neutralize: Option<&crate::FeatureNeutralizeConfig>,
) -> FieldSet {
    let mut fields = combine_fields(checked);
    if feature_neutralize.is_some_and(|cfg| !cfg.is_cne5()) {
        fields.insert(BuiltinField::CircCap);
    }
    if let Some(cfg) = post_neutralize {
        if cfg.style.has_vol() {
            fields.insert(BuiltinField::AdjClose);
        }
        if cfg.needs_circ_cap() {
            fields.insert(BuiltinField::CircCap);
        }
    }
    fields
}

pub fn combine_fields_for_config(checked: &[CheckedFactor], config: &CombineConfig) -> FieldSet {
    combine_fields_with_extra(checked, &[], config)
}

pub fn combine_fields_with_extra(
    checked: &[CheckedFactor],
    extra_checked: &[CheckedFactor],
    config: &CombineConfig,
) -> FieldSet {
    let mut fields = combine_fields_for_projection(
        checked,
        config.post_neutralize.as_ref(),
        config.feature_neutralize.as_ref(),
    );
    for c in extra_checked {
        for &f in FieldSet::from_checked(c).iter() {
            fields.insert(f);
        }
    }
    if config.label_neutralize == LabelNeutralize::SectorSize {
        fields.insert(BuiltinField::CircCap);
    }
    fields
}

pub fn combine_inference_warmup(
    checked: &[CheckedFactor],
    ts_zscore_col_indices: &[usize],
    ts_norm_window: Option<usize>,
) -> usize {
    combine_inference_warmup_for_projection(checked, ts_zscore_col_indices, ts_norm_window, None)
}

pub fn combine_inference_warmup_for_projection(
    checked: &[CheckedFactor],
    ts_zscore_col_indices: &[usize],
    ts_norm_window: Option<usize>,
    post_neutralize: Option<&PostNeutralizeConfig>,
) -> usize {
    let input_warmup = checked.iter().map(|f| f.warmup_days).max().unwrap_or(0);
    let post_warmup = post_neutralize.map_or(0, |p| p.warmup_days());
    let base_warmup = input_warmup.max(post_warmup);
    if ts_zscore_col_indices.is_empty() {
        return base_warmup;
    }
    let ts_lead = ts_norm_window
        .unwrap_or(qsuite_factor_types::combine::DEFAULT_TS_NORM_WINDOW)
        .saturating_sub(1);
    let ts_warmup = ts_zscore_col_indices
        .iter()
        .filter_map(|&idx| checked.get(idx))
        .map(|f| f.warmup_days)
        .max()
        .unwrap_or(0)
        .saturating_add(ts_lead);
    base_warmup.max(ts_warmup)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CombineWarmupPlan {
    /// Walk-forward training/validation history days required before `eval_start`.
    history_days: usize,
    /// Hard minimum prior rows required before `eval_start`: `factor_warmup + history_days`.
    /// Excludes `post_neutralize.warmup_days()`, since early days with fewer than
    /// `lookback_days` prior rows gracefully skip `post_neutralize`.
    required_history: usize,
    /// Inference/report warmup including `post_neutralize.warmup_days()`:
    /// `max(factor_warmup, post_neutralize.warmup_days())`.
    inference_warmup: usize,
    /// Best-effort `DataRequest.warmup_days` to prefetch before `eval_start`:
    /// `max(required_history, inference_warmup)`.
    load_warmup: usize,
}

fn plan_combine_warmup(
    checked: &[CheckedFactor],
    ts_cols: &[usize],
    combine_config: &CombineConfig,
) -> Result<CombineWarmupPlan, CombineError> {
    let ts_norm_window = (!ts_cols.is_empty()).then(|| combine_config.resolved_ts_norm_window());
    let factor_warmup = combine_inference_warmup(checked, ts_cols, ts_norm_window);
    let inference_warmup = combine_inference_warmup_for_projection(
        checked,
        ts_cols,
        ts_norm_window,
        combine_config.post_neutralize.as_ref(),
    );
    let history_days = combine_config.required_history_days();
    let required_history = factor_warmup.checked_add(history_days).ok_or_else(|| {
        CombineError::InvalidConfig("total warmup exceeds the supported range".into())
    })?;
    let load_warmup = required_history.max(inference_warmup);
    Ok(CombineWarmupPlan {
        history_days,
        required_history,
        inference_warmup,
        load_warmup,
    })
}

pub fn resolve_ts_zscore_col_indices(
    factor_ids: &[Option<i64>],
    ts_zscore_factor_ids: Option<&[i64]>,
) -> Result<Vec<usize>, CombineError> {
    let Some(ids) = ts_zscore_factor_ids else {
        return Ok(Vec::new());
    };
    let mut cols = Vec::with_capacity(ids.len());
    for &id in ids {
        let Some(pos) = factor_ids.iter().position(|fid| *fid == Some(id)) else {
            return Err(CombineError::InvalidConfig(format!(
                "ts_zscore_factor_ids entry #{id} is not present in combine inputs or extra_factor_ids"
            )));
        };
        if !cols.contains(&pos) {
            cols.push(pos);
        }
    }
    cols.sort_unstable();
    Ok(cols)
}

fn slice_matrix_cols(matrix: &[f32], rows: usize, total_cols: usize, active: &[u16]) -> Vec<f32> {
    let width = active.len();
    let mut out = vec![0.0_f32; rows * width];
    for (src, dst) in matrix
        .chunks_exact(total_cols)
        .zip(out.chunks_exact_mut(width))
    {
        for (d, &col) in dst.iter_mut().zip(active) {
            *d = src[usize::from(col)];
        }
    }
    out
}

fn build_monotone_vector(
    mono_map: &BTreeMap<i64, i8>,
    all_inputs: &[CombineInputFactor],
    active: Option<&[u16]>,
) -> Vec<i8> {
    match active {
        Some(cols) => cols
            .iter()
            .map(|&col| {
                all_inputs[usize::from(col)]
                    .id
                    .and_then(|id| mono_map.get(&id).copied())
                    .unwrap_or(0)
            })
            .collect(),
        None => all_inputs
            .iter()
            .map(|f| f.id.and_then(|id| mono_map.get(&id).copied()).unwrap_or(0))
            .collect(),
    }
}

fn resolve_unified_inputs(
    inputs: &[CombineInputFactor],
    extra_inputs: &[CombineInputFactor],
    combine_config: &CombineConfig,
    slices: &[CombineSlice],
) -> Result<(Vec<CombineInputFactor>, CombineColumns, Vec<usize>), CombineError> {
    let columns = CombineColumns::resolve(
        inputs.iter().map(|input| input.id),
        extra_inputs.iter().map(|input| input.id),
        combine_config,
    )?;
    let mut all_inputs = inputs.to_vec();
    all_inputs.extend(
        columns
            .appended_extra
            .iter()
            .map(|&idx| extra_inputs[idx].clone()),
    );
    let fids: Vec<Option<i64>> = all_inputs.iter().map(|f| f.id).collect();
    let ts_cols =
        resolve_ts_zscore_col_indices(&fids, combine_config.ts_zscore_factor_ids.as_deref())?;
    if !slices.is_empty() && combine_config.lgbm.monotone_constraints.is_some() {
        return Err(CombineError::InvalidConfig(
            "rolling factor set requires monotone_by_factor instead of positional lgbm.monotone_constraints".into(),
        ));
    }
    if slices.is_empty()
        && let Some(mono) = &combine_config.monotone_by_factor
    {
        for &id in mono.keys() {
            if !columns.id_to_col.contains_key(&id) {
                return Err(CombineError::InvalidConfig(format!(
                    "monotone_by_factor key #{id} is not present in combine inputs or extra_factor_ids"
                )));
            }
        }
    }
    for s in slices {
        for &id in &s.factor_ids {
            if !columns.id_to_col.contains_key(&id) {
                return Err(CombineError::InvalidConfig(format!(
                    "factor set slice #{} references unknown factor #{id}",
                    s.slice_seq
                )));
            }
        }
    }
    Ok((all_inputs, columns, ts_cols))
}

fn validate_monotone_len(
    combine_config: &CombineConfig,
    input_len: usize,
) -> Result<(), CombineError> {
    if let Some(mc) = &combine_config.lgbm.monotone_constraints
        && mc.len() != input_len
    {
        return Err(CombineError::InvalidConfig(format!(
            "monotone_constraints length ({}) must equal input factor count ({input_len})",
            mc.len()
        )));
    }
    Ok(())
}

pub fn schedule_strict(oos: Range<usize>, config: &CombineConfig) -> impl Iterator<Item = Fold> {
    schedule(oos, config)
}

const IN_MEMORY_GRID_LIMIT_BYTES: usize = 512 * 1024 * 1024;
const ADAPTIVE_MIN_MEMORY_BYTES: usize = 512 * 1024 * 1024;
const ADAPTIVE_MAX_MEMORY_BYTES: usize = 4 * 1024 * 1024 * 1024;
const ADAPTIVE_TIGHT_FLOOR_BYTES: usize = 64 * 1024 * 1024;
const ADAPTIVE_TIGHT_THRESHOLD_BYTES: u64 = 2 * 1024 * 1024 * 1024;

#[derive(Debug, Clone, Copy)]
pub struct CombineRuntimeOptions {
    pub max_in_memory_bytes: usize,
    pub train_memory_budget_bytes: usize,
}

impl Default for CombineRuntimeOptions {
    fn default() -> Self {
        Self {
            max_in_memory_bytes: IN_MEMORY_GRID_LIMIT_BYTES,
            train_memory_budget_bytes: IN_MEMORY_GRID_LIMIT_BYTES,
        }
    }
}

pub fn detect_physical_cores() -> usize {
    #[cfg(target_os = "linux")]
    {
        if let Ok(entries) = std::fs::read_dir("/sys/devices/system/cpu") {
            let mut cores = std::collections::HashSet::<(String, String)>::new();
            for entry in entries.flatten() {
                let name = entry.file_name();
                let Some(s) = name.to_str() else { continue };
                let Some(suffix) = s.strip_prefix("cpu") else {
                    continue;
                };
                if suffix.is_empty() || !suffix.bytes().all(|b| b.is_ascii_digit()) {
                    continue;
                }
                let topo = entry.path().join("topology");
                if let (Ok(pkg), Ok(core)) = (
                    std::fs::read_to_string(topo.join("physical_package_id")),
                    std::fs::read_to_string(topo.join("core_id")),
                ) {
                    cores.insert((pkg.trim().to_owned(), core.trim().to_owned()));
                }
            }
            if !cores.is_empty() {
                return cores.len();
            }
        }
    }
    #[cfg(target_os = "macos")]
    {
        if let Ok(out) = std::process::Command::new("/usr/sbin/sysctl")
            .args(["-n", "hw.physicalcpu"])
            .output()
            && let Ok(n) = String::from_utf8_lossy(&out.stdout).trim().parse::<usize>()
            && n > 0
        {
            return n;
        }
    }
    std::thread::available_parallelism()
        .map(usize::from)
        .unwrap_or(1)
}

pub fn adaptive_combine_memory_limit_bytes(worker_memory_limit_bytes: u64) -> usize {
    if worker_memory_limit_bytes == 0 {
        return ADAPTIVE_MIN_MEMORY_BYTES;
    }
    let limit = if worker_memory_limit_bytes < ADAPTIVE_TIGHT_THRESHOLD_BYTES {
        (worker_memory_limit_bytes / 4).max(ADAPTIVE_TIGHT_FLOOR_BYTES as u64)
    } else {
        (worker_memory_limit_bytes / 8).clamp(
            ADAPTIVE_MIN_MEMORY_BYTES as u64,
            ADAPTIVE_MAX_MEMORY_BYTES as u64,
        )
    };
    limit.min(usize::MAX as u64) as usize
}

/// Pure planner choosing `(fold_concurrency, seed_concurrency, booster_threads)` for a host.
fn plan_fold_parallelism(
    total_folds: usize,
    seeds: usize,
    threads: usize,
    physical_cores: usize,
    explicit_lgbm_threads: i32,
    per_fold_resident_bytes: usize,
    train_mem_budget: usize,
) -> (usize, usize, usize) {
    let threads = threads.max(1);
    let total_folds = total_folds.max(1);
    let seeds = seeds.max(1);
    let max_single_booster = if explicit_lgbm_threads > 0 {
        (explicit_lgbm_threads as usize).min(threads).max(1)
    } else {
        physical_cores.min(threads).max(1)
    };
    let max_by_mem = (train_mem_budget / per_fold_resident_bytes.max(1)).clamp(1, threads);
    if explicit_lgbm_threads > 0 {
        let booster_threads = max_single_booster;
        let total_slots = (threads / booster_threads).max(1);
        let fold_concurrency = total_folds.min(max_by_mem).min(total_slots).max(1);
        let seed_concurrency = seeds.min(total_slots / fold_concurrency).max(1);
        (fold_concurrency, seed_concurrency, booster_threads)
    } else {
        let fold_concurrency = total_folds.min(max_by_mem).min(threads).max(1);
        let fold_threads = (threads / fold_concurrency).max(1);
        let seed_concurrency = if seeds > 1 && fold_threads >= 2 {
            seeds.min(fold_threads)
        } else {
            1
        };
        let booster_threads = (fold_threads / seed_concurrency)
            .min(max_single_booster)
            .max(1);
        (fold_concurrency, seed_concurrency, booster_threads)
    }
}

pub fn encode_signals_blob(values: &[f64]) -> Result<Vec<u8>, CombineError> {
    let raw = bytemuck::cast_slice(values);
    zstd::stream::encode_all(raw, 3)
        .map_err(|err| CombineError::Data(format!("cannot compress shard signals: {err}")))
}

pub fn decode_signals_blob(bytes: &[u8], expected_len: usize) -> Result<Vec<f64>, CombineError> {
    let expected_bytes = expected_len
        .checked_mul(size_of::<f64>())
        .ok_or_else(|| CombineError::Data("shard signal byte length overflow".into()))?;
    let raw = zstd::stream::decode_all(bytes)
        .map_err(|err| CombineError::Data(format!("cannot decompress shard signals: {err}")))?;
    if raw.len() != expected_bytes {
        return Err(CombineError::Data(format!(
            "shard signal byte length mismatch: expected {expected_bytes}, got {}",
            raw.len()
        )));
    }
    let mut out = vec![0.0_f64; expected_len];
    bytemuck::cast_slice_mut(&mut out).copy_from_slice(&raw);
    Ok(out)
}

#[derive(Debug, Clone)]
pub struct CombinePrepareInfo {
    pub panel_scope: String,
    pub resolved_start: TradeDate,
    pub resolved_end: TradeDate,
    pub obs_days: usize,
    pub total_folds: usize,
    pub securities_count: usize,
}

#[derive(Debug, Clone)]
pub struct CombineShardResult {
    pub panel_scope: String,
    pub fold_start: usize,
    pub fold_end: usize,
    pub oos_row_start: usize,
    pub oos_row_end: usize,
    pub securities_count: usize,
    pub factors: Vec<CombineFactorMeta>,
    pub extra_factors: Vec<CombineFactorMeta>,
    pub folds: Vec<FoldSummary>,
    pub fold_models: Vec<FoldModelSnapshot>,
    pub per_fold_gain: Vec<Vec<f64>>,
    pub per_fold_split: Vec<Vec<f64>>,
    pub oos_raw_signals: Vec<f64>,
}

#[derive(Debug, Clone)]
pub struct CombineShardFinalInput {
    pub fold_start: usize,
    pub fold_end: usize,
    pub oos_row_start: usize,
    pub oos_row_end: usize,
    pub securities_count: usize,
    pub folds: Vec<FoldSummary>,
    pub fold_models: Vec<FoldModelSnapshot>,
    pub per_fold_gain: Vec<Vec<f64>>,
    pub per_fold_split: Vec<Vec<f64>>,
    pub oos_raw_signals: Vec<f64>,
}

fn check_stop(stopped: &(impl Fn() -> bool + ?Sized)) -> Result<(), CombineError> {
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
    let rank_within =
        pool.is_some_and(|p| p.policy.scope_universe.is_some() || p.policy.rank_within_filtered);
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

struct PreparedLabels {
    labels: Vec<f32>,
    weights: Option<Vec<f32>>,
    fallbacks_per_row: Vec<usize>,
}

const MIN_NEUTRALIZE_SECTOR_SIZE: usize = 3;
const MERGED_SECTOR_BUCKET: u16 = MISSING_GROUP;

fn neutralize_day_returns(
    items: &mut Vec<(usize, usize, f64)>,
    panel: &MarketPanel,
    abs_row: usize,
    mode: LabelNeutralize,
) -> usize {
    if mode == LabelNeutralize::None || items.is_empty() {
        return 0;
    }
    let circ_cap = if mode == LabelNeutralize::SectorSize {
        panel.loaded.numeric.get(&BuiltinField::CircCap)
    } else {
        None
    };
    let mut kept: Vec<(usize, u16, f64, f64)> = Vec::with_capacity(items.len());
    for &(out_idx, col, ret) in items.iter() {
        let sector = *panel.sector_group.get(abs_row, col);
        if sector == MISSING_GROUP {
            continue;
        }
        let log_cap = if mode == LabelNeutralize::SectorSize {
            let Some(caps) = circ_cap else {
                continue;
            };
            let cap = *caps.get(abs_row, col);
            if !cap.is_finite() || cap <= 0.0 {
                continue;
            }
            cap.ln_1p()
        } else {
            0.0
        };
        kept.push((out_idx, sector, ret, log_cap));
    }
    items.clear();
    if kept.is_empty() {
        return 0;
    }
    let mut fallbacks = 0usize;
    let total = kept.len();
    let global_mean_r = kept.iter().map(|v| v.2).sum::<f64>() / total as f64;
    if total < MIN_NEUTRALIZE_SECTOR_SIZE {
        for (out_idx, _, ret, _) in kept {
            items.push((out_idx, 0, ret - global_mean_r));
        }
        return 1;
    }
    let mut counts: HashMap<u16, usize> = HashMap::new();
    for &(_, sector, _, _) in &kept {
        *counts.entry(sector).or_default() += 1;
    }
    let mut merged_count = 0usize;
    for (_, sector, _, _) in &mut kept {
        if counts[sector] < MIN_NEUTRALIZE_SECTOR_SIZE {
            *sector = MERGED_SECTOR_BUCKET;
            merged_count += 1;
        }
    }
    let use_global = merged_count > 0 && merged_count < MIN_NEUTRALIZE_SECTOR_SIZE;
    if use_global {
        fallbacks += 1;
    }

    let mut group_r_sum: HashMap<u16, f64> = HashMap::new();
    let mut group_n: HashMap<u16, usize> = HashMap::new();
    if !use_global {
        for &(_, sector, ret, _) in &kept {
            *group_r_sum.entry(sector).or_default() += ret;
            *group_n.entry(sector).or_default() += 1;
        }
    }
    let r_tilde: Vec<f64> = kept
        .iter()
        .map(|&(_, sector, ret, _)| {
            if use_global {
                ret - global_mean_r
            } else {
                ret - group_r_sum[&sector] / group_n[&sector] as f64
            }
        })
        .collect();

    if mode == LabelNeutralize::Sector {
        for ((out_idx, _, _, _), r) in kept.into_iter().zip(r_tilde) {
            items.push((out_idx, 0, r));
        }
        return fallbacks;
    }

    let (scale, mean_x, std_x) = stats::standardize_moments(kept.iter().map(|v| v.3));
    if std_x * scale <= stats::STAT_EPSILON {
        fallbacks += 1;
        for ((out_idx, _, _, _), r) in kept.into_iter().zip(r_tilde) {
            items.push((out_idx, 0, r));
        }
        return fallbacks;
    }
    let x_std: Vec<f64> = kept
        .iter()
        .map(|v| stats::apply_standardize(v.3, scale, mean_x, std_x))
        .collect();
    let global_mean_x = x_std.iter().sum::<f64>() / total as f64;
    let mut group_x_sum: HashMap<u16, f64> = HashMap::new();
    if !use_global {
        for (&(_, sector, _, _), &xs) in kept.iter().zip(&x_std) {
            *group_x_sum.entry(sector).or_default() += xs;
        }
    }
    let x_tilde: Vec<f64> = kept
        .iter()
        .zip(&x_std)
        .map(|(&(_, sector, _, _), &xs)| {
            if use_global {
                xs - global_mean_x
            } else {
                xs - group_x_sum[&sector] / group_n[&sector] as f64
            }
        })
        .collect();
    let denom = x_tilde.iter().map(|x| x * x).sum::<f64>();
    if denom <= stats::STAT_EPSILON {
        fallbacks += 1;
        for ((out_idx, _, _, _), r) in kept.into_iter().zip(r_tilde) {
            items.push((out_idx, 0, r));
        }
        return fallbacks;
    }
    let numer = x_tilde
        .iter()
        .zip(&r_tilde)
        .map(|(x, r)| x * r)
        .sum::<f64>();
    let beta = numer / denom;
    for (((out_idx, _, _, _), r), x) in kept.into_iter().zip(r_tilde).zip(x_tilde) {
        items.push((out_idx, 0, r - beta * x));
    }
    fallbacks
}

fn top_heavy_weights(section: &[(usize, f64)]) -> Vec<f32> {
    let n = section.len();
    let mut weights = vec![1.0_f32; n];
    if n == 0 {
        return weights;
    }
    let mut order: Vec<usize> = (0..n).collect();
    order.sort_by(|&a, &b| section[b].1.total_cmp(&section[a].1).then(a.cmp(&b)));
    let denom = 2.0 * n as f64;
    let mut start = 0;
    while start < n {
        let mut end = start + 1;
        while end < n && section[order[end]].1 == section[order[start]].1 {
            end += 1;
        }
        let pct = (start + end) as f64 / denom;
        let w = if pct < 0.1 {
            3.0_f32
        } else if pct < 0.3 {
            1.5_f32
        } else {
            1.0_f32
        };
        for &pos in &order[start..end] {
            weights[pos] = w;
        }
        start = end;
    }
    weights
}

fn discretize_ranking_grades(
    section: &[(usize, f64)],
    sorter: &mut RankSorter,
) -> Option<Vec<f32>> {
    let n = section.len();
    if n < 2 {
        return None;
    }
    let raw: Vec<f64> = section.iter().map(|&(_, v)| v).collect();
    let mut order = Vec::with_capacity(n);
    let mut grades = vec![0.0_f32; n];
    let mut has_diff = false;
    stats::rank_values_with_sorter(sorter, &raw, &mut order, |pos, unit_rank| {
        let g = (unit_rank * 5.0).floor().min(4.0) as f32;
        grades[pos] = g;
    });
    let first = grades[0];
    for &g in &grades[1..] {
        if g != first {
            has_diff = true;
            break;
        }
    }
    has_diff.then_some(grades)
}

fn prepare_labels(
    grid: &Samples,
    panel: &MarketPanel,
    prices: &[f64],
    config: &CombineConfig,
    pool: Option<&qsuite_data_engine::SamplePool>,
    origin: usize,
) -> PreparedLabels {
    let is_ranking = !config.is_linear() && config.lgbm.objective.is_ranking();
    let use_weights = config.sample_weight_mode == SampleWeightMode::TopHeavy;
    if config.label_neutralize == LabelNeutralize::None && !use_weights && !is_ranking {
        return PreparedLabels {
            labels: forward_labels(
                grid,
                prices,
                config.label_horizon,
                config.label_mode,
                pool,
                origin,
            ),
            weights: None,
            fallbacks_per_row: vec![0; grid.rows],
        };
    }
    let n = grid.securities;
    let total_samples = grid.sample_cells.len();
    let mut labels = vec![f32::NAN; total_samples];
    let mut weights = use_weights.then(|| vec![1.0_f32; total_samples]);
    let mut fallbacks_per_row = vec![0usize; grid.rows];
    let mut items: Vec<(usize, usize, f64)> = Vec::with_capacity(n);
    let mut section: Vec<(usize, f64)> = Vec::with_capacity(n);
    let mut sorter = RankSorter::default();
    let horizon = config.label_horizon;

    for row in 0..grid.rows.saturating_sub(1 + horizon) {
        items.clear();
        for sample in grid.samples(row..row + 1) {
            let cell = grid.sample_cells[sample];
            if let Some(p) = pool
                && !p.label(origin * n + cell)
            {
                continue;
            }
            let col = cell % n;
            let start = prices[(row + 1) * n + col];
            let end = prices[(row + 1 + horizon) * n + col];
            if start.is_finite() && start > 0.0 && end.is_finite() && end > 0.0 {
                let ret = end / start - 1.0;
                if ret.is_finite() {
                    items.push((sample, col, ret));
                }
            }
        }
        if pool.is_some() && items.len() < 50 {
            continue;
        }
        fallbacks_per_row[row] =
            neutralize_day_returns(&mut items, panel, origin + row, config.label_neutralize);
        if pool.is_some() && items.len() < 50 {
            continue;
        }
        if items.is_empty() {
            continue;
        }
        section.clear();
        section.extend(items.iter().map(|&(sample, _, val)| (sample, val)));
        if is_ranking {
            let Some(grades) = discretize_ranking_grades(&section, &mut sorter) else {
                continue;
            };
            for (&(sample, _), g) in section.iter().zip(grades) {
                labels[sample] = g;
            }
        } else {
            let day_weights = use_weights.then(|| top_heavy_weights(&section));
            match config.label_mode {
                LabelMode::ExcessReturn => {
                    let count = section.len() as f64;
                    let mean = section.iter().map(|&(_, ret)| ret / count).sum::<f64>();
                    for (_, ret) in &mut section {
                        *ret -= mean;
                    }
                }
                LabelMode::CsRank if section.len() >= 2 => preprocess::rank(&mut section),
                LabelMode::CsRank => continue,
                LabelMode::VolScaledReturn => {
                    unreachable!("cross-sectional combine does not support VolScaledReturn")
                }
            }
            for (idx, &(sample, value)) in section.iter().enumerate() {
                labels[sample] = finite_f32(value);
                if let (Some(dw), Some(ws)) = (&day_weights, weights.as_mut()) {
                    ws[sample] = dw[idx];
                }
            }
        }
    }
    PreparedLabels {
        labels,
        weights,
        fallbacks_per_row,
    }
}

struct SignalEma {
    alpha: f64,
    state: Vec<Option<f64>>,
}

impl SignalEma {
    fn new(securities: usize, halflife: f64) -> Self {
        let alpha = 1.0 - 2.0_f64.powf(-1.0 / halflife);
        Self {
            alpha,
            state: vec![None; securities],
        }
    }

    fn step_day(&mut self, scores: &mut [f64]) {
        debug_assert_eq!(scores.len(), self.state.len());
        let alpha = self.alpha;
        let decay = 1.0 - alpha;
        for (slot, val) in self.state.iter_mut().zip(scores.iter_mut()) {
            if val.is_finite() {
                let next = match *slot {
                    Some(prev) => alpha * *val + decay * prev,
                    None => *val,
                };
                *slot = Some(next);
                *val = next;
            } else {
                *slot = None;
                *val = f64::NAN;
            }
        }
    }
}

fn rank_into_unit(
    values: &[f64],
    sorter: &mut RankSorter,
    order: &mut Vec<usize>,
    out: &mut [f64],
) {
    let n = values.len();
    if n == 1 {
        out[0] = 0.5;
        return;
    }
    stats::rank_values_with_sorter(sorter, values, order, |pos, r| out[pos] = r);
}

// A relaxed reference can contain additional stocks needed for ranking.
// After fitting each seed's transform, emit only the requested population.
struct FusionScope<'a> {
    reference: &'a [bool],
    output: Option<&'a [bool]>,
}

fn fusion_scope(
    pool: Option<&qsuite_data_engine::SamplePool>,
    row: usize,
    width: usize,
) -> Option<FusionScope<'_>> {
    let pool = pool.filter(|p| p.policy.scope_universe.is_some())?;
    let range = row * width..(row + 1) * width;
    Some(FusionScope {
        reference: &pool.reference()?[range.clone()],
        output: (pool.policy.predict_scope == crate::PredictScope::Filtered)
            .then(|| &pool.members[range]),
    })
}

fn score_cell(
    pool: Option<&qsuite_data_engine::SamplePool>,
    cell: usize,
    matrix: &[f32],
    sample: usize,
    features: usize,
    projected: bool,
) -> bool {
    if projected
        && !matrix[sample * features..(sample + 1) * features]
            .iter()
            .any(|x| x.is_finite())
    {
        return false;
    }
    let Some(pool) = pool else { return true };
    if pool.policy.scope_universe.is_none() {
        return pool.predicts(cell);
    }
    // LightGBM can predict an all-missing row. Without a usable feature,
    // keep the signal missing even when projecting onto the whole parent.
    (pool.predicts(cell) || pool.reference().is_some_and(|m| m[cell]))
        && matrix[sample * features..(sample + 1) * features]
            .iter()
            .any(|v| v.is_finite())
}

fn fuse_day_members(
    member_scores: &[Vec<f64>],
    active_positions: &[usize],
    scope: Option<FusionScope<'_>>,
    use_unit_rank: bool,
    sorter: &mut RankSorter,
    order: &mut Vec<usize>,
    out_row: &mut [f64],
) {
    out_row.fill(f64::NAN);
    let k = member_scores.len();
    if k == 0 || active_positions.is_empty() {
        return;
    }
    let emit = |col: usize| scope.as_ref().and_then(|s| s.output).is_none_or(|m| m[col]);
    if k == 1 && !use_unit_rank {
        if scope.as_ref().is_some_and(|s| {
            !active_positions
                .iter()
                .any(|&col| s.reference[col] && member_scores[0][col].is_finite())
        }) {
            return;
        }
        for &col in active_positions {
            let v = member_scores[0][col];
            if emit(col) && v.is_finite() {
                out_row[col] = v;
            }
        }
        return;
    }
    let valid_cols: Vec<usize> = active_positions
        .iter()
        .copied()
        .filter(|&col| col < out_row.len() && member_scores.iter().all(|m| m[col].is_finite()))
        .collect();
    let m = valid_cols.len();
    if m == 0 {
        return;
    }
    let mut vals = Vec::with_capacity(m);
    let mut ranked = vec![0.0_f64; m];
    let mut accum = vec![0.0_f64; m];
    for scores in member_scores {
        vals.clear();
        if let Some(scope) = &scope {
            vals.extend(
                valid_cols
                    .iter()
                    .filter(|&&col| scope.reference[col])
                    .map(|&col| scores[col]),
            );
            if vals.is_empty() {
                return;
            }
            vals.sort_unstable_by(f64::total_cmp);
            for (&col, rank) in valid_cols.iter().zip(&mut ranked) {
                *rank = stats::rank_empirical_unit(&vals, scores[col]);
            }
        } else {
            vals.extend(valid_cols.iter().map(|&col| scores[col]));
            rank_into_unit(&vals, sorter, order, &mut ranked);
        }
        for (a, &r) in accum.iter_mut().zip(&ranked) {
            *a += r;
        }
    }
    let inv_k = 1.0 / k as f64;
    for (&col, sum) in valid_cols.iter().zip(accum) {
        if emit(col) {
            out_row[col] = sum * inv_k;
        }
    }
}

fn combo_hash(
    factors: &[CombineFactorMeta],
    extra_factors: &[CombineFactorMeta],
    slices: &[CombineSlice],
    combine_config: &CombineConfig,
    eval_config: &EvalConfig,
    ctx: &EvalContext,
) -> Result<String, CombineError> {
    let hashes: Vec<_> = factors.iter().map(|factor| &factor.expr_hash).collect();
    let eval_details = (
        ctx.eval_dates()[0].to_string(),
        ctx.eval_dates().last().map(TradeDate::to_string),
        ctx.panel().latest_trade_date().to_string(),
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
    let has_new_fields = !extra_factors.is_empty()
        || !slices.is_empty()
        || combine_config.ts_zscore_factor_ids.is_some()
        || combine_config.monotone_by_factor.is_some();
    let bytes = if has_new_fields {
        let extra_hashes: Vec<_> = extra_factors.iter().map(|f| &f.expr_hash).collect();
        let slice_sig: Vec<_> = slices
            .iter()
            .map(|s| (s.slice_seq, s.effective_date.to_string(), &s.factor_ids))
            .collect();
        serde_json::to_vec(&(
            "combine_v5_rolling",
            ctx.0.manifest_id.as_str(),
            hashes,
            extra_hashes,
            slice_sig,
            combine_config,
            eval_details,
        ))
    } else if combine_config.is_linear() {
        serde_json::to_vec(&(
            "combine_linear_v1",
            ctx.0.manifest_id.as_str(),
            hashes,
            combine_config.linear_config_hash_view(),
            eval_details,
        ))
    } else {
        serde_json::to_vec(&(
            "combine_v3",
            ctx.0.manifest_id.as_str(),
            hashes,
            combine_config,
            eval_details,
        ))
    }
    .map_err(|err| CombineError::Data(format!("cannot fingerprint combination: {err}")))?;
    let mut digest = Sha256::new();
    digest.update(bytes);
    if combine_config.feature_neutralize.is_some() {
        digest.update(crate::FEATURE_NEUTRALIZE_VERSION);
    }
    Ok(format!("{:x}", digest.finalize()))
}

fn normalize_importance_with_models(
    rows: &mut [FeatureImportanceRow],
    fold_models: &[FoldModelSnapshot],
) {
    let fold_count = fold_models.len();
    if fold_count == 0 {
        return;
    }
    let has_active = fold_models.iter().any(|m| m.active_input_indices.is_some());
    let total_gain = rows.iter().map(|row| row.gain).sum::<f64>();
    let total_split = rows.iter().map(|row| row.split).sum::<f64>();
    for (col_idx, row) in rows.iter_mut().enumerate() {
        let seen = if has_active {
            fold_models
                .iter()
                .filter(|m| {
                    m.active_input_indices
                        .as_ref()
                        .is_none_or(|idxs| idxs.iter().any(|&i| usize::from(i) == col_idx))
                })
                .count()
        } else {
            fold_count
        };
        if total_gain > 0.0 {
            row.gain_share = row.gain / total_gain;
        }
        if total_split > 0.0 {
            row.split_share = row.split / total_split;
        }
        row.total_folds = seen;
        let denom = seen.max(1) as f64;
        row.gain /= denom;
        row.split /= denom;
    }
    rows.sort_by(|a, b| b.gain.total_cmp(&a.gain));
}

fn finalize_linear_importance(
    rows: &mut [FeatureImportanceRow],
    fold_models: &[FoldModelSnapshot],
) {
    let slices: Vec<_> = fold_models
        .iter()
        .filter_map(|m| Some((m.linear.as_ref()?, m.active_input_indices.as_deref())))
        .collect();
    finalize_linear_importance_slices(rows, &slices);
}

fn finalize_linear_importance_slices(
    rows: &mut [FeatureImportanceRow],
    fold_models: &[(
        &qsuite_factor_types::combine::LinearFoldModel,
        Option<&[u16]>,
    )],
) {
    let fold_count = fold_models.len();
    if fold_count == 0 {
        return;
    }
    let n = fold_count as f64;
    let mut total_gain = 0.0;
    for (j, row) in rows.iter_mut().enumerate() {
        let mut sum_abs = 0.0;
        let mut sum_coef = 0.0;
        let mut active = 0usize;
        let mut seen_folds = 0usize;
        let mut coefs = Vec::with_capacity(fold_count);
        for &(m, active_indices) in fold_models {
            let w_opt = if let Some(indices) = active_indices {
                indices
                    .iter()
                    .position(|&idx| usize::from(idx) == j)
                    .map(|pos| m.weights[pos])
            } else {
                m.weights.get(j).copied()
            };
            if let Some(w) = w_opt {
                seen_folds += 1;
                sum_abs += w.abs();
                sum_coef += w;
                coefs.push(w);
                if w.abs() > 1e-12 {
                    active += 1;
                }
            }
        }
        let denom = if seen_folds > 0 { seen_folds as f64 } else { n };
        let mean_abs = sum_abs / denom;
        let mean_coef = sum_coef / denom;
        let var = if coefs.is_empty() {
            0.0
        } else {
            coefs
                .iter()
                .map(|&w| {
                    let d = w - mean_coef;
                    d * d
                })
                .sum::<f64>()
                / denom
        };
        row.gain = mean_abs;
        row.split = 0.0;
        row.split_share = 0.0;
        row.active_folds = active;
        row.total_folds = if seen_folds > 0 {
            seen_folds
        } else {
            fold_count
        };
        row.mean_coef = Some(mean_coef);
        row.coef_std = Some(var.max(0.0).sqrt());
        total_gain += mean_abs;
    }
    for row in rows.iter_mut() {
        row.gain_share = if total_gain > 0.0 {
            row.gain / total_gain
        } else {
            0.0
        };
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
        &[],
        &[],
        0,
        eval_config,
        combine_config,
        library_path,
        || Ok((compute_threads, ())),
        stopped,
        on_fold,
        None,
        CombineRuntimeOptions::default(),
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
pub fn run_combine_with_lease<L: CombineThreadLease>(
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
pub fn run_combine_with_lease_and_scratch<L: CombineThreadLease>(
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
    run_combine_with_options(
        store,
        inputs,
        eval_config,
        combine_config,
        library_path,
        acquire,
        stopped,
        on_progress,
        scratch,
        CombineRuntimeOptions::default(),
    )
}

#[allow(clippy::too_many_arguments)]
pub fn run_combine_with_options<L: CombineThreadLease>(
    store: &mut DataEngine,
    inputs: &[CombineInputFactor],
    eval_config: &EvalConfig,
    combine_config: &CombineConfig,
    library_path: Option<&Path>,
    acquire: impl FnOnce() -> Result<(Option<usize>, L), CombineError>,
    stopped: impl Fn() -> bool + Sync,
    on_progress: Option<&mut dyn FnMut(CombineProgressEvent)>,
    scratch: Option<&dyn ScratchAdmission>,
    options: CombineRuntimeOptions,
) -> Result<(String, CombineReport), CombineError> {
    run_combine_with_extra_options(
        store,
        inputs,
        &[],
        &[],
        0,
        eval_config,
        combine_config,
        library_path,
        acquire,
        stopped,
        on_progress,
        scratch,
        options,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "public entry point forwarding runtime options, extra inputs, and rolling slices"
)]
pub fn run_combine_with_extra_options<L: CombineThreadLease>(
    store: &mut DataEngine,
    inputs: &[CombineInputFactor],
    extra_inputs: &[CombineInputFactor],
    slices: &[CombineSlice],
    fold_index_offset: usize,
    eval_config: &EvalConfig,
    combine_config: &CombineConfig,
    library_path: Option<&Path>,
    acquire: impl FnOnce() -> Result<(Option<usize>, L), CombineError>,
    stopped: impl Fn() -> bool + Sync,
    on_progress: Option<&mut dyn FnMut(CombineProgressEvent)>,
    scratch: Option<&dyn ScratchAdmission>,
    options: CombineRuntimeOptions,
) -> Result<(String, CombineReport), CombineError> {
    run_combine_with_signals(
        store,
        inputs,
        extra_inputs,
        slices,
        fold_index_offset,
        eval_config,
        combine_config,
        library_path,
        acquire,
        stopped,
        on_progress,
        scratch,
        options,
    )
    .map(|(scope, report, _)| (scope, report))
}

#[expect(
    clippy::too_many_arguments,
    reason = "worker variant of the same combine kernel, retaining the final OOS matrix"
)]
pub fn run_combine_with_signals<L: CombineThreadLease>(
    store: &mut DataEngine,
    inputs: &[CombineInputFactor],
    extra_inputs: &[CombineInputFactor],
    slices: &[CombineSlice],
    fold_index_offset: usize,
    eval_config: &EvalConfig,
    combine_config: &CombineConfig,
    library_path: Option<&Path>,
    acquire: impl FnOnce() -> Result<(Option<usize>, L), CombineError>,
    stopped: impl Fn() -> bool + Sync,
    on_progress: Option<&mut dyn FnMut(CombineProgressEvent)>,
    scratch: Option<&dyn ScratchAdmission>,
    options: CombineRuntimeOptions,
) -> Result<(String, CombineReport, Vec<f64>), CombineError> {
    run_inner(
        store,
        inputs,
        extra_inputs,
        slices,
        fold_index_offset,
        eval_config,
        combine_config,
        library_path,
        acquire,
        stopped,
        None,
        on_progress,
        options,
        scratch,
    )
}

pub fn prepare_combine_schedule(
    store: &mut DataEngine,
    inputs: &[CombineInputFactor],
    eval_config: &EvalConfig,
    combine_config: &CombineConfig,
) -> Result<CombinePrepareInfo, CombineError> {
    prepare_combine_schedule_with_extra(store, inputs, &[], &[], eval_config, combine_config)
}

pub fn prepare_combine_schedule_with_extra(
    store: &mut DataEngine,
    inputs: &[CombineInputFactor],
    extra_inputs: &[CombineInputFactor],
    slices: &[CombineSlice],
    eval_config: &EvalConfig,
    combine_config: &CombineConfig,
) -> Result<CombinePrepareInfo, CombineError> {
    combine_config.validate_for_universe(&eval_config.universe)?;
    if combine_config.preprocess == FeaturePreprocess::TsZscore
        || combine_config.label_mode == LabelMode::VolScaledReturn
    {
        return Err(CombineError::InvalidConfig(
            "ts_zscore and vol_scaled_return require crypto time-series combine (run_time_series_combine)".into(),
        ));
    }
    if inputs.len() < 2 {
        return Err(CombineError::InvalidConfig(
            "at least two input factors are required".into(),
        ));
    }
    let (all_inputs, _, ts_cols) =
        resolve_unified_inputs(inputs, extra_inputs, combine_config, slices)?;
    validate_monotone_len(combine_config, inputs.len())?;
    let checked = all_inputs
        .iter()
        .map(|input| check_factor(&input.spec))
        .collect::<Result<Vec<_>, _>>()?;
    let plan = plan_combine_warmup(&checked, &ts_cols, combine_config)?;
    let mut fields = FieldSet::new();
    if combine_config.scope_universe.is_some() {
        fields.insert(BuiltinField::AdjVolume);
    }
    let request = eval_config.data_request(plan.load_warmup, fields)?;
    let ctx = EvalContext(store.prepare(&request)?);
    let panel = ctx.panel();
    if panel.eval_start_idx < plan.required_history {
        return Err(CombineError::InsufficientHistory {
            required: plan.required_history,
            available: panel.eval_start_idx,
        });
    }
    let securities_count = panel.securities.len();
    if securities_count == 0 {
        return Err(CombineError::Data("market panel has no securities".into()));
    }
    let obs_days = ctx.obs_dates().len();
    let history_days = plan.history_days;
    let feature_start_idx = panel.eval_start_idx - history_days;
    let dates = &ctx.dates()[feature_start_idx..];
    let total_folds = schedule_with_slices(
        history_days..history_days + obs_days,
        dates,
        combine_config,
        slices,
    )
    .len();
    Ok(CombinePrepareInfo {
        panel_scope: ctx.panel_cache_scope(eval_config),
        resolved_start: eval_config.start,
        resolved_end: eval_config.end.unwrap_or_else(|| panel.latest_trade_date()),
        obs_days,
        total_folds,
        securities_count,
    })
}

#[allow(clippy::too_many_arguments)]
pub fn run_combine_shard_with_options<L: CombineThreadLease>(
    store: &mut DataEngine,
    inputs: &[CombineInputFactor],
    eval_config: &EvalConfig,
    combine_config: &CombineConfig,
    library_path: Option<&Path>,
    fold_range: Range<usize>,
    acquire: impl FnOnce() -> Result<(Option<usize>, L), CombineError>,
    stopped: impl Fn() -> bool + Sync,
    on_progress: Option<&mut dyn FnMut(CombineProgressEvent)>,
    scratch: Option<&dyn ScratchAdmission>,
    options: CombineRuntimeOptions,
) -> Result<CombineShardResult, CombineError> {
    run_combine_shard_with_extra_options(
        store,
        inputs,
        &[],
        &[],
        0,
        eval_config,
        combine_config,
        library_path,
        fold_range,
        acquire,
        stopped,
        on_progress,
        scratch,
        options,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "public shard entry point forwarding fold range, runtime options, extra inputs, and rolling slices"
)]
pub fn run_combine_shard_with_extra_options<L: CombineThreadLease>(
    store: &mut DataEngine,
    inputs: &[CombineInputFactor],
    extra_inputs: &[CombineInputFactor],
    slices: &[CombineSlice],
    fold_index_offset: usize,
    eval_config: &EvalConfig,
    combine_config: &CombineConfig,
    library_path: Option<&Path>,
    fold_range: Range<usize>,
    acquire: impl FnOnce() -> Result<(Option<usize>, L), CombineError>,
    stopped: impl Fn() -> bool + Sync,
    on_progress: Option<&mut dyn FnMut(CombineProgressEvent)>,
    scratch: Option<&dyn ScratchAdmission>,
    options: CombineRuntimeOptions,
) -> Result<CombineShardResult, CombineError> {
    let check_stop = || check_stop(&stopped);
    check_stop()?;
    combine_config.validate_for_universe(&eval_config.universe)?;
    if combine_config.preprocess == FeaturePreprocess::TsZscore
        || combine_config.label_mode == LabelMode::VolScaledReturn
    {
        return Err(CombineError::InvalidConfig(
            "ts_zscore and vol_scaled_return require crypto time-series combine (run_time_series_combine)".into(),
        ));
    }
    if inputs.len() < 2 {
        return Err(CombineError::InvalidConfig(
            "at least two input factors are required".into(),
        ));
    }
    let (all_inputs, columns, ts_cols) =
        resolve_unified_inputs(inputs, extra_inputs, combine_config, slices)?;
    validate_monotone_len(combine_config, inputs.len())?;
    let checked = all_inputs
        .iter()
        .map(|input| check_factor(&input.spec))
        .collect::<Result<Vec<_>, _>>()?;
    let plan = plan_combine_warmup(&checked, &ts_cols, combine_config)?;
    let mut request = eval_config.data_request(
        plan.load_warmup,
        combine_fields_with_extra(&checked, &[], combine_config),
    )?;
    request
        .sim_context
        .as_mut()
        .expect("evaluation request")
        .history_days = Some(plan.history_days);
    let ctx = EvalContext(store.prepare(&request)?);
    check_stop()?;
    let (compute_threads, mut lease) = acquire()?;
    let out = run_folds_inner(
        &ctx,
        inputs,
        &all_inputs,
        &columns,
        &ts_cols,
        checked,
        extra_inputs,
        slices,
        fold_index_offset,
        eval_config,
        combine_config,
        library_path,
        compute_threads,
        &mut lease,
        fold_range,
        false,
        stopped,
        None,
        on_progress,
        options,
        scratch,
    )?;
    Ok(CombineShardResult {
        panel_scope: out.panel_scope,
        fold_start: out.fold_range.start,
        fold_end: out.fold_range.end,
        oos_row_start: out.oos_row_start,
        oos_row_end: out.oos_row_end,
        securities_count: out.securities_count,
        factors: out.factors,
        extra_factors: out.extra_factors,
        folds: out.folds,
        fold_models: out.fold_models,
        per_fold_gain: out.per_fold_gain,
        per_fold_split: out.per_fold_split,
        oos_raw_signals: out.oos_signals,
    })
}

pub fn finalize_combine_shards(
    store: &mut DataEngine,
    inputs: &[CombineInputFactor],
    eval_config: &EvalConfig,
    combine_config: &CombineConfig,
    factors: Vec<CombineFactorMeta>,
    shards: Vec<CombineShardFinalInput>,
    stopped: impl Fn() -> bool + Sync,
) -> Result<(String, CombineReport), CombineError> {
    finalize_combine_shards_with_extra(
        store,
        inputs,
        &[],
        &[],
        eval_config,
        combine_config,
        factors,
        Vec::new(),
        shards,
        stopped,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "public finalize entry point taking shard outputs, factor metadata, extra inputs, and rolling slices"
)]
pub fn finalize_combine_shards_with_extra(
    store: &mut DataEngine,
    inputs: &[CombineInputFactor],
    extra_inputs: &[CombineInputFactor],
    slices: &[CombineSlice],
    eval_config: &EvalConfig,
    combine_config: &CombineConfig,
    factors: Vec<CombineFactorMeta>,
    extra_factors: Vec<CombineFactorMeta>,
    shards: Vec<CombineShardFinalInput>,
    stopped: impl Fn() -> bool + Sync,
) -> Result<(String, CombineReport), CombineError> {
    finalize_combine_with_signals(
        store,
        inputs,
        extra_inputs,
        slices,
        eval_config,
        combine_config,
        factors,
        extra_factors,
        shards,
        stopped,
    )
    .map(|(scope, report, _)| (scope, report))
}

#[expect(
    clippy::too_many_arguments,
    reason = "worker variant of the same combine kernel, retaining the final OOS matrix"
)]
pub fn finalize_combine_with_signals(
    store: &mut DataEngine,
    inputs: &[CombineInputFactor],
    extra_inputs: &[CombineInputFactor],
    slices: &[CombineSlice],
    eval_config: &EvalConfig,
    combine_config: &CombineConfig,
    factors: Vec<CombineFactorMeta>,
    extra_factors: Vec<CombineFactorMeta>,
    mut shards: Vec<CombineShardFinalInput>,
    stopped: impl Fn() -> bool + Sync,
) -> Result<(String, CombineReport, Vec<f64>), CombineError> {
    let check_stop = || check_stop(&stopped);
    check_stop()?;
    combine_config.validate_for_universe(&eval_config.universe)?;
    if inputs.len() < 2 || factors.len() != inputs.len() {
        return Err(CombineError::InvalidConfig(
            "invalid combination factors metadata".into(),
        ));
    }
    let (all_inputs, columns, ts_cols) =
        resolve_unified_inputs(inputs, extra_inputs, combine_config, slices)?;
    validate_monotone_len(combine_config, inputs.len())?;
    if shards.is_empty() {
        return Err(CombineError::Data("no combination shards provided".into()));
    }
    shards.sort_by_key(|s| s.fold_start);
    let checked = all_inputs
        .iter()
        .map(|input| check_factor(&input.spec))
        .collect::<Result<Vec<_>, _>>()?;
    let plan = plan_combine_warmup(&checked, &ts_cols, combine_config)?;
    let mut fields = FieldSet::new();
    if combine_config.scope_universe.is_some() {
        fields.insert(BuiltinField::AdjVolume);
    }
    let request = eval_config.data_request(plan.load_warmup, fields)?;
    let ctx = EvalContext(store.prepare(&request)?);
    if ctx.panel().eval_start_idx < plan.required_history {
        return Err(CombineError::InsufficientHistory {
            required: plan.required_history,
            available: ctx.panel().eval_start_idx,
        });
    }
    let n = ctx.panel().securities.len();
    let obs_days = ctx.obs_dates().len();
    let history_days = plan.history_days;
    let feature_start_idx = ctx.panel().eval_start_idx - history_days;
    let dates = &ctx.dates()[feature_start_idx..];
    let scheduled = schedule_with_slices(
        history_days..history_days + obs_days,
        dates,
        combine_config,
        slices,
    );
    let expected_total_folds = scheduled.len();
    let first_oos_row = scheduled
        .first()
        .map_or(0, |(f, _)| f.pred.start - history_days);
    let seeds_len = combine_config.resolved_seeds()?.len();
    let inv_seeds = 1.0 / seeds_len as f64;
    let mut expected_fold = 0usize;
    let mut expected_oos_row = first_oos_row;
    let mut folds = Vec::with_capacity(expected_total_folds);
    let mut fold_models = Vec::with_capacity(expected_total_folds);
    let mut oos_signal = vec![f64::NAN; obs_days * n];
    let mut feature_importance: Vec<FeatureImportanceRow> = all_inputs
        .iter()
        .zip(&checked)
        .zip(&columns.is_extra)
        .map(|((inp, chk), &ext)| FeatureImportanceRow {
            factor_id: inp.id,
            name: inp.name.clone(),
            expr_hash: chk.expr_hash.clone(),
            gain: 0.0,
            gain_share: 0.0,
            split: 0.0,
            split_share: 0.0,
            active_folds: 0,
            total_folds: 0,
            mean_coef: None,
            coef_std: None,
            is_extra: ext,
        })
        .collect();
    let mut post_neut = combine_config
        .post_neutralize
        .is_some()
        .then(PostNeutralizer::default);
    let mut ema = combine_config
        .signal_ema_halflife
        .map(|h| SignalEma::new(n, h));
    for shard in shards {
        check_stop()?;
        if shard.fold_start != expected_fold
            || shard.fold_end <= shard.fold_start
            || shard.securities_count != n
            || shard.oos_row_start != expected_oos_row
            || shard.oos_row_end <= shard.oos_row_start
            || shard.oos_row_end > obs_days
            || shard.folds.len() != shard.fold_end - shard.fold_start
            || shard.fold_models.len() != shard.folds.len()
            || shard.per_fold_gain.len() != shard.folds.len()
            || shard.per_fold_split.len() != shard.folds.len()
            || shard.oos_raw_signals.len() != (shard.oos_row_end - shard.oos_row_start) * n
        {
            return Err(CombineError::Data("inconsistent combination shard".into()));
        }
        for (gain, split) in shard.per_fold_gain.iter().zip(&shard.per_fold_split) {
            if gain.len() != feature_importance.len() || split.len() != feature_importance.len() {
                return Err(CombineError::Data(
                    "shard feature importance width mismatch".into(),
                ));
            }
            for ((row, &g), &s) in feature_importance.iter_mut().zip(gain).zip(split) {
                row.active_folds += usize::from(g > 0.0);
                row.gain += g * inv_seeds;
                row.split += s * inv_seeds;
            }
        }
        let dst_start = shard.oos_row_start * n;
        let dst_end = shard.oos_row_end * n;
        oos_signal[dst_start..dst_end].copy_from_slice(&shard.oos_raw_signals);
        if post_neut.is_some() || ema.is_some() {
            let panel = ctx.panel();
            let eval_start = panel.eval_start_idx;
            for day in shard.oos_row_start..shard.oos_row_end {
                let row_slice = &mut oos_signal[day * n..(day + 1) * n];
                if let (Some(pn), Some(cfg)) =
                    (post_neut.as_mut(), combine_config.post_neutralize.as_ref())
                {
                    pn.apply_day(panel, eval_start + day, cfg, row_slice);
                }
                if let Some(ema_state) = ema.as_mut() {
                    ema_state.step_day(row_slice);
                }
            }
        }
        folds.extend(shard.folds);
        fold_models.extend(shard.fold_models);
        expected_fold = shard.fold_end;
        expected_oos_row = shard.oos_row_end;
    }
    if expected_fold != expected_total_folds || expected_oos_row != obs_days {
        return Err(CombineError::Data(
            "combination shards do not cover full OOS range".into(),
        ));
    }
    if combine_config.is_linear() {
        if fold_models.iter().any(|m| m.linear.is_none()) {
            return Err(CombineError::Data(
                "missing linear fold model in combination shard".into(),
            ));
        }
        finalize_linear_importance(&mut feature_importance, &fold_models);
    } else {
        normalize_importance_with_models(&mut feature_importance, &fold_models);
    }
    let combo_hash = combo_hash(
        &factors,
        &extra_factors,
        slices,
        combine_config,
        eval_config,
        &ctx,
    )?;
    check_stop()?;
    let mut eval =
        ctx.evaluate_signal_matrix(&oos_signal, &combo_hash, plan.inference_warmup, eval_config)?;
    ctx.record_scope_coverage(&mut eval, &oos_signal, combine_config.sampling())?;
    let oos_predicted_cells = oos_signal
        .iter()
        .filter(|signal| signal.is_finite())
        .count();
    Ok((
        ctx.panel_cache_scope(eval_config),
        CombineReport {
            combo_hash,
            factors,
            extra_factors,
            combine_config: combine_config.clone(),
            eval,
            folds,
            fold_models,
            feature_importance,
            oos_predicted_cells,
        },
        oos_signal,
    ))
}

struct PredDay {
    row: usize,
    offset: usize,
    active: Vec<(usize, usize)>,
}

struct PredBlock {
    matrix: Vec<f32>,
    sample_count: usize,
    days: Vec<PredDay>,
}

struct FoldDatasetBundle {
    x: Vec<f32>,
    y: Vec<f32>,
    w: Option<Vec<f32>>,
    g: Option<Vec<i32>>,
    day_counts: Option<Vec<usize>>,
}

struct FoldJob {
    feature_neutralize: Option<crate::FeatureNeutralizeSummary>,
    fold_index: usize,
    slice_seq: Option<usize>,
    active_indices: Option<Vec<u16>>,
    monotone_constraints: Option<Vec<i8>>,
    train_data: FoldDatasetBundle,
    valid_data: Option<FoldDatasetBundle>,
    pred_blocks: Vec<PredBlock>,
    train_samples: usize,
    valid_samples: usize,
    train_start: TradeDate,
    train_end: TradeDate,
    valid_start: Option<TradeDate>,
    valid_end: Option<TradeDate>,
    pred_start: TradeDate,
    pred_end: TradeDate,
    pool_summary: Option<crate::PoolSummary>,
    neutralize_fallbacks: usize,
}

struct FoldOutput {
    fold_summary: FoldSummary,
    snapshot: FoldModelSnapshot,
    fold_gain: Vec<f64>,
    fold_split: Vec<f64>,
    daily_fused: Vec<(usize, Vec<f64>)>,
}

struct FoldExecShared<'a> {
    pool: Option<&'a qsuite_data_engine::SamplePool>,
    feature_start_idx: usize,
    library: Option<&'a LgbmLibrary>,
    linear_params: Option<&'a qsuite_factor_types::combine::LinearTrainParams>,
    fixed_weights: Option<&'a [f64]>,
    params: &'a qsuite_lgbm::TrainParams,
    seeds: &'a [i32],
    is_ensemble: bool,
    use_unit_rank: bool,
    feature_count: usize,
    securities: usize,
    seed_concurrency: usize,
    booster_threads: usize,
}

fn resolve_fixed_weights_for_ids(
    ids: &[Option<i64>],
    combine_config: &CombineConfig,
) -> Result<Option<Vec<f64>>, CombineError> {
    let Some(linear) = &combine_config.linear else {
        return Ok(None);
    };
    if linear.method != LinearMethod::FixedWeights {
        return Ok(None);
    }
    let normalized = linear.normalized_weights().ok_or_else(|| {
        CombineError::InvalidConfig("fixed_weights requires valid positive weights".into())
    })?;
    if ids.len() != normalized.len() {
        return Err(CombineError::InvalidConfig(format!(
            "fixed_weights input count ({}) must match weights map count ({})",
            ids.len(),
            normalized.len()
        )));
    }
    let mut out = Vec::with_capacity(ids.len());
    let mut seen = std::collections::BTreeSet::new();
    for (idx, id_opt) in ids.iter().enumerate() {
        let Some(id) = id_opt else {
            return Err(CombineError::InvalidConfig(format!(
                "fixed_weights input at index {idx} is missing factor id"
            )));
        };
        if !seen.insert(*id) {
            return Err(CombineError::InvalidConfig(format!(
                "duplicate factor id #{id} in fixed_weights inputs"
            )));
        }
        let Some(&w) = normalized.get(id) else {
            return Err(CombineError::InvalidConfig(format!(
                "fixed_weights missing weight for factor #{id}"
            )));
        };
        out.push(w);
    }
    Ok(Some(out))
}

fn execute_fold_job(
    job: FoldJob,
    shared: &FoldExecShared<'_>,
    stopped: &(impl Fn() -> bool + Sync),
) -> Result<FoldOutput, CombineError> {
    check_stop(stopped)?;
    let local_features = job
        .active_indices
        .as_ref()
        .map_or(shared.feature_count, Vec::len);
    let project_vec = |local: Vec<f64>| -> Vec<f64> {
        let Some(indices) = &job.active_indices else {
            return local;
        };
        let mut full = vec![0.0_f64; shared.feature_count];
        for (&col, v) in indices.iter().zip(local) {
            full[usize::from(col)] = v;
        }
        full
    };
    if let Some(linear_params) = shared.linear_params {
        let train_ds = crate::linear::LinearDataset {
            x: &job.train_data.x,
            y: &job.train_data.y,
            base_weights: job.train_data.w.as_deref(),
            day_counts: job.train_data.day_counts.as_deref(),
        };
        let valid_ds = job
            .valid_data
            .as_ref()
            .map(|vd| crate::linear::LinearDataset {
                x: &vd.x,
                y: &vd.y,
                base_weights: vd.w.as_deref(),
                day_counts: vd.day_counts.as_deref(),
            });
        let fit = crate::linear::fit_linear_fold_with_weights(
            &train_ds,
            valid_ds.as_ref(),
            local_features,
            linear_params,
            shared.fixed_weights,
            stopped,
        )?;
        let n = shared.securities;
        let mut member_rows = vec![vec![f64::NAN; n]];
        let mut active_cols = Vec::with_capacity(n);
        let mut rank_sorter = RankSorter::default();
        let mut rank_order = Vec::new();
        let mut daily_fused = Vec::new();
        for block in &job.pred_blocks {
            let preds = crate::linear::predict_linear_matrix(
                &fit.model,
                &block.matrix,
                block.sample_count,
                local_features,
            );
            check_stop(stopped)?;
            for day in &block.days {
                member_rows[0].fill(f64::NAN);
                active_cols.clear();
                for &(local, col) in &day.active {
                    active_cols.push(col);
                    member_rows[0][col] = preds[day.offset + local];
                }
                let mut fused_row = vec![f64::NAN; n];
                fuse_day_members(
                    &member_rows,
                    &active_cols,
                    fusion_scope(shared.pool, shared.feature_start_idx + day.row, n),
                    shared.use_unit_rank,
                    &mut rank_sorter,
                    &mut rank_order,
                    &mut fused_row,
                );
                daily_fused.push((day.row, fused_row));
            }
        }
        let fold_gain = project_vec(fit.model.weights.iter().map(|w| w.abs()).collect());
        let fold_split = vec![0.0_f64; shared.feature_count];
        let selected_alpha = fit.model.selected_alpha;
        let active_features = fit.active_features;
        let snapshot = FoldModelSnapshot {
            fold_index: job.fold_index,
            pred_start: job.pred_start,
            pred_end: job.pred_end,
            best_iteration: 1,
            model_str: String::new(),
            members: Vec::new(),
            linear: Some(fit.model),
            active_input_indices: job.active_indices,
        };
        let fold_summary = FoldSummary {
            feature_neutralize: job.feature_neutralize,
            fold_index: job.fold_index,
            train_start: job.train_start,
            train_end: job.train_end,
            valid_start: job.valid_start,
            valid_end: job.valid_end,
            pred_start: job.pred_start,
            pred_end: job.pred_end,
            train_samples: job.train_samples,
            valid_samples: job.valid_samples,
            pred_samples: 0,
            pool: job.pool_summary,
            iterations_run: fit.iterations_run,
            best_iteration: 1,
            best_valid_loss: fit.best_valid_metric,
            neutralize_fallbacks: job.neutralize_fallbacks,
            member_best_iterations: Vec::new(),
            selected_alpha: (linear_params.method == LinearMethod::Regularized)
                .then_some(selected_alpha),
            active_features: Some(active_features),
            slice_seq: job.slice_seq,
        };
        return Ok(FoldOutput {
            fold_summary,
            snapshot,
            fold_gain,
            fold_split,
            daily_fused,
        });
    }
    let fold_params_owned;
    let params_ref = if let Some(mc) = job.monotone_constraints {
        let mut p = shared.params.clone();
        p.monotone_constraints = Some(mc);
        fold_params_owned = p;
        &fold_params_owned
    } else {
        shared.params
    };
    let library = shared
        .library
        .ok_or_else(|| CombineError::Data("missing LightGBM library handle".into()))?;
    let train_data = job.train_data;
    let train_ds = Dataset::build_with_library(
        library,
        &train_data.x,
        &train_data.y,
        train_data.w.as_deref(),
        train_data.g.as_deref(),
        local_features,
        params_ref,
        None,
    )?;
    drop(train_data);
    check_stop(stopped)?;
    let valid_ds = if let Some(valid_data) = job.valid_data {
        let ds = Dataset::build_with_library(
            library,
            &valid_data.x,
            &valid_data.y,
            valid_data.w.as_deref(),
            valid_data.g.as_deref(),
            local_features,
            params_ref,
            Some(&train_ds),
        )?;
        drop(valid_data);
        Some(ds)
    } else {
        None
    };
    let seed_abort = AtomicBool::new(false);
    let seed_stopped = || seed_abort.load(Ordering::Acquire) || stopped();
    let train = |seed| {
        check_stop(&seed_stopped)?;
        let result = train_one_seed(
            Arc::clone(&train_ds),
            valid_ds.clone(),
            params_ref,
            seed,
            shared.booster_threads,
            &seed_stopped,
        );
        if result.is_err() {
            seed_abort.store(true, Ordering::Release);
        }
        result
    };
    let seed_results = if shared.seed_concurrency == 1 {
        shared
            .seeds
            .iter()
            .copied()
            .map(train)
            .collect::<Result<Vec<_>, _>>()?
    } else {
        let mut results =
            qsuite_eval::evaluate_batch(shared.seeds.to_vec(), shared.seed_concurrency, train);
        // A later seed can fail while an earlier seed is still running. Preserve
        // the original failure over the resulting sibling cancellation.
        if let Some(idx) = results
            .iter()
            .position(|r| matches!(r, Err(e) if !matches!(e, CombineError::Cancelled)))
        {
            results.swap_remove(idx)?;
        }
        results.into_iter().collect::<Result<Vec<_>, _>>()?
    };
    drop(train_ds);
    drop(valid_ds);

    let mut fold_gain_local = vec![0.0_f64; local_features];
    let mut fold_split_local = vec![0.0_f64; local_features];
    let mut member_models = Vec::with_capacity(seed_results.len());
    let mut member_best_iterations = Vec::with_capacity(seed_results.len());
    let mut first_iterations_run = 0usize;
    let mut first_best_valid_loss = None;
    for (member_idx, sr) in seed_results.into_iter().enumerate() {
        for ((fg, g), (fs, s)) in fold_gain_local
            .iter_mut()
            .zip(sr.gain)
            .zip(fold_split_local.iter_mut().zip(sr.split))
        {
            *fg += g;
            *fs += s;
        }
        if member_idx == 0 {
            first_iterations_run = sr.iterations_run;
            first_best_valid_loss = sr.best_valid_loss;
        }
        member_best_iterations.push(sr.best_iteration);
        member_models.push(FoldMemberModel {
            seed: sr.seed,
            best_iteration: sr.best_iteration,
            model_str: sr.model_str,
        });
    }
    let fold_gain = project_vec(fold_gain_local);
    let fold_split = project_vec(fold_split_local);

    let archived: Vec<(usize, Booster)> = member_models
        .iter()
        .map(|m| {
            let (b, _) = Booster::load_from_string(library, &m.model_str)?;
            Ok::<_, CombineError>((m.best_iteration, b))
        })
        .collect::<Result<Vec<_>, _>>()?;

    let n = shared.securities;
    let mut member_rows: Vec<Vec<f64>> = (0..archived.len()).map(|_| vec![f64::NAN; n]).collect();
    let mut active_cols = Vec::with_capacity(n);
    let mut rank_sorter = RankSorter::default();
    let mut rank_order = Vec::new();
    let mut daily_fused = Vec::new();
    let predict_threads = Some(shared.booster_threads.max(1));

    for block in &job.pred_blocks {
        let mut all_preds = Vec::with_capacity(archived.len());
        for &(iter, ref booster) in &archived {
            all_preds.push(booster.predict_row_major_f32_with_threads(
                &block.matrix,
                block.sample_count,
                local_features,
                iter,
                predict_threads,
            )?);
            check_stop(stopped)?;
        }
        for day in &block.days {
            for mr in &mut member_rows {
                mr.fill(f64::NAN);
            }
            active_cols.clear();
            for &(local, col) in &day.active {
                active_cols.push(col);
                for (m_idx, preds) in all_preds.iter().enumerate() {
                    member_rows[m_idx][col] = preds[day.offset + local];
                }
            }
            let mut fused_row = vec![f64::NAN; n];
            fuse_day_members(
                &member_rows,
                &active_cols,
                fusion_scope(shared.pool, shared.feature_start_idx + day.row, n),
                shared.use_unit_rank,
                &mut rank_sorter,
                &mut rank_order,
                &mut fused_row,
            );
            daily_fused.push((day.row, fused_row));
        }
    }
    drop(archived);

    let first_best_iter = member_best_iterations[0];
    let snapshot = if shared.is_ensemble {
        FoldModelSnapshot {
            fold_index: job.fold_index,
            pred_start: job.pred_start,
            pred_end: job.pred_end,
            best_iteration: first_best_iter,
            model_str: String::new(),
            members: member_models,
            linear: None,
            active_input_indices: job.active_indices,
        }
    } else {
        let only = member_models.pop().expect("single seed member");
        FoldModelSnapshot {
            fold_index: job.fold_index,
            pred_start: job.pred_start,
            pred_end: job.pred_end,
            best_iteration: only.best_iteration,
            model_str: only.model_str,
            members: Vec::new(),
            linear: None,
            active_input_indices: job.active_indices,
        }
    };
    let fold_summary = FoldSummary {
        feature_neutralize: job.feature_neutralize,
        fold_index: job.fold_index,
        train_start: job.train_start,
        train_end: job.train_end,
        valid_start: job.valid_start,
        valid_end: job.valid_end,
        pred_start: job.pred_start,
        pred_end: job.pred_end,
        train_samples: job.train_samples,
        valid_samples: job.valid_samples,
        pred_samples: 0,
        pool: job.pool_summary,
        iterations_run: first_iterations_run,
        best_iteration: first_best_iter,
        best_valid_loss: first_best_valid_loss,
        neutralize_fallbacks: job.neutralize_fallbacks,
        member_best_iterations: if shared.is_ensemble {
            member_best_iterations
        } else {
            Vec::new()
        },
        selected_alpha: None,
        active_features: Some(local_features),
        slice_seq: job.slice_seq,
    };
    Ok(FoldOutput {
        fold_summary,
        snapshot,
        fold_gain,
        fold_split,
        daily_fused,
    })
}

struct SeedTrainResult {
    seed: i32,
    iterations_run: usize,
    best_iteration: usize,
    best_valid_loss: Option<f64>,
    gain: Vec<f64>,
    split: Vec<f64>,
    model_str: String,
}

fn train_one_seed(
    train_ds: Arc<Dataset>,
    valid_ds: Option<Arc<Dataset>>,
    base_params: &qsuite_lgbm::TrainParams,
    seed: i32,
    booster_threads: usize,
    stopped: &(impl Fn() -> bool + Sync),
) -> Result<SeedTrainResult, CombineError> {
    let mut member_params = base_params.clone();
    member_params.seed = seed;
    member_params.num_threads = i32::try_from(booster_threads.max(1))
        .map_err(|_| CombineError::InvalidConfig("thread count too large".into()))?;
    let (booster, summary) =
        Booster::train_on_datasets(train_ds, valid_ds, &member_params, stopped).map_err(
            |error| match error {
                qsuite_lgbm::LgbmError::Cancelled => CombineError::Cancelled,
                other => CombineError::Lgbm(other),
            },
        )?;
    let gain = booster.feature_importance(summary.best_iteration, ImportanceType::Gain)?;
    let split = booster.feature_importance(summary.best_iteration, ImportanceType::Split)?;
    let model_str = booster.save_model_to_string(summary.best_iteration)?;
    drop(booster);
    Ok(SeedTrainResult {
        seed,
        iterations_run: summary.iterations_run,
        best_iteration: summary.best_iteration,
        best_valid_loss: summary.best_valid_loss,
        gain,
        split,
        model_str,
    })
}

struct FoldRunOutput {
    panel_scope: String,
    fold_range: Range<usize>,
    oos_row_start: usize,
    oos_row_end: usize,
    securities_count: usize,
    factors: Vec<CombineFactorMeta>,
    extra_factors: Vec<CombineFactorMeta>,
    feature_importance: Vec<FeatureImportanceRow>,
    folds: Vec<FoldSummary>,
    fold_models: Vec<FoldModelSnapshot>,
    per_fold_gain: Vec<Vec<f64>>,
    per_fold_split: Vec<Vec<f64>>,
    oos_signals: Vec<f64>,
}

#[allow(clippy::too_many_arguments)]
fn run_folds_inner(
    ctx: &EvalContext<'_>,
    inputs: &[CombineInputFactor],
    all_inputs: &[CombineInputFactor],
    columns: &CombineColumns,
    ts_cols: &[usize],
    checked: Vec<CheckedFactor>,
    extra_inputs: &[CombineInputFactor],
    slices: &[CombineSlice],
    fold_index_offset: usize,
    eval_config: &EvalConfig,
    combine_config: &CombineConfig,
    library_path: Option<&Path>,
    compute_threads: Option<usize>,
    lease: &mut dyn CombineThreadLease,
    requested_fold_range: Range<usize>,
    apply_ema: bool,
    stopped: impl Fn() -> bool + Sync,
    mut on_fold: Option<&mut dyn FnMut(CombineFoldProgress)>,
    mut on_progress: Option<&mut dyn FnMut(CombineProgressEvent)>,
    options: CombineRuntimeOptions,
    scratch: Option<&dyn ScratchAdmission>,
) -> Result<FoldRunOutput, CombineError> {
    let check_stop = || check_stop(&stopped);
    check_stop()?;
    let total_feature_count = all_inputs.len();
    let plan = plan_combine_warmup(&checked, ts_cols, combine_config)?;
    let history_days = plan.history_days;
    let total_warmup = plan.required_history;
    let explicit_lgbm_threads = combine_config.lgbm.num_threads;
    let threads = compute_threads
        .unwrap_or_else(qsuite_eval::default_compute_threads)
        .max(1);
    let physical_cores = detect_physical_cores();
    let mut params = combine_config.lgbm.clone();
    if let Some(ref mut mc) = params.monotone_constraints {
        if mc.len() != inputs.len() {
            return Err(CombineError::InvalidConfig(format!(
                "monotone_constraints length ({}) must equal input factor count ({})",
                mc.len(),
                inputs.len()
            )));
        }
        // Appended extra features always carry zero monotonicity constraint.
        mc.resize(total_feature_count, 0);
    }

    let panel = ctx.panel();
    if panel.eval_start_idx < total_warmup {
        return Err(CombineError::InsufficientHistory {
            required: total_warmup,
            available: panel.eval_start_idx,
        });
    }
    let feature_start_idx = panel.eval_start_idx - history_days;
    let dates = &ctx.dates()[feature_start_idx..];
    let n = panel.securities.len();
    if n == 0 {
        return Err(CombineError::Data("market panel has no securities".into()));
    }

    let oos_start = history_days;
    let oos_end = oos_start + ctx.obs_dates().len();
    let all_scheduled = schedule_with_slices(oos_start..oos_end, dates, combine_config, slices);
    let total_folds_all = all_scheduled.len();
    if requested_fold_range.is_empty() || requested_fold_range.end > total_folds_all {
        return Err(CombineError::InvalidConfig(format!(
            "invalid fold range {}..{} for {total_folds_all} folds",
            requested_fold_range.start, requested_fold_range.end
        )));
    }
    let scheduled_pairs = &all_scheduled[requested_fold_range.clone()];
    let scheduled_folds: Vec<Fold> = scheduled_pairs
        .iter()
        .map(|(f, _)| Fold {
            train: f.train.clone(),
            valid: f.valid.clone(),
            pred: f.pred.clone(),
        })
        .collect();
    let shard_folds = scheduled_pairs.len();
    let shard_start = scheduled_folds
        .iter()
        .map(|f| f.train.start)
        .min()
        .unwrap_or(0);
    let first_pred_start = scheduled_folds[0].pred.start;
    let shard_oos_row_start = first_pred_start - oos_start;
    let shard_oos_row_end = scheduled_folds.last().unwrap().pred.end - oos_start;
    check_stop()?;

    if let Some(callback) = &mut on_progress {
        callback(CombineProgressEvent {
            done_folds: 0,
            total_folds: shard_folds,
            line: format!(
                "行情面板就绪（{n} 只证券 × {} 评估日，共 {shard_folds} 折），正在使用 {threads} 线程并行计算 {} 项入模特征...\n",
                ctx.obs_dates().len(),
                all_inputs.len()
            ),
        });
        check_stop()?;
    }

    let is_zero_param = combine_config.is_zero_param_linear();
    let pool = ctx.sample_pool_from(
        combine_config.sampling(),
        true,
        feature_start_idx + shard_start,
    )?;
    let projector = if let Some(config) = &combine_config.feature_neutralize {
        let mut work = crate::FeaturePlan::new(total_feature_count);
        for (fold, slice) in scheduled_pairs {
            let indices = if let Some((index, _)) = slice {
                columns
                    .active_columns(&slices[*index])?
                    .into_iter()
                    .map(usize::from)
                    .collect::<Vec<_>>()
            } else {
                (0..total_feature_count).collect()
            };
            for interval in std::iter::once(&fold.train).chain(fold.valid.iter()) {
                work.include(
                    feature_start_idx + interval.start..feature_start_idx + interval.end,
                    &indices,
                    false,
                )?;
            }
            work.include(
                feature_start_idx + fold.pred.start..feature_start_idx + fold.pred.end,
                &indices,
                true,
            )?;
        }
        Some(crate::FeatureProjector::new(
            Some(ctx.0),
            panel,
            config,
            work,
        )?)
    } else {
        None
    };
    let mut features = window::Features::new_for_range_with_ts_cols(
        panel,
        ctx.mask(),
        feature_start_idx,
        &checked,
        ts_cols,
        (!ts_cols.is_empty()).then(|| combine_config.resolved_ts_norm_window()),
        combine_config.effective_preprocess(),
        threads,
        pool.as_ref(),
        shard_start,
        Some(first_pred_start),
        projector,
        &stopped,
    )?
    .with_winsor_clip_sigma(combine_config.effective_winsor_clip_sigma());

    let mut factors = Vec::with_capacity(inputs.len());
    let mut extra_factors = Vec::with_capacity(extra_inputs.len());
    let mut feature_importance = Vec::with_capacity(total_feature_count);
    for (idx, ((input, chk), &ext)) in all_inputs
        .iter()
        .zip(&checked)
        .zip(&columns.is_extra)
        .enumerate()
    {
        if idx < inputs.len() {
            factors.push(CombineFactorMeta {
                id: input.id,
                name: input.name.clone(),
                expr_hash: chk.expr_hash.clone(),
                warmup_days: chk.warmup_days,
            });
        }
        if ext {
            extra_factors.push(CombineFactorMeta {
                id: input.id,
                name: input.name.clone(),
                expr_hash: chk.expr_hash.clone(),
                warmup_days: chk.warmup_days,
            });
        }
        feature_importance.push(FeatureImportanceRow {
            factor_id: input.id,
            name: input.name.clone(),
            expr_hash: chk.expr_hash.clone(),
            gain: 0.0,
            gain_share: 0.0,
            split: 0.0,
            split_share: 0.0,
            active_folds: 0,
            total_folds: 0,
            mean_coef: None,
            coef_std: None,
            is_extra: ext,
        });
    }

    let (labels, weights, fallbacks_per_row, usable) = if is_zero_param {
        (
            Vec::new(),
            None,
            vec![0usize; features.layout.rows],
            Vec::new(),
        )
    } else {
        let prepared = prepare_labels(
            &features.layout,
            panel,
            &ctx.price_history,
            combine_config,
            pool.as_ref(),
            feature_start_idx,
        );
        let labels = prepared.labels;
        let weights = prepared.weights;
        let fallbacks_per_row = prepared.fallbacks_per_row;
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
        (labels, weights, fallbacks_per_row, usable)
    };
    check_stop()?;

    let mut window = TrainingWindow::new_with_admission(
        &features.layout,
        &labels,
        weights.as_deref(),
        &scheduled_folds,
        total_feature_count,
        options.max_in_memory_bytes,
        scratch,
    )?;
    drop(labels);
    drop(weights);

    if window.on_disk()
        && let Some(callback) = &mut on_progress
    {
        callback(CombineProgressEvent {
            done_folds: 0,
            total_folds: shard_folds,
            line: format!(
                "正在填充训练临时文件，窗口上限 planned_bytes={}\n",
                window.bytes()
            ),
        });
        check_stop()?;
    }
    while features.next < first_pred_start {
        if let Some(grant) = lease.resize(total_feature_count.min(MAX_FEATURE_THREADS)) {
            features.set_threads(grant);
        }
        features.advance_window_only(first_pred_start, Some(&mut window), &stopped)?;
    }
    check_stop()?;

    let is_linear = combine_config.is_linear();
    let seeds = combine_config.resolved_seeds()?;
    let is_ranking = !is_linear && combine_config.lgbm.objective.is_ranking();
    let is_ensemble = !is_linear && seeds.len() > 1;
    let use_unit_rank = is_ensemble || combine_config.signal_ema_halflife.is_some();
    let per_fold_resident_bytes = window.bytes().max(1);
    let max_by_mem = (options.train_memory_budget_bytes / per_fold_resident_bytes).max(1);
    let max_folds = shard_folds.min(max_by_mem).min(if is_linear {
        physical_cores
    } else {
        usize::MAX
    });
    let max_seeds = if is_linear { 1 } else { seeds.len() };
    let max_booster = if is_linear {
        1
    } else if explicit_lgbm_threads > 0 {
        explicit_lgbm_threads as usize
    } else {
        physical_cores
    };
    // Re-plan once the initial feature window is ready. The pool may have
    // completed unrelated screening work since the feature lease was granted.
    let target = max_folds
        .saturating_mul(max_seeds)
        .saturating_mul(max_booster);
    let threads = lease.resize(target).unwrap_or(threads);
    let (fold_concurrency, seed_concurrency, booster_threads) = if is_linear {
        (max_folds.min(threads), 1, 1)
    } else {
        plan_fold_parallelism(
            shard_folds,
            seeds.len(),
            threads,
            physical_cores,
            explicit_lgbm_threads,
            per_fold_resident_bytes.max(1),
            options.train_memory_budget_bytes.max(1),
        )
    };
    // Keep Dataset construction and concurrent Booster threads on the same OpenMP
    // thread count so LightGBM's process-wide OMP_SET_NUM_THREADS does not jitter
    // L2 eval reduction order mid-run.
    if !is_linear {
        params.num_threads = i32::try_from(booster_threads.max(1))
            .map_err(|_| CombineError::InvalidConfig("thread count too large".into()))?;
    }

    if let Some(callback) = &mut on_progress {
        let storage = if window.on_disk() {
            "临时文件"
        } else {
            "内存"
        };
        let label = match combine_config.linear_method() {
            Some(LinearMethod::EqualRank) => "等权截面秩",
            Some(LinearMethod::WinsorZscore) => "去极值 Z-score 等权",
            Some(LinearMethod::IcIrLinear) => "滚动 IC-IR 线性",
            Some(LinearMethod::FixedWeights) => "固定权重线性",
            Some(LinearMethod::Regularized) => "正则化线性",
            None => "LightGBM",
        };
        callback(CombineProgressEvent {
            done_folds: 0,
            total_folds: shard_folds,
            line: format!(
                "首折特征与远期标签就绪，开始 {label} 滚动训练（共 {shard_folds} 折，{storage}窗口上限 {} MiB，{} 项特征需要独立的样本外计算，初始并发 {fold_concurrency} 折 × {seed_concurrency} 种子 × {booster_threads} 线程）...\n",
                window.bytes().div_ceil(1024 * 1024),
                features.extra_columns()
            ),
        });
        check_stop()?;
    }

    let oos_row_count = shard_oos_row_end - shard_oos_row_start;
    let oos_row_offset = oos_start + shard_oos_row_start;
    let mut oos_signals = vec![f64::NAN; oos_row_count * n];
    let mut folds = Vec::with_capacity(shard_folds);
    let mut fold_models = Vec::with_capacity(shard_folds);
    let mut per_fold_gain = Vec::with_capacity(shard_folds);
    let mut per_fold_split = Vec::with_capacity(shard_folds);
    let library = if is_linear {
        None
    } else {
        Some(LgbmLibrary::load(library_path)?)
    };
    let inv_seeds = 1.0 / seeds.len() as f64;
    let mut post_neut = if apply_ema {
        combine_config
            .post_neutralize
            .is_some()
            .then(PostNeutralizer::default)
    } else {
        None
    };
    let mut ema = if apply_ema {
        combine_config
            .signal_ema_halflife
            .map(|h| SignalEma::new(n, h))
    } else {
        None
    };

    let input_ids_opt: Vec<Option<i64>> = all_inputs.iter().map(|i| i.id).collect();
    let fixed_weights_vec = resolve_fixed_weights_for_ids(&input_ids_opt, combine_config)?;

    let shared = FoldExecShared {
        pool: pool.as_ref(),
        feature_start_idx,
        library: library.as_ref(),
        linear_params: combine_config.linear.as_ref(),
        fixed_weights: fixed_weights_vec.as_deref(),
        params: &params,
        seeds: &seeds,
        is_ensemble,
        use_unit_rank,
        feature_count: total_feature_count,
        securities: n,
        seed_concurrency,
        booster_threads,
    };

    let commit_fold = |mut out: FoldOutput| -> Result<(), CombineError> {
        let mut pred_samples_len = 0usize;
        for (r, mut fused_row) in out.daily_fused {
            if let (Some(pn), Some(cfg)) =
                (post_neut.as_mut(), combine_config.post_neutralize.as_ref())
            {
                pn.apply_day(panel, feature_start_idx + r, cfg, &mut fused_row);
            }
            if let Some(ema_state) = ema.as_mut() {
                ema_state.step_day(&mut fused_row);
            }
            let day_offset = (r - oos_row_offset) * n;
            for col in 0..n {
                let val = fused_row[col];
                if val.is_finite() {
                    oos_signals[day_offset + col] = val;
                    pred_samples_len += 1;
                }
            }
        }
        out.fold_summary.pred_samples = pred_samples_len;
        for ((row, &gain), &split) in feature_importance
            .iter_mut()
            .zip(&out.fold_gain)
            .zip(&out.fold_split)
        {
            row.active_folds += usize::from(gain > 0.0);
            row.gain += gain * inv_seeds;
            row.split += split * inv_seeds;
        }
        per_fold_gain.push(out.fold_gain);
        per_fold_split.push(out.fold_split);
        let done_local = folds.len() + 1;
        if let Some(callback) = on_fold.as_mut() {
            callback(CombineFoldProgress {
                done_folds: done_local,
                total_folds: shard_folds,
                fold: out.fold_summary.clone(),
            });
        }
        if let Some(callback) = &mut on_progress {
            let line = if is_linear {
                format!(
                    "Fold {done_local}/{shard_folds}  {}..{}  alpha={}  active_features={}  train_samples={} valid_samples={} {}\n",
                    out.fold_summary.pred_start,
                    out.fold_summary.pred_end,
                    out.fold_summary
                        .selected_alpha
                        .map_or_else(|| "-".into(), |a| format!("{a:.4e}")),
                    out.fold_summary.active_features.unwrap_or(0),
                    out.fold_summary.train_samples,
                    out.fold_summary.valid_samples,
                    out.fold_summary
                        .pool
                        .as_ref()
                        .filter(|p| p.days > 0)
                        .map(|p| p.log())
                        .unwrap_or_default()
                )
            } else {
                format!(
                    "Fold {done_local}/{shard_folds}  {}..{}  best_iteration={}  train_samples={} valid_samples={} {}\n",
                    out.fold_summary.pred_start,
                    out.fold_summary.pred_end,
                    out.fold_summary.best_iteration,
                    out.fold_summary.train_samples,
                    out.fold_summary.valid_samples,
                    out.fold_summary
                        .pool
                        .as_ref()
                        .map(|p| p.log())
                        .unwrap_or_default()
                )
            };
            callback(CombineProgressEvent {
                done_folds: done_local,
                total_folds: shard_folds,
                line,
            });
        }
        fold_models.push(out.snapshot);
        folds.push(out.fold_summary);
        check_stop()
    };

    let build_fold_job = |fold_index: usize,
                          fold: &Fold,
                          slice_info: Option<(usize, usize)>,
                          features: &mut window::Features<'_>,
                          window: &mut TrainingWindow,
                          stop_fn: &(dyn Fn() -> bool + Sync)|
     -> Result<FoldJob, CombineError> {
        let (slice_seq, active_indices) = if let Some((sidx, sseq)) = slice_info {
            let cols = columns.active_columns(&slices[sidx])?;
            (Some(sseq), Some(cols))
        } else {
            (None, None)
        };
        let monotone_constraints = if !is_linear {
            combine_config
                .monotone_by_factor
                .as_ref()
                .map(|mono| build_monotone_vector(mono, all_inputs, active_indices.as_deref()))
        } else {
            None
        };
        let (mut train_data, train_samples, train_start, train_end) = if fold.train.is_empty() {
            (
                FoldDatasetBundle {
                    x: Vec::new(),
                    y: Vec::new(),
                    w: None,
                    g: None,
                    day_counts: None,
                },
                0,
                dates[fold.pred.start],
                dates[fold.pred.start],
            )
        } else {
            let (train_x, train_y, train_w, train_g) = window.dataset_bundle(
                fold.train.clone(),
                fold_index,
                "training",
                is_ranking,
                stop_fn,
            )?;
            let train_samples = train_y.len();
            let train_day_counts = is_linear.then(|| window.day_counts(fold.train.clone()));
            (
                FoldDatasetBundle {
                    x: train_x,
                    y: train_y,
                    w: train_w,
                    g: train_g,
                    day_counts: train_day_counts,
                },
                train_samples,
                dates[fold.train.start],
                dates[fold.train.end - 1],
            )
        };
        if let Some(ref cols) = active_indices
            && !train_data.x.is_empty()
        {
            train_data.x =
                slice_matrix_cols(&train_data.x, train_samples, total_feature_count, cols);
        }
        check_stop()?;
        let (mut valid_data, valid_samples) = if let Some(valid_rows) = fold.valid.as_ref() {
            let (vx, vy, vw, vg) = window.dataset_bundle(
                valid_rows.clone(),
                fold_index,
                "validation",
                is_ranking,
                stop_fn,
            )?;
            let vcount = vy.len();
            let vday_counts = is_linear.then(|| window.day_counts(valid_rows.clone()));
            (
                Some(FoldDatasetBundle {
                    x: vx,
                    y: vy,
                    w: vw,
                    g: vg,
                    day_counts: vday_counts,
                }),
                vcount,
            )
        } else {
            (None, 0)
        };
        if let (Some(cols), Some(vd)) = (&active_indices, valid_data.as_mut())
            && !vd.x.is_empty()
        {
            vd.x = slice_matrix_cols(&vd.x, valid_samples, total_feature_count, cols);
        }
        let (train_samples, valid_samples) =
            if combine_config.feature_neutralize.is_some() && !fold.train.is_empty() {
                let width = active_indices
                    .as_ref()
                    .map_or(total_feature_count, Vec::len);
                train_data.retain_usable(width, fold_index, "training")?;
                if let Some(valid) = &mut valid_data {
                    valid.retain_usable(width, fold_index, "validation")?;
                }
                (
                    train_data.y.len(),
                    valid_data.as_ref().map_or(0, |v| v.y.len()),
                )
            } else {
                (train_samples, valid_samples)
            };
        let mut pred_blocks = Vec::new();
        while features.next < fold.pred.end {
            let block = features.advance(fold.pred.end, Some(window), stop_fn)?;
            let samples = block.samples.clone();
            let raw_matrix = block.matrix(samples.clone());
            let matrix = if let Some(ref cols) = active_indices {
                slice_matrix_cols(&raw_matrix, samples.len(), total_feature_count, cols)
            } else {
                raw_matrix
            };
            let mut days = Vec::with_capacity(block.rows.len());
            let mut offset = 0usize;
            for r in block.rows.clone() {
                let day_samples = features.layout.samples(r..r + 1);
                let len = day_samples.len();
                let mut active = Vec::with_capacity(len);
                for (local, &cell) in features.layout.sample_cells[day_samples].iter().enumerate() {
                    if score_cell(
                        pool.as_ref(),
                        cell + feature_start_idx * n,
                        &matrix,
                        offset + local,
                        active_indices
                            .as_ref()
                            .map_or(total_feature_count, Vec::len),
                        combine_config.feature_neutralize.is_some(),
                    ) {
                        active.push((local, cell % n));
                    }
                }
                days.push(PredDay {
                    row: r,
                    offset,
                    active,
                });
                offset += len;
            }
            pred_blocks.push(PredBlock {
                matrix,
                sample_count: samples.len(),
                days,
            });
        }
        let neutralize_fallbacks: usize = fold
            .train
            .clone()
            .chain(fold.valid.clone().into_iter().flatten())
            .map(|r| fallbacks_per_row[r])
            .sum();
        // Pool presence records sampling. Zero-parameter folds have no label
        // days to summarize, but still apply the pool to predictions.
        let pool_summary = pool.as_ref().map(|p| {
            p.summary(
                feature_start_idx,
                fold.train.clone(),
                fold.valid.clone(),
                &usable,
            )
        });
        Ok(FoldJob {
            feature_neutralize: features
                .projector
                .as_mut()
                .map(crate::FeatureProjector::take_summary)
                .transpose()?,
            fold_index,
            slice_seq,
            active_indices,
            monotone_constraints,
            train_data,
            valid_data,
            pred_blocks,
            train_samples,
            valid_samples,
            train_start,
            train_end,
            valid_start: fold.valid.as_ref().map(|rows| dates[rows.start]),
            valid_end: fold.valid.as_ref().map(|rows| dates[rows.end - 1]),
            pred_start: dates[fold.pred.start],
            pred_end: dates[fold.pred.end - 1],
            pool_summary,
            neutralize_fallbacks,
        })
    };

    FoldBudget {
        max_folds,
        seeds: max_seeds,
        booster_threads,
        threads,
    }
    .run(
        shard_folds,
        lease,
        &stopped,
        |idx, available| {
            let (fold, slice) = &scheduled_pairs[idx];
            features.set_threads(available);
            build_fold_job(
                fold_index_offset + requested_fold_range.start + idx,
                fold,
                *slice,
                &mut features,
                &mut window,
                &stopped,
            )
        },
        |job, seed_concurrency, cancelled| {
            let plan = FoldExecShared {
                seed_concurrency,
                ..shared
            };
            execute_fold_job(job, &plan, &cancelled)
        },
        commit_fold,
    )?;

    if let (Some(projector), Some(callback)) = (features.projector.as_ref(), on_progress.as_mut()) {
        callback(CombineProgressEvent {
            done_folds: shard_folds,
            total_folds: shard_folds,
            line: format!("{}\n", projector.work_log()),
        });
    }
    drop(window);
    drop(features);

    Ok(FoldRunOutput {
        panel_scope: ctx.panel_cache_scope(eval_config),
        fold_range: requested_fold_range,
        oos_row_start: shard_oos_row_start,
        oos_row_end: shard_oos_row_end,
        securities_count: n,
        factors,
        extra_factors,
        feature_importance,
        folds,
        fold_models,
        per_fold_gain,
        per_fold_split,
        oos_signals,
    })
}

#[allow(clippy::too_many_arguments)]
fn run_inner<L: CombineThreadLease>(
    store: &mut DataEngine,
    inputs: &[CombineInputFactor],
    extra_inputs: &[CombineInputFactor],
    slices: &[CombineSlice],
    fold_index_offset: usize,
    eval_config: &EvalConfig,
    combine_config: &CombineConfig,
    library_path: Option<&Path>,
    acquire: impl FnOnce() -> Result<(Option<usize>, L), CombineError>,
    stopped: impl Fn() -> bool + Sync,
    on_fold: Option<&mut dyn FnMut(CombineFoldProgress)>,
    on_progress: Option<&mut dyn FnMut(CombineProgressEvent)>,
    options: CombineRuntimeOptions,
    scratch: Option<&dyn ScratchAdmission>,
) -> Result<(String, CombineReport, Vec<f64>), CombineError> {
    let check_stop = || check_stop(&stopped);
    check_stop()?;
    combine_config.validate_for_universe(&eval_config.universe)?;
    if combine_config.preprocess == FeaturePreprocess::TsZscore
        || combine_config.label_mode == LabelMode::VolScaledReturn
    {
        return Err(CombineError::InvalidConfig(
            "ts_zscore and vol_scaled_return require crypto time-series combine (run_time_series_combine)".into(),
        ));
    }
    if inputs.len() < 2 {
        return Err(CombineError::InvalidConfig(
            "at least two input factors are required".into(),
        ));
    }
    let (all_inputs, columns, ts_cols) =
        resolve_unified_inputs(inputs, extra_inputs, combine_config, slices)?;
    validate_monotone_len(combine_config, inputs.len())?;
    let checked = all_inputs
        .iter()
        .map(|input| check_factor(&input.spec))
        .collect::<Result<Vec<_>, _>>()?;
    let plan = plan_combine_warmup(&checked, &ts_cols, combine_config)?;
    let history_days = plan.history_days;
    let mut request = eval_config.data_request(
        plan.load_warmup,
        combine_fields_with_extra(&checked, &[], combine_config),
    )?;
    request
        .sim_context
        .as_mut()
        .expect("evaluation request")
        .history_days = Some(history_days);
    let ctx = EvalContext(store.prepare(&request)?);
    check_stop()?;
    if ctx.panel().eval_start_idx < plan.required_history {
        return Err(CombineError::InsufficientHistory {
            required: plan.required_history,
            available: ctx.panel().eval_start_idx,
        });
    }
    let (compute_threads, mut lease) = acquire()?;
    let feature_start_idx = ctx.panel().eval_start_idx - history_days;
    let dates = &ctx.dates()[feature_start_idx..];
    let total_folds = schedule_with_slices(
        history_days..history_days + ctx.obs_dates().len(),
        dates,
        combine_config,
        slices,
    )
    .len();
    if total_folds == 0 {
        return Err(CombineError::Data(
            "no walk-forward folds overlap active rolling factor set slices".into(),
        ));
    }
    let mut out = run_folds_inner(
        &ctx,
        inputs,
        &all_inputs,
        &columns,
        &ts_cols,
        checked,
        extra_inputs,
        slices,
        fold_index_offset,
        eval_config,
        combine_config,
        library_path,
        compute_threads,
        &mut lease,
        0..total_folds,
        true,
        stopped,
        on_fold,
        on_progress,
        options,
        scratch,
    )?;
    let obs_days = ctx.obs_dates().len();
    let n = out.securities_count;
    let full_oos = if out.oos_row_start == 0 && out.oos_row_end == obs_days {
        out.oos_signals
    } else {
        let mut padded = vec![f64::NAN; obs_days * n];
        padded[out.oos_row_start * n..out.oos_row_end * n].copy_from_slice(&out.oos_signals);
        padded
    };
    if combine_config.is_linear() {
        finalize_linear_importance(&mut out.feature_importance, &out.fold_models);
    } else {
        normalize_importance_with_models(&mut out.feature_importance, &out.fold_models);
    }
    let combo_hash = combo_hash(
        &out.factors,
        &out.extra_factors,
        slices,
        combine_config,
        eval_config,
        &ctx,
    )?;
    let mut eval =
        ctx.evaluate_signal_matrix(&full_oos, &combo_hash, plan.inference_warmup, eval_config)?;
    ctx.record_scope_coverage(&mut eval, &full_oos, combine_config.sampling())?;
    let oos_predicted_cells = full_oos.iter().filter(|signal| signal.is_finite()).count();
    Ok((
        out.panel_scope,
        CombineReport {
            combo_hash,
            factors: out.factors,
            extra_factors: out.extra_factors,
            combine_config: combine_config.clone(),
            eval,
            folds: out.folds,
            fold_models: out.fold_models,
            feature_importance: out.feature_importance,
            oos_predicted_cells,
        },
        full_oos,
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

fn validate_replay_projection(
    projection: &crate::Projection,
    universe: &UniverseSpec,
) -> Result<(), CombineError> {
    if projection.preprocess == FeaturePreprocess::TsZscore {
        return Err(CombineError::InvalidConfig(
            "ts_zscore is not supported for cross-sectional combine replay".into(),
        ));
    }
    if let Some(cfg) = &projection.feature_neutralize {
        cfg.validate_universe(&universe.to_string())?;
    }
    if let Some(pn) = &projection.post_neutralize {
        pn.validate_for_universe(universe)?;
    }
    Ok(())
}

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
    let projection: crate::Projection = preprocess.into();
    validate_replay_projection(&projection, universe)?;
    let warmup = combine_inference_warmup_for_projection(
        &checked,
        &projection.ts_zscore_col_indices,
        projection.ts_norm_window,
        projection.post_neutralize.as_ref(),
    );
    let earliest_model = fold_models.iter().map(|m| m.pred_start).min().unwrap();
    let extend_for_ema = projection.signal_ema_halflife.is_some() && earliest_model < start;
    let view = store.prepare(&DataRequest {
        eval_start: if extend_for_ema {
            earliest_model
        } else {
            start
        },
        eval_end: Some(end),
        warmup_days: warmup,
        universe: qsuite_factor_types::combine::projection_universe(
            universe,
            projection
                .sampling
                .as_ref()
                .and_then(|s| s.scope_universe.as_deref()),
        ),
        benchmark,
        min_list_days,
        fields: combine_fields_for_projection(
            &checked,
            projection.post_neutralize.as_ref(),
            projection.feature_neutralize.as_ref(),
        ),
        sim_context: None,
    })?;
    let target_first = if extend_for_ema {
        let dates = view.panel_view().cn_a_dates();
        let idx = dates.partition_point(|&d| d < start);
        dates.get(idx.saturating_sub(1)).copied()
    } else {
        None
    };
    let mut signals = predict_on_view_for_window(
        view,
        start,
        projection,
        &checked,
        fold_models,
        library_path,
        compute_threads,
        || stop.load(Ordering::Acquire),
        None,
    )?;
    if let Some(first_date) = target_first {
        signals.retain(|&date, _| date >= first_date);
    }
    Ok(signals)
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
    on_progress: Option<&mut dyn FnMut(usize, usize)>,
) -> Result<Signals, CombineError> {
    predict_on_view_for_window(
        view,
        view.start,
        preprocess,
        checked,
        fold_models,
        library_path,
        compute_threads,
        stopped,
        on_progress,
    )
}

/// `requested_start` is the original evaluation start, before extending the
/// view to replay the EMA from the first prediction fold.
#[expect(
    clippy::too_many_arguments,
    reason = "replay needs the requested window as well as the model and runtime options"
)]
pub fn predict_on_view_for_window(
    view: &DataView,
    requested_start: TradeDate,
    preprocess: impl Into<crate::Projection>,
    checked: &[CheckedFactor],
    fold_models: &[FoldModelSnapshot],
    library_path: Option<&Path>,
    compute_threads: Option<usize>,
    stopped: impl Fn() -> bool + Sync,
    mut on_progress: Option<&mut dyn FnMut(usize, usize)>,
) -> Result<Signals, CombineError> {
    check_stop(&stopped)?;
    let projection = preprocess.into();
    validate_replay_projection(&projection, &view.universe)?;
    if checked.len() < 2 || fold_models.is_empty() {
        return Err(CombineError::InvalidConfig(
            "prediction requires two inputs and a fold model".into(),
        ));
    }
    let total_feature_count = checked.len();
    let panel = view.panel_view();
    let mask = view.mask();
    let first = panel.eval_start_idx;
    let dates = if view.sim_context.is_some() {
        view.obs_dates()
    } else {
        &view.dates()[first..]
    };
    validate_fold_models(fold_models)?;
    for fold in fold_models {
        if let Some(indices) = &fold.active_input_indices
            && indices
                .iter()
                .any(|&idx| usize::from(idx) >= total_feature_count)
        {
            return Err(CombineError::InvalidConfig(format!(
                "fold {} active_input_indices exceeds feature count ({total_feature_count})",
                fold.fold_index
            )));
        }
    }
    let mut models: Vec<_> = fold_models.iter().collect();
    models.sort_by_key(|model| model.pred_start);
    let is_linear = models[0].linear.is_some();
    let library = if is_linear {
        None
    } else {
        Some(LgbmLibrary::load(library_path)?)
    };
    if panel.securities.is_empty() {
        return Ok(dates.iter().map(|&date| (date, Vec::new())).collect());
    }

    let threads = compute_threads
        .unwrap_or_else(qsuite_eval::default_compute_threads)
        .max(1);
    // Extending the view to T also loads T-1 (or more for decay). These
    // extra rows warm up expressions but cannot contribute to the EMA.
    let first_model_row = if projection.signal_ema_halflife.is_some()
        && view.start == models[0].pred_start
        && view.start < requested_start
    {
        first + dates.partition_point(|&date| date < view.start)
    } else {
        first
    };
    let pool = view.sample_pool_from(projection.sampling, false, first_model_row)?;
    let folds: Vec<_> = models
        .iter()
        .map(|model| (model.pred_start, model.pred_end))
        .collect();
    let projector = if let Some(config) = &projection.feature_neutralize {
        let mut work = crate::FeaturePlan::new(total_feature_count);
        for (r, &date) in dates.iter().enumerate() {
            let indices = models[select_fold_index(&folds, date)]
                .active_input_indices
                .as_ref()
                .map(|v| v.iter().copied().map(usize::from).collect::<Vec<_>>())
                .unwrap_or_else(|| (0..total_feature_count).collect());
            work.include(first + r..first + r + 1, &indices, true)?;
        }
        Some(crate::FeatureProjector::new(
            Some(view),
            panel,
            config,
            work,
        )?)
    } else {
        None
    };
    let mut features = Features::new_with_ts_cols(
        panel,
        mask,
        first,
        checked,
        &projection.ts_zscore_col_indices,
        projection.ts_norm_window,
        projection.preprocess,
        threads,
        pool.as_ref(),
        projector,
    )?
    .with_winsor_clip_sigma(projection.winsor_clip_sigma);
    let is_ensemble = !is_linear && !models[0].members.is_empty();
    let use_unit_rank = is_ensemble || projection.signal_ema_halflife.is_some();
    let n = panel.securities.len();
    let mut post_neut = projection
        .post_neutralize
        .is_some()
        .then(PostNeutralizer::default);
    let mut ema = projection.signal_ema_halflife.map(|h| SignalEma::new(n, h));
    let ema_start = if ema.is_some() && dates.iter().any(|&d| d >= models[0].pred_start) {
        Some(models[0].pred_start)
    } else {
        None
    };
    let mut rank_sorter = RankSorter::default();
    let mut rank_order = Vec::new();
    let member_count = if is_linear {
        1
    } else {
        models[0].member_models().len()
    };
    let mut member_rows: Vec<Vec<f64>> = (0..member_count).map(|_| vec![f64::NAN; n]).collect();
    let mut active_cols = Vec::with_capacity(n);
    let mut fused_row = vec![f64::NAN; n];
    let mut boosters: Vec<Option<Vec<(usize, Booster)>>> = Vec::with_capacity(models.len());
    boosters.resize_with(models.len(), || None);
    let mut signals = BTreeMap::new();
    while features.next < dates.len() {
        let block = features.advance(dates.len(), None, &stopped)?;
        let mut r = block.rows.start;
        while r < block.rows.end {
            check_stop(&stopped)?;
            if features.layout.samples(r..r + 1).is_empty() {
                if let Some(ema_state) = ema.as_mut()
                    && ema_start.is_none_or(|s| dates[r] >= s)
                {
                    fused_row.fill(f64::NAN);
                    ema_state.step_day(&mut fused_row);
                }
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
            let raw_matrix = block.matrix(batch_samples.clone());
            let (matrix, local_features) = if let Some(indices) = &snapshot.active_input_indices {
                (
                    slice_matrix_cols(
                        &raw_matrix,
                        batch_samples.len(),
                        total_feature_count,
                        indices,
                    ),
                    indices.len(),
                )
            } else {
                (raw_matrix, total_feature_count)
            };
            let mut all_scores = if let Some(linear_model) = &snapshot.linear {
                vec![crate::linear::predict_linear_matrix(
                    linear_model,
                    &matrix,
                    batch_samples.len(),
                    local_features,
                )]
            } else {
                let lib = library
                    .as_ref()
                    .ok_or_else(|| CombineError::Data("missing LightGBM library handle".into()))?;
                let member_boosters = match &mut boosters[fold_idx] {
                    Some(list) => list,
                    slot => {
                        let loaded = snapshot
                            .member_models()
                            .into_iter()
                            .map(|(_, best_iter, model_str)| {
                                let (b, _) = Booster::load_from_string(lib, model_str)?;
                                Ok::<_, CombineError>((best_iter, b))
                            })
                            .collect::<Result<Vec<_>, _>>()?;
                        slot.insert(loaded)
                    }
                };
                let mut scores = Vec::with_capacity(member_boosters.len());
                for &(best_iter, ref booster) in member_boosters.iter() {
                    scores.push(booster.predict_row_major_f32_with_threads(
                        &matrix,
                        batch_samples.len(),
                        local_features,
                        best_iter,
                        Some(threads),
                    )?);
                    check_stop(&stopped)?;
                }
                scores
            };
            check_stop(&stopped)?;
            let _ = &mut all_scores;
            let mut offset = 0usize;
            for (row, &date) in dates.iter().enumerate().take(r_end).skip(r) {
                let day_samples = features.layout.samples(row..row + 1);
                let len = day_samples.len();
                let daily = if len == 0 {
                    if let Some(ema_state) = ema.as_mut()
                        && ema_start.is_none_or(|s| date >= s)
                    {
                        fused_row.fill(f64::NAN);
                        ema_state.step_day(&mut fused_row);
                    }
                    Vec::new()
                } else {
                    for mr in &mut member_rows {
                        mr.fill(f64::NAN);
                    }
                    active_cols.clear();
                    for (local, &cell) in
                        features.layout.sample_cells[day_samples].iter().enumerate()
                    {
                        let col = cell % n;
                        if score_cell(
                            pool.as_ref(),
                            cell + first * n,
                            &matrix,
                            offset + local,
                            local_features,
                            projection.feature_neutralize.is_some(),
                        ) {
                            active_cols.push(col);
                            for (m_idx, scores) in all_scores.iter().enumerate() {
                                member_rows[m_idx][col] = scores[offset + local];
                            }
                        }
                    }
                    offset += len;
                    fuse_day_members(
                        &member_rows,
                        &active_cols,
                        fusion_scope(pool.as_ref(), first + row, n),
                        use_unit_rank,
                        &mut rank_sorter,
                        &mut rank_order,
                        &mut fused_row,
                    );
                    if let (Some(pn), Some(cfg)) =
                        (post_neut.as_mut(), projection.post_neutralize.as_ref())
                    {
                        pn.apply_day(panel, first + row, cfg, &mut fused_row);
                    }
                    if let Some(ema_state) = ema.as_mut()
                        && ema_start.is_none_or(|s| date >= s)
                    {
                        ema_state.step_day(&mut fused_row);
                    }
                    (0..n)
                        .filter_map(|col| {
                            let val = fused_row[col];
                            val.is_finite()
                                .then_some((panel.securities[col].security_id, val))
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

/// Strictly causal cross-sectional fusion of precomputed leg signals (`expr` / `lgbm` / `linear` / `gru`)
/// using a linear `FoldModelSnapshot` (used for multi-leg `fixed_weights` meta-combine).
pub fn predict_precomputed_legs_on_view(
    view: &DataView,
    preprocess: impl Into<crate::Projection>,
    leg_signals: &[&Signals],
    fold_models: &[FoldModelSnapshot],
    stopped: impl Fn() -> bool + Sync,
) -> Result<Signals, CombineError> {
    predict_legs(
        view,
        preprocess.into(),
        leg_signals,
        fold_models,
        stopped,
        &mut None,
    )
}

fn predict_legs(
    view: &DataView,
    projection: crate::Projection,
    leg_signals: &[&Signals],
    fold_models: &[FoldModelSnapshot],
    stopped: impl Fn() -> bool + Sync,
    summary: &mut Option<crate::FeatureNeutralizeSummary>,
) -> Result<Signals, CombineError> {
    check_stop(&stopped)?;
    validate_replay_projection(&projection, &view.universe)?;
    let leg_count = leg_signals.len();
    if leg_count < 2 || fold_models.is_empty() {
        return Err(CombineError::InvalidConfig(
            "multi-leg prediction requires at least two leg signals and a fold model".into(),
        ));
    }
    validate_fold_models(fold_models)?;
    let mut models: Vec<_> = fold_models.iter().collect();
    models.sort_by_key(|m| m.pred_start);
    for m in &models {
        let Some(linear) = &m.linear else {
            return Err(CombineError::InvalidConfig(
                "multi-leg prediction requires linear fold models".into(),
            ));
        };
        if linear.weights.len() != leg_count {
            return Err(CombineError::InvalidConfig(format!(
                "linear fold weight length ({}) does not match leg count ({leg_count})",
                linear.weights.len()
            )));
        }
    }
    let panel = view.panel_view();
    let mask = view.mask();
    let first = panel.eval_start_idx;
    let dates = if view.sim_context.is_some() {
        view.obs_dates()
    } else {
        &view.dates()[first..]
    };
    let n = panel.securities.len();
    if n == 0 {
        return Ok(dates.iter().map(|&date| (date, Vec::new())).collect());
    }
    let sec_to_col: HashMap<SecurityId, usize> = panel
        .securities
        .iter()
        .enumerate()
        .map(|(col, sec)| (sec.security_id, col))
        .collect();
    let pool = view.sample_pool(projection.sampling, false)?;
    let folds: Vec<_> = models.iter().map(|m| (m.pred_start, m.pred_end)).collect();
    let use_unit_rank = projection.signal_ema_halflife.is_some();
    let mut post_neut = projection
        .post_neutralize
        .is_some()
        .then(PostNeutralizer::default);
    let mut ema = projection.signal_ema_halflife.map(|h| SignalEma::new(n, h));
    let ema_start = if ema.is_some() && dates.iter().any(|&d| d >= models[0].pred_start) {
        Some(models[0].pred_start)
    } else {
        None
    };
    let mut rank_sorter = RankSorter::default();
    let mut rank_order = Vec::new();
    let mut member_rows = vec![vec![f64::NAN; n]];
    let mut active_cols = Vec::with_capacity(n);
    let mut day_cols = Vec::with_capacity(n);
    let mut fused_row = vec![f64::NAN; n];
    let mut projector = if let Some(config) = projection.feature_neutralize.as_ref() {
        let mut plan = crate::FeaturePlan::new(leg_count);
        plan.include(
            first..first + dates.len(),
            &(0..leg_count).collect::<Vec<_>>(),
            true,
        )?;
        Some(crate::FeatureProjector::new(
            Some(view),
            panel,
            config,
            plan,
        )?)
    } else {
        None
    };
    let mut leg_buf = vec![vec![f64::NAN; n]; leg_count];
    let mut base = vec![false; n];
    let reported = vec![true; leg_count];
    let mut section = Vec::with_capacity(n);
    let mut feat_row = vec![f64::NAN; leg_count];
    let mut signals = BTreeMap::new();

    for (r, &date) in dates.iter().enumerate() {
        check_stop(&stopped)?;
        let abs_row = first + r;
        day_cols.clear();
        if projector.is_some() {
            qsuite_factor::fill_base_investable_row(panel, mask, abs_row, &mut base);
        } else {
            base.copy_from_slice(mask.row(abs_row));
        }
        for (col, &included) in base.iter().enumerate() {
            if included {
                day_cols.push(col);
            }
        }
        if day_cols.is_empty() {
            if let Some(ema_state) = ema.as_mut()
                && ema_start.is_none_or(|s| date >= s)
            {
                fused_row.fill(f64::NAN);
                ema_state.step_day(&mut fused_row);
            }
            signals.insert(date, Vec::new());
            continue;
        }
        for leg in &mut leg_buf {
            leg.fill(f64::NAN);
        }
        let ref_row = pool
            .as_ref()
            .and_then(|p| p.reference())
            .map(|members| &members[abs_row * n..(abs_row + 1) * n]);
        for (j, leg_map) in leg_signals.iter().enumerate() {
            let Some(daily) = leg_map.get(&date) else {
                continue;
            };
            section.clear();
            for &(sec, val) in daily {
                if !val.is_finite() {
                    continue;
                }
                if let Some(&col) = sec_to_col.get(&sec)
                    && base[col]
                {
                    section.push((col, val));
                }
            }
            if section.is_empty() {
                continue;
            }
            if let Some(ref_mask) = ref_row {
                preprocess::preprocess_section_with_sigma(
                    &mut section,
                    projection.preprocess,
                    projection.winsor_clip_sigma,
                    Some(&|col| ref_mask[col]),
                );
            } else {
                preprocess::preprocess_section_with_sigma(
                    &mut section,
                    projection.preprocess,
                    projection.winsor_clip_sigma,
                    None,
                );
            }
            for &(col, val) in &section {
                leg_buf[j][col] = val;
            }
        }
        if let Some(transform) = &mut projector {
            transform.apply(
                panel,
                abs_row,
                ref_row.unwrap_or(&base),
                &mut leg_buf,
                &reported,
            )?;
        }
        let fold_idx = select_fold_index(&folds, date);
        let linear = models[fold_idx]
            .linear
            .as_ref()
            .expect("validated linear fold model");
        member_rows[0].fill(f64::NAN);
        active_cols.clear();
        for &col in &day_cols {
            if pool.as_ref().is_none_or(|p| p.predicts(abs_row * n + col)) {
                for j in 0..leg_count {
                    feat_row[j] = leg_buf[j][col];
                }
                if projector.is_some() && !feat_row.iter().any(|v| v.is_finite()) {
                    continue;
                }
                let pred = crate::linear::predict_linear_row_f64(linear, &feat_row);
                member_rows[0][col] = pred;
                active_cols.push(col);
            }
        }
        fuse_day_members(
            &member_rows,
            &active_cols,
            fusion_scope(pool.as_ref(), abs_row, n),
            use_unit_rank,
            &mut rank_sorter,
            &mut rank_order,
            &mut fused_row,
        );
        if let (Some(pn), Some(cfg)) = (post_neut.as_mut(), projection.post_neutralize.as_ref()) {
            pn.apply_day(panel, abs_row, cfg, &mut fused_row);
        }
        if let Some(ema_state) = ema.as_mut()
            && ema_start.is_none_or(|s| date >= s)
        {
            ema_state.step_day(&mut fused_row);
        }
        let mut row_out = Vec::with_capacity(active_cols.len());
        for (col, &val) in fused_row.iter().enumerate() {
            if val.is_finite() {
                row_out.push((panel.securities[col].security_id, val));
            }
        }
        signals.insert(date, row_out);
    }
    *summary = projector
        .as_mut()
        .map(crate::FeatureProjector::take_summary)
        .transpose()?;
    Ok(signals)
}

/// Runs zero-training fixed-weights cross-sectional meta-combine over precomputed leg signals
/// and evaluates the fused OOS signal matrix on `ctx`.
pub fn run_precomputed_fixed_weights(
    ctx: &EvalContext,
    eval_config: &EvalConfig,
    combine_config: &CombineConfig,
    factors: Vec<CombineFactorMeta>,
    leg_signals: &[&Signals],
    fold_index_offset: usize,
    stopped: impl Fn() -> bool + Sync,
) -> Result<(String, CombineReport), CombineError> {
    run_fixed_weights_with_signals(
        ctx,
        eval_config,
        combine_config,
        factors,
        leg_signals,
        fold_index_offset,
        stopped,
    )
    .map(|(scope, report, _)| (scope, report))
}

pub fn run_fixed_weights_with_signals(
    ctx: &EvalContext,
    eval_config: &EvalConfig,
    combine_config: &CombineConfig,
    factors: Vec<CombineFactorMeta>,
    leg_signals: &[&Signals],
    fold_index_offset: usize,
    stopped: impl Fn() -> bool + Sync,
) -> Result<(String, CombineReport, Vec<f64>), CombineError> {
    check_stop(&stopped)?;
    combine_config.validate_for_universe(&eval_config.universe)?;
    if !combine_config.is_fixed_weights() {
        return Err(CombineError::InvalidConfig(
            "run_precomputed_fixed_weights requires linear.method=fixed_weights".into(),
        ));
    }
    if factors.len() < 2 || factors.len() != leg_signals.len() {
        return Err(CombineError::InvalidConfig(
            "fixed_weights requires at least 2 matching factors and leg signals".into(),
        ));
    }
    let obs_dates = ctx.obs_dates();
    if obs_dates.is_empty() {
        return Err(CombineError::Data("no observation dates available".into()));
    }
    let linear_params = combine_config
        .linear
        .as_ref()
        .expect("fixed_weights has linear");
    let ids: Vec<Option<i64>> = factors.iter().map(|f| f.id).collect();
    let weights = resolve_fixed_weights_for_ids(&ids, combine_config)?
        .ok_or_else(|| CombineError::InvalidConfig("missing resolved fixed_weights".into()))?;
    let fit = crate::linear::make_fixed_weight_model(
        weights,
        linear_params.min_valid_feature_ratio,
        linear_params.missing_policy,
    )?;
    let pred_start = obs_dates[0];
    let pred_end = *obs_dates.last().expect("non-empty obs_dates");
    let snapshot = FoldModelSnapshot {
        fold_index: fold_index_offset,
        pred_start,
        pred_end,
        best_iteration: 1,
        model_str: String::new(),
        members: Vec::new(),
        linear: Some(fit.model),
        active_input_indices: None,
    };
    let fold_models = vec![snapshot];
    let mut feature_neutralize = None;
    let signals = predict_legs(
        ctx.0,
        combine_config.projection(),
        leg_signals,
        &fold_models,
        &stopped,
        &mut feature_neutralize,
    )?;
    let oos_predicted_cells: usize = signals.values().map(Vec::len).sum();
    let oos_values = signal_matrix(ctx, signals);
    let combo_hash = combo_hash(&factors, &[], &[], combine_config, eval_config, ctx)?;
    let warmup = factors
        .iter()
        .map(|f| f.warmup_days)
        .max()
        .unwrap_or(0)
        .max(
            combine_config
                .post_neutralize
                .as_ref()
                .map_or(0, |p| p.warmup_days()),
        );
    let eval = ctx.evaluate_signal_matrix(&oos_values, &combo_hash, warmup, eval_config)?;
    let mut feature_importance: Vec<FeatureImportanceRow> = factors
        .iter()
        .map(|f| FeatureImportanceRow {
            factor_id: f.id,
            name: f.name.clone(),
            expr_hash: f.expr_hash.clone(),
            gain: 0.0,
            gain_share: 0.0,
            split: 0.0,
            split_share: 0.0,
            active_folds: 0,
            total_folds: 0,
            mean_coef: None,
            coef_std: None,
            is_extra: false,
        })
        .collect();
    finalize_linear_importance(&mut feature_importance, &fold_models);
    let folds = vec![FoldSummary {
        feature_neutralize,
        fold_index: fold_index_offset,
        train_start: pred_start,
        train_end: pred_start,
        valid_start: None,
        valid_end: None,
        pred_start,
        pred_end,
        train_samples: 0,
        valid_samples: 0,
        pred_samples: oos_predicted_cells,
        pool: None,
        iterations_run: 1,
        best_iteration: 1,
        best_valid_loss: None,
        neutralize_fallbacks: 0,
        member_best_iterations: Vec::new(),
        selected_alpha: None,
        active_features: Some(fit.active_features),
        slice_seq: None,
    }];
    Ok((
        ctx.panel_cache_scope(eval_config),
        CombineReport {
            combo_hash,
            factors,
            extra_factors: Vec::new(),
            combine_config: combine_config.clone(),
            eval,
            folds,
            fold_models,
            feature_importance,
            oos_predicted_cells,
        },
        oos_values,
    ))
}

pub fn signal_matrix(
    context: &EvalContext,
    signals: impl std::borrow::Borrow<Signals>,
) -> Vec<f64> {
    let signals = signals.borrow();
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
    let dates = &view.dates()[first..];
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

/// Runs walk-forward LightGBM factor combination for crypto / CTA time-series panels.
pub fn run_time_series_combine(
    view: &qsuite_data_engine::CryptoDataView,
    factors: &[CombineInputFactor],
    combine_config: &CombineConfig,
    eval_config: &qsuite_eval::TimeSeriesEvalConfig,
    library_path: Option<&Path>,
    stop: &AtomicBool,
) -> Result<TsCombineReport, CombineError> {
    run_time_series_combine_with_threads(
        view,
        factors,
        combine_config,
        eval_config,
        library_path,
        stop,
        qsuite_eval::default_compute_threads().max(1),
    )
}

fn run_time_series_combine_with_threads(
    view: &qsuite_data_engine::CryptoDataView,
    factors: &[CombineInputFactor],
    combine_config: &CombineConfig,
    eval_config: &qsuite_eval::TimeSeriesEvalConfig,
    library_path: Option<&Path>,
    stop: &AtomicBool,
    threads: usize,
) -> Result<TsCombineReport, CombineError> {
    combine_config.validate()?;
    if combine_config.scope_universe.is_some() {
        return Err(CombineError::InvalidConfig(
            "scope_universe is not supported for crypto time-series combine".into(),
        ));
    }
    if combine_config.feature_neutralize.is_some() {
        return Err(CombineError::InvalidConfig(
            "feature_neutralize is not supported for crypto time-series combine".into(),
        ));
    }
    if combine_config.post_neutralize.is_some() {
        return Err(CombineError::InvalidConfig(
            "post_neutralize is not supported for crypto time-series combine".into(),
        ));
    }
    if matches!(
        combine_config.linear_method(),
        Some(
            LinearMethod::EqualRank
                | LinearMethod::WinsorZscore
                | LinearMethod::IcIrLinear
                | LinearMethod::FixedWeights
        )
    ) {
        return Err(CombineError::InvalidConfig(
            "cross-sectional statistical linear method is not supported for crypto time-series combine".into(),
        ));
    }
    eval_config
        .validate()
        .map_err(|e| CombineError::InvalidConfig(e.to_string()))?;
    if !matches!(
        combine_config.preprocess,
        FeaturePreprocess::TsZscore | FeaturePreprocess::None
    ) {
        return Err(CombineError::InvalidConfig(format!(
            "crypto time-series combine requires preprocess=ts_zscore or none, got {}",
            combine_config.preprocess
        )));
    }
    if combine_config.label_mode != LabelMode::VolScaledReturn {
        return Err(CombineError::InvalidConfig(format!(
            "crypto time-series combine requires label_mode=vol_scaled_return, got {}",
            combine_config.label_mode
        )));
    }
    if factors.is_empty() {
        return Err(CombineError::InvalidConfig(
            "at least one input factor is required".into(),
        ));
    }
    let rows = view.panel.rows();
    let cols = view.instrument_ids.len();
    if cols == 0 || rows < 2 {
        return Err(CombineError::Data(
            "crypto panel must have at least 2 bars and 1 instrument".into(),
        ));
    }
    let required_history = combine_config.required_history_days();
    if view.eval_start_idx < required_history {
        return Err(CombineError::InsufficientHistory {
            required: required_history,
            available: view.eval_start_idx,
        });
    }
    let oos_start = view.eval_start_idx;
    let oos_end = rows - 1;
    let scheduled: Vec<_> = schedule_strict(oos_start..oos_end, combine_config).collect();
    if scheduled.is_empty() {
        return Err(CombineError::Data("no walk-forward folds scheduled".into()));
    }

    let check_stop = || {
        if stop.load(Ordering::Relaxed) {
            Err(CombineError::Cancelled)
        } else {
            Ok(())
        }
    };
    let norm_w = combine_config
        .ts_norm_window
        .unwrap_or_else(|| eval_config.resolved_norm_window());
    let halflife = combine_config
        .vol_halflife_bars
        .unwrap_or_else(|| ((30 * qsuite_core::DAY_MS) / view.interval.millis()).max(1) as usize);

    let mut factor_metas = Vec::with_capacity(factors.len());
    let mut feature_cols: Vec<Vec<f32>> = Vec::with_capacity(factors.len());
    for f in factors {
        check_stop()?;
        let checked =
            qsuite_factor::check_factor_for_market(&f.spec, qsuite_core::MarketDomain::Crypto)?;
        let out = qsuite_factor::evaluate_on_panel_from(&checked, &view.panel, &view.mask, 0)?;
        let mut col_f32 = vec![f32::NAN; rows * cols];
        match combine_config.preprocess {
            FeaturePreprocess::TsZscore => {
                for c in 0..cols {
                    let series: Vec<f64> = (0..rows).map(|t| out.values[t * cols + c]).collect();
                    let z = preprocess::ts_zscore_column(&series, norm_w);
                    for t in 0..rows {
                        col_f32[t * cols + c] = finite_f32(z[t]);
                    }
                }
            }
            FeaturePreprocess::None => {
                for (dst, &v) in col_f32.iter_mut().zip(&out.values) {
                    *dst = finite_f32(v);
                }
            }
            _ => unreachable!(),
        }
        factor_metas.push(CombineFactorMeta {
            id: f.id,
            name: f.name.clone(),
            expr_hash: checked.expr_hash.clone(),
            warmup_days: checked.warmup_days,
        });
        feature_cols.push(col_f32);
    }

    let prices = match eval_config.exec_price {
        qsuite_eval::ExecPriceMode::Open => &view.exec_open,
        qsuite_eval::ExecPriceMode::Vwap => &view.exec_vwap,
    };
    let labels_f64 =
        preprocess::vol_scaled_forward_labels(prices, cols, combine_config.label_horizon, halflife);
    let num_features = feature_cols.len();
    let build_slice = |range: Range<usize>, require_label: bool| {
        let mut x = Vec::new();
        let mut y = Vec::new();
        let mut cells = Vec::new();
        for t in range {
            for c in 0..cols {
                let k = t * cols + c;
                if require_label && !labels_f64[k].is_finite() {
                    continue;
                }
                if view.halted[k] {
                    continue;
                }
                for col in &feature_cols {
                    x.push(col[k]);
                }
                if require_label {
                    y.push(labels_f64[k] as f32);
                }
                cells.push(k);
            }
        }
        (x, y, cells)
    };

    let is_linear = combine_config.is_linear();
    let library = if is_linear {
        None
    } else {
        Some(LgbmLibrary::load(library_path)?)
    };
    let threads = threads.max(1);
    let phys_cores = detect_physical_cores();
    let per_fold_bytes = (combine_config
        .train_window
        .saturating_add(combine_config.valid_window))
    .saturating_mul(cols)
    .saturating_mul(num_features)
    .saturating_mul(size_of::<f32>())
    .max(1);
    let (fold_concurrency, _seed_concurrency, booster_threads) = if is_linear {
        let max_by_mem = (IN_MEMORY_GRID_LIMIT_BYTES / per_fold_bytes).max(1);
        (
            scheduled
                .len()
                .max(1)
                .min(threads)
                .min(phys_cores.max(1))
                .min(max_by_mem),
            1usize,
            1usize,
        )
    } else {
        plan_fold_parallelism(
            scheduled.len(),
            1,
            threads,
            phys_cores,
            combine_config.lgbm.num_threads,
            per_fold_bytes,
            IN_MEMORY_GRID_LIMIT_BYTES,
        )
    };
    let mut params = combine_config.lgbm.clone();
    if !is_linear {
        params.num_threads = i32::try_from(booster_threads)
            .map_err(|_| CombineError::InvalidConfig("thread count too large".into()))?;
    }
    let stopped = || stop.load(Ordering::Relaxed);
    let mut oos_raw = vec![f64::NAN; rows * cols];
    let mut folds = Vec::with_capacity(scheduled.len());
    let mut fold_models = Vec::with_capacity(scheduled.len());
    let mut feature_importance: Vec<FeatureImportanceRow> = factor_metas
        .iter()
        .map(|m| FeatureImportanceRow {
            active_folds: 0,
            total_folds: scheduled.len(),
            factor_id: m.id,
            name: m.name.clone(),
            expr_hash: m.expr_hash.clone(),
            gain: 0.0,
            gain_share: 0.0,
            split: 0.0,
            split_share: 0.0,
            mean_coef: None,
            coef_std: None,
            is_extra: false,
        })
        .collect();
    let mut oos_predicted_cells = 0_usize;

    struct TsFoldOutput {
        summary_row: TsFoldSummary,
        model: TsFoldModelSnapshot,
        gain: Vec<f64>,
        split: Vec<f64>,
        pred_cells: Vec<usize>,
        preds: Vec<f64>,
    }

    let run_one_ts_fold = |fold_index: usize,
                           fold: &Fold,
                           stop_fn: &(dyn Fn() -> bool + Sync)|
     -> Result<TsFoldOutput, CombineError> {
        if stop_fn() {
            return Err(CombineError::Cancelled);
        }
        let (train_x, train_y, _) = build_slice(fold.train.clone(), true);
        if train_y.is_empty() {
            return Err(CombineError::Data(format!(
                "time-series fold {fold_index} has no labeled training samples"
            )));
        }
        let train_samples = train_y.len();
        let pred_start_ms = view.panel.bar_times[fold.pred.start].as_millis();
        let pred_end_ms = view.panel.bar_times[fold.pred.end - 1].as_millis();
        if let Some(linear_params) = &combine_config.linear {
            let train_ds = crate::linear::LinearDataset {
                x: &train_x,
                y: &train_y,
                base_weights: None,
                day_counts: None,
            };
            let valid_owned = if let Some(vr) = &fold.valid {
                let (vx, vy, _) = build_slice(vr.clone(), true);
                (!vy.is_empty()).then_some((vx, vy))
            } else {
                None
            };
            let valid_samples = valid_owned.as_ref().map_or(0, |(_, vy)| vy.len());
            let valid_ds = valid_owned
                .as_ref()
                .map(|(vx, vy)| crate::linear::LinearDataset {
                    x: vx,
                    y: vy,
                    base_weights: None,
                    day_counts: None,
                });
            let fit = crate::linear::fit_linear_fold(
                &train_ds,
                valid_ds.as_ref(),
                num_features,
                linear_params,
                stop_fn,
            )?;
            let (pred_x, _, pred_cells) = build_slice(fold.pred.clone(), false);
            let pred_samples = pred_cells.len();
            let preds = if !pred_cells.is_empty() {
                crate::linear::predict_linear_matrix(
                    &fit.model,
                    &pred_x,
                    pred_samples,
                    num_features,
                )
            } else {
                Vec::new()
            };
            let gain: Vec<f64> = fit.model.weights.iter().map(|w| w.abs()).collect();
            let split = vec![0.0_f64; num_features];
            let summary_row = TsFoldSummary {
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
                train_samples,
                valid_samples,
                pred_samples,
                iterations_run: fit.iterations_run,
                best_iteration: 1,
                best_valid_loss: fit.best_valid_metric,
                selected_alpha: Some(fit.model.selected_alpha),
                active_features: Some(fit.active_features),
            };
            let model = TsFoldModelSnapshot {
                fold_index,
                pred_start_ms,
                pred_end_ms,
                best_iteration: 1,
                model_str: String::new(),
                linear: Some(fit.model),
            };
            return Ok(TsFoldOutput {
                summary_row,
                model,
                gain,
                split,
                pred_cells,
                preds,
            });
        }
        let lib = library
            .as_ref()
            .ok_or_else(|| CombineError::Data("missing LightGBM library handle".into()))?;
        let mut valid_samples = 0_usize;
        let (booster, summary) = Booster::train_owned_with_cancellation(
            lib,
            train_x,
            train_y,
            || {
                let valid = if let Some(vr) = &fold.valid {
                    let (vx, vy, _) = build_slice(vr.clone(), true);
                    valid_samples = vy.len();
                    (!vy.is_empty()).then_some((vx, vy))
                } else {
                    None
                };
                Ok(valid)
            },
            num_features,
            &params,
            stop_fn,
        )
        .map_err(|error| match error {
            CombineError::Lgbm(qsuite_lgbm::LgbmError::Cancelled) => CombineError::Cancelled,
            other => other,
        })?;
        let gain = booster.feature_importance(summary.best_iteration, ImportanceType::Gain)?;
        let split = booster.feature_importance(summary.best_iteration, ImportanceType::Split)?;
        let model_str = booster.save_model_to_string(summary.best_iteration)?;
        let (pred_x, _, pred_cells) = build_slice(fold.pred.clone(), false);
        let pred_samples = pred_cells.len();
        let preds = if !pred_cells.is_empty() {
            booster.predict_row_major_f32_with_threads(
                &pred_x,
                pred_samples,
                num_features,
                summary.best_iteration,
                Some(booster_threads),
            )?
        } else {
            Vec::new()
        };
        let summary_row = TsFoldSummary {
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
            train_samples,
            valid_samples,
            pred_samples,
            iterations_run: summary.iterations_run,
            best_iteration: summary.best_iteration,
            best_valid_loss: summary.best_valid_loss,
            selected_alpha: None,
            active_features: None,
        };
        let model = TsFoldModelSnapshot {
            fold_index,
            pred_start_ms,
            pred_end_ms,
            best_iteration: summary.best_iteration,
            model_str,
            linear: None,
        };
        Ok(TsFoldOutput {
            summary_row,
            model,
            gain,
            split,
            pred_cells,
            preds,
        })
    };

    let mut ts_results = if fold_concurrency <= 1 || scheduled.len() <= 1 {
        let mut out = Vec::with_capacity(scheduled.len());
        for (fold_index, fold) in scheduled.iter().enumerate() {
            out.push(run_one_ts_fold(fold_index, fold, &stopped)?);
        }
        out
    } else {
        let abort = AtomicBool::new(false);
        let worker_stop = || abort.load(Ordering::Acquire) || stopped();
        let next_idx = std::sync::atomic::AtomicUsize::new(0);
        let mut slots: Vec<Option<_>> = (0..scheduled.len()).map(|_| None).collect();
        std::thread::scope(|scope| {
            let workers: Vec<_> = (0..fold_concurrency)
                .map(|_| {
                    let abort_ref = &abort;
                    let stop_ref = &worker_stop;
                    let idx_ref = &next_idx;
                    let sched = &scheduled;
                    let run_ref = &run_one_ts_fold;
                    scope.spawn(move || {
                        let mut local = Vec::new();
                        loop {
                            if stop_ref() {
                                return Ok::<_, CombineError>(local);
                            }
                            let i = idx_ref.fetch_add(1, Ordering::Relaxed);
                            if i >= sched.len() {
                                return Ok(local);
                            }
                            match run_ref(i, &sched[i], stop_ref) {
                                Ok(res) => local.push((i, res)),
                                Err(e) => {
                                    abort_ref.store(true, Ordering::Release);
                                    return Err(e);
                                }
                            }
                        }
                    })
                })
                .collect();
            let mut first_err = None;
            for w in workers {
                match w.join().expect("ts combine worker") {
                    Ok(items) => {
                        for (i, res) in items {
                            slots[i] = Some(res);
                        }
                    }
                    Err(e) => {
                        first_err.get_or_insert(e);
                    }
                }
            }
            if let Some(e) = first_err {
                return Err(e);
            }
            slots
                .into_iter()
                .map(|item| item.ok_or(CombineError::Cancelled))
                .collect::<Result<Vec<_>, _>>()
        })?
    };

    for TsFoldOutput {
        summary_row,
        model,
        gain,
        split,
        pred_cells,
        preds,
    } in ts_results.drain(..)
    {
        for ((row, g), s) in feature_importance.iter_mut().zip(gain).zip(split) {
            row.active_folds += usize::from(g > 0.0);
            row.gain += g;
            row.split += s;
        }
        oos_predicted_cells += pred_cells.len();
        for (k, p) in pred_cells.into_iter().zip(preds) {
            oos_raw[k] = p;
        }
        folds.push(summary_row);
        fold_models.push(model);
    }

    if is_linear {
        let slices: Vec<_> = fold_models
            .iter()
            .filter_map(|m| Some((m.linear.as_ref()?, None)))
            .collect();
        finalize_linear_importance_slices(&mut feature_importance, &slices);
    } else {
        let gain_sum: f64 = feature_importance.iter().map(|r| r.gain).sum();
        let split_sum: f64 = feature_importance.iter().map(|r| r.split).sum();
        for row in &mut feature_importance {
            row.gain_share = if gain_sum > 0.0 {
                row.gain / gain_sum
            } else {
                0.0
            };
            row.split_share = if split_sum > 0.0 {
                row.split / split_sum
            } else {
                0.0
            };
        }
    }

    let hash_bytes = if is_linear {
        serde_json::to_vec(&(
            "ts_combine_linear_v1",
            &factor_metas,
            combine_config.linear_config_hash_view(),
            eval_config.interval.as_str(),
            eval_config.start_time_ms,
            eval_config.end_time_ms,
            view.data_cutoff_time_ms,
        ))
    } else {
        serde_json::to_vec(&(
            "ts_combine",
            &factor_metas,
            combine_config,
            eval_config.interval.as_str(),
            eval_config.start_time_ms,
            eval_config.end_time_ms,
            view.data_cutoff_time_ms,
        ))
    }
    .map_err(|e| CombineError::Data(e.to_string()))?;
    let combo_hash = format!("{:x}", Sha256::digest(hash_bytes));

    let positions = qsuite_eval::map_signals_to_positions(
        &oos_raw,
        cols,
        oos_start,
        norm_w,
        eval_config.z_max,
        eval_config.position_mode,
    );
    let valid_mask: Vec<bool> = oos_raw[oos_start * cols..]
        .iter()
        .map(|v| v.is_finite())
        .collect();
    let eval = qsuite_eval::evaluate_time_series_positions(
        view,
        &positions,
        Some(&valid_mask),
        &combo_hash,
        eval_config,
    )?;

    Ok(TsCombineReport {
        combo_hash,
        factors: factor_metas,
        combine_config: combine_config.clone(),
        eval,
        folds,
        fold_models,
        feature_importance,
        oos_predicted_cells,
    })
}

#[cfg(test)]
#[path = "../tests/common/mod.rs"]
mod common;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::WindowMode;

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
                    &[],
                    &[],
                    0,
                    &eval,
                    &config,
                    None,
                    || Ok((Some(2), ())),
                    || false,
                    None,
                    Some(&mut |event| progress.push(event)),
                    CombineRuntimeOptions {
                        max_in_memory_bytes: limit,
                        train_memory_budget_bytes: IN_MEMORY_GRID_LIMIT_BYTES,
                    },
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
                FeaturePreprocess::TsZscore => unreachable!("cross-sectional grid test"),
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
            let obs_dates = &panel.cn_a_dates()[first..];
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
        members: Vec::new(),
        linear: None,
        active_input_indices: None,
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

#[test]
fn sector_and_sector_size_neutralize_matches_ols_and_tracks_fallbacks() {
    use qsuite_core::{Board, RiskStatus, SecurityInfo, TradeStatus};
    use qsuite_factor::{ColumnBuffer, LoadedColumns};

    let d0: TradeDate = "2024-01-02".parse().unwrap();
    let n = 10usize;
    let securities: Vec<_> = (0..n as u32)
        .map(|i| {
            SecurityInfo::stock(
                format!("6000{i:02}.SH").parse().unwrap(),
                Board::Main,
                "S",
                d0,
                None,
            )
            .unwrap()
        })
        .collect();
    // 3 sectors: 0 (4 stocks), 1 (4 stocks), 2 (2 stocks -> merged with sector 2 fallback -> global)
    let sectors = [0u16, 0, 0, 0, 1, 1, 1, 1, 2, 2];
    let caps = [10.0, 20.0, 40.0, 80.0, 15.0, 30.0, 60.0, 120.0, 25.0, 50.0];
    let raw_ret = [0.01, 0.03, 0.02, 0.06, -0.02, 0.00, 0.01, 0.05, 0.04, 0.02];
    let mut numeric = HashMap::new();
    numeric.insert(
        BuiltinField::CircCap,
        ColumnBuffer::contiguous(caps.to_vec(), n),
    );
    let panel = MarketPanel {
        market: qsuite_core::MarketDomain::CnA,
        interval: qsuite_core::BarInterval::D1,
        calendar_offset: 0,
        loaded: LoadedColumns {
            numeric,
            boolean: HashMap::new(),
        },
        bar_times: vec![qsuite_core::BarTime::from_cn_a_trade_date(d0)],
        eval_start_idx: 0,
        latest_bar_time: qsuite_core::BarTime::from_cn_a_trade_date(d0),
        asset_ids: Vec::new(),
        securities,
        adj_factor: ColumnBuffer::contiguous(vec![1.0; n], n),
        trade_status: ColumnBuffer::contiguous(vec![Some(TradeStatus::Trading); n], n),
        risk_status: ColumnBuffer::contiguous(vec![Some(RiskStatus::Normal); n], n),
        sector_group: ColumnBuffer::contiguous(sectors.to_vec(), n),
        industry_group: ColumnBuffer::contiguous(vec![0; n], n),
        subindustry_group: ColumnBuffer::contiguous(vec![0; n], n),
    };

    // Case 1: Only sectors 0 and 1 (each size 4 >= 3) -> 0 fallbacks, exact OLS match
    let mut items_sec: Vec<_> = (0..8).map(|i| (i, i, raw_ret[i])).collect();
    let fb = neutralize_day_returns(&mut items_sec, &panel, 0, LabelNeutralize::Sector);
    assert_eq!(fb, 0);
    let m0 = raw_ret[..4].iter().sum::<f64>() / 4.0;
    let m1 = raw_ret[4..8].iter().sum::<f64>() / 4.0;
    for &(i, _, r) in &items_sec {
        let exp = raw_ret[i] - if i < 4 { m0 } else { m1 };
        assert!((r - exp).abs() < 1e-12);
    }

    // SectorSize: residuals orthogonal to sector indicators and log1p(circ_cap)
    let mut items_ss: Vec<_> = (0..8).map(|i| (i, i, raw_ret[i])).collect();
    let fb = neutralize_day_returns(&mut items_ss, &panel, 0, LabelNeutralize::SectorSize);
    assert_eq!(fb, 0);
    let s0: f64 = items_ss[..4].iter().map(|v| v.2).sum();
    let s1: f64 = items_ss[4..8].iter().map(|v| v.2).sum();
    assert!(s0.abs() < 1e-12);
    assert!(s1.abs() < 1e-12);
    let dot_cap: f64 = items_ss.iter().map(|&(i, _, r)| r * caps[i].ln_1p()).sum();
    assert!(dot_cap.abs() < 1e-12);

    // Case 2: Sector 2 has only 2 stocks -> merged bucket < 3 -> global fallback counted
    let mut items_fb: Vec<_> = (0..10).map(|i| (i, i, raw_ret[i])).collect();
    let fb = neutralize_day_returns(&mut items_fb, &panel, 0, LabelNeutralize::Sector);
    assert_eq!(fb, 1);
    let mg = raw_ret.iter().sum::<f64>() / 10.0;
    for &(i, _, r) in &items_fb {
        assert!((r - (raw_ret[i] - mg)).abs() < 1e-12);
    }

    // Case 3: Constant CircCap -> zero variance fallback counted
    let mut flat_panel = panel.clone();
    flat_panel.loaded.numeric.insert(
        BuiltinField::CircCap,
        ColumnBuffer::contiguous(vec![100.0; n], n),
    );
    let mut items_flat: Vec<_> = (0..8).map(|i| (i, i, raw_ret[i])).collect();
    let fb = neutralize_day_returns(&mut items_flat, &flat_panel, 0, LabelNeutralize::SectorSize);
    assert_eq!(fb, 1);
}

#[test]
fn top_heavy_weights_and_ranking_grades_handle_ties_and_degeneracy() {
    // 10 items sorted descending: 0 is top 10% (pct=0.05 -> 3.0), 1 & 2 tied (pct=0.20 -> 1.5), rest 1.0
    let section: Vec<(usize, f64)> = [10.0, 8.0, 8.0, 6.0, 5.0, 4.0, 3.0, 2.0, 1.0, 0.0]
        .into_iter()
        .enumerate()
        .collect();
    let w = top_heavy_weights(&section);
    assert_eq!(w, [3.0, 1.5, 1.5, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0]);

    let mut sorter = RankSorter::default();
    let grades = discretize_ranking_grades(&section, &mut sorter).unwrap();
    assert_eq!(grades[0], 4.0);
    assert_eq!(grades[9], 0.0);
    assert!(grades.iter().all(|&g| (0.0..=4.0).contains(&g)));

    // Degenerate all-equal section skipped
    let flat: Vec<(usize, f64)> = vec![(0, 1.0), (1, 1.0), (2, 1.0)];
    assert!(discretize_ranking_grades(&flat, &mut sorter).is_none());
}

#[test]
fn signal_ema_resets_on_missing_and_reduces_alternating_turnover() {
    let mut ema = SignalEma::new(1, 2.0);
    let mut raw_tv = 0.0_f64;
    let mut ema_tv = 0.0_f64;
    let mut prev_raw: Option<f64> = None;
    let mut prev_ema: Option<f64> = None;
    for t in 0..80 {
        let r: f64 = if t % 2 == 0 { 1.0 } else { -1.0 };
        let mut s = [r];
        ema.step_day(&mut s);
        if let Some(pr) = prev_raw {
            raw_tv += (r - pr).abs();
        }
        if let Some(pe) = prev_ema {
            ema_tv += (s[0] - pe).abs();
        }
        prev_raw = Some(r);
        prev_ema = Some(s[0]);
    }
    assert_eq!(raw_tv, 158.0);
    assert!(ema_tv < raw_tv * 0.25, "ema_tv={ema_tv} raw_tv={raw_tv}");

    // Missing day outputs NaN and resets state so next valid day starts fresh
    let mut gap = [f64::NAN];
    ema.step_day(&mut gap);
    assert!(gap[0].is_nan());
    let mut resume = [0.75];
    ema.step_day(&mut resume);
    assert_eq!(resume[0], 0.75);
}

#[test]
fn fuse_day_members_drops_incomplete_members_and_preserves_single_seed_raw() {
    let mut sorter = RankSorter::default();
    let mut order = Vec::new();
    let mut out = vec![f64::NAN; 3];

    // Single seed without EMA preserves raw values verbatim
    fuse_day_members(
        &[vec![10.0, 20.0, 30.0]],
        &[0, 1, 2],
        None,
        false,
        &mut sorter,
        &mut order,
        &mut out,
    );
    assert_eq!(out, [10.0, 20.0, 30.0]);

    // Multi-seed drops col 1 where second member is NaN (never shrinks denominator)
    fuse_day_members(
        &[vec![1.0, 2.0, 3.0], vec![10.0, f64::NAN, 5.0]],
        &[0, 1, 2],
        None,
        true,
        &mut sorter,
        &mut order,
        &mut out,
    );
    assert_eq!(out[0], 0.5);
    assert!(out[1].is_nan());
    assert_eq!(out[2], 0.5);
}

#[test]
fn adaptive_memory_limit_and_parallel_planner_respect_bounds() {
    const MIB: u64 = 1024 * 1024;
    const GIB: u64 = 1024 * MIB;
    assert_eq!(adaptive_combine_memory_limit_bytes(0), 512 * MIB as usize);
    assert_eq!(
        adaptive_combine_memory_limit_bytes(448 * MIB),
        112 * MIB as usize
    );
    assert_eq!(
        adaptive_combine_memory_limit_bytes(128 * MIB),
        64 * MIB as usize
    );
    assert_eq!(
        adaptive_combine_memory_limit_bytes(16 * GIB),
        2 * GIB as usize
    );
    assert_eq!(
        adaptive_combine_memory_limit_bytes(58 * GIB),
        4 * GIB as usize
    );

    // 19 factors x 3 seeds x 61 folds on 16 vCPU (8 phys), 64 GiB node
    assert_eq!(
        plan_fold_parallelism(61, 3, 16, 8, 0, 124 * MIB as usize, 4 * GIB as usize),
        (16, 1, 1)
    );
    // 578 factors (2.3 GiB window) caps to 1 fold with 8 physical threads
    assert_eq!(
        plan_fold_parallelism(49, 1, 16, 8, 0, 2300 * MIB as usize, 4 * GIB as usize),
        (1, 1, 8)
    );
    // Single fold with 3 seeds on 16 vCPU uses seed parallelism
    assert_eq!(
        plan_fold_parallelism(1, 3, 16, 8, 0, 100 * MIB as usize, 4 * GIB as usize),
        (1, 3, 5)
    );
    // Explicit num_threads=4 on 16 vCPU runs 4 concurrent folds x 4 threads
    assert_eq!(
        plan_fold_parallelism(20, 1, 16, 8, 4, 100 * MIB as usize, 4 * GIB as usize),
        (4, 1, 4)
    );
}

#[test]
fn sharded_combine_with_recursive_sma_ensemble_and_ema_matches_unsharded_bit_for_bit() {
    let (_dir, store, dates) = common::fixture(false);
    let (eval, mut config) = common::configs(&dates);
    config.ensemble_seeds = Some(vec![42, 1024]);
    config.signal_ema_halflife = Some(2.5);
    config.lgbm.num_threads = 1;
    let mut inputs = common::inputs().to_vec();
    inputs.insert(
        1,
        CombineInputFactor {
            id: Some(3),
            name: "sma_rec".into(),
            spec: FactorSpec::parse_toml("[steps]\noutput = 'ts_sma(close, 5, 2)'").unwrap(),
        },
    );

    let mut engine = DataEngine::new(store.clone());
    let (_, expected) = run_combine_with_options(
        &mut engine,
        &inputs,
        &eval,
        &config,
        None,
        || Ok((Some(1), ())),
        || false,
        None,
        None,
        CombineRuntimeOptions::default(),
    )
    .unwrap();
    let info = prepare_combine_schedule(&mut engine, &inputs, &eval, &config).unwrap();
    assert!(info.total_folds >= 4);
    let mid = info.total_folds / 2;
    let mut parts = Vec::new();
    let mut factors_meta = Vec::new();
    for range in [0..mid, mid..info.total_folds] {
        let shard = run_combine_shard_with_options(
            &mut engine,
            &inputs,
            &eval,
            &config,
            None,
            range,
            || Ok((Some(1), ())),
            || false,
            None,
            None,
            CombineRuntimeOptions::default(),
        )
        .unwrap();
        if factors_meta.is_empty() {
            factors_meta = shard.factors.clone();
        }
        let encoded = encode_signals_blob(&shard.oos_raw_signals).unwrap();
        let decoded = decode_signals_blob(&encoded, shard.oos_raw_signals.len()).unwrap();
        parts.push(CombineShardFinalInput {
            fold_start: shard.fold_start,
            fold_end: shard.fold_end,
            oos_row_start: shard.oos_row_start,
            oos_row_end: shard.oos_row_end,
            securities_count: shard.securities_count,
            folds: shard.folds,
            fold_models: shard.fold_models,
            per_fold_gain: shard.per_fold_gain,
            per_fold_split: shard.per_fold_split,
            oos_raw_signals: decoded,
        });
    }
    let (_, actual) = finalize_combine_shards(
        &mut engine,
        &inputs,
        &eval,
        &config,
        factors_meta,
        parts,
        || false,
    )
    .unwrap();

    assert_eq!(actual.combo_hash, expected.combo_hash);
    assert_eq!(actual.oos_predicted_cells, expected.oos_predicted_cells);
    assert_eq!(actual.folds, expected.folds);
    assert_eq!(actual.fold_models, expected.fold_models);
    assert_eq!(actual.feature_importance, expected.feature_importance);
    assert_eq!(
        serde_json::to_vec(&actual.eval).unwrap(),
        serde_json::to_vec(&expected.eval).unwrap()
    );
}

#[test]
fn parallel_folds_match_single_thread_models_and_metrics() {
    let (_dir, store, dates) = common::fixture(false);
    let (eval, mut config) = common::configs(&dates);
    config.ensemble_seeds = Some(vec![42, 1024]);
    config.signal_ema_halflife = Some(2.0);
    config.lgbm.num_threads = 1;
    let inputs = common::inputs().to_vec();

    let run = |threads| {
        let mut engine = DataEngine::new(store.clone());
        let (_, report) = run_combine_with_options(
            &mut engine,
            &inputs,
            &eval,
            &config,
            None,
            || Ok((Some(threads), ())),
            || false,
            None,
            None,
            CombineRuntimeOptions::default(),
        )
        .unwrap();
        report
    };
    let serial = run(1);
    let parallel = run(4);
    assert_eq!(parallel.combo_hash, serial.combo_hash);
    assert_eq!(parallel.fold_models, serial.fold_models);
    assert_eq!(parallel.folds, serial.folds);
    assert_eq!(parallel.feature_importance, serial.feature_importance);
    assert_eq!(
        serde_json::to_vec(&parallel.eval).unwrap(),
        serde_json::to_vec(&serial.eval).unwrap()
    );
}

#[test]
fn training_reclaims_capacity_after_feature_preparation_without_changing_results() {
    struct Elastic<'a>(&'a mut Vec<usize>);
    impl CombineThreadLease for Elastic<'_> {
        fn resize(&mut self, target: usize) -> Option<usize> {
            self.0.push(target);
            Some(target.min(2))
        }
    }
    let (_dir, store, dates) = common::fixture(false);
    let (eval, mut config) = common::configs(&dates);
    config.ensemble_seeds = Some(vec![42, 1024, 2048]);
    config.signal_ema_halflife = Some(2.0);
    config.lgbm.num_threads = 1;
    let mut engine = DataEngine::new(store);
    let inputs = common::inputs();
    let serial = run_combine_with_runtime(
        &mut engine,
        &inputs,
        &eval,
        &config,
        None,
        Some(1),
        || false,
        None,
    )
    .unwrap();
    let mut targets = Vec::new();
    let mut progress = String::new();
    let (_, actual) = run_combine_with_options(
        &mut engine,
        &inputs,
        &eval,
        &config,
        None,
        || Ok((Some(1), Some(Elastic(&mut targets)))),
        || false,
        Some(&mut |event| progress.push_str(&event.line)),
        None,
        CombineRuntimeOptions {
            // A single resident fold with three seeds can use two slots.
            train_memory_budget_bytes: 1,
            ..CombineRuntimeOptions::default()
        },
    )
    .unwrap();
    assert!(progress.contains("正在使用 1 线程"), "{progress}");
    assert!(
        progress.contains("并发 1 折 × 2 种子 × 1 线程"),
        "{progress}"
    );
    assert!(targets.contains(&3));
    assert_eq!(targets.last(), Some(&1));
    assert!(targets.iter().all(|t| *t <= 3));
    assert_eq!(actual.combo_hash, serial.combo_hash);
    assert_eq!(actual.folds, serial.folds);
    assert_eq!(actual.fold_models, serial.fold_models);
    assert_eq!(actual.feature_importance, serial.feature_importance);
    assert_eq!(
        serde_json::to_vec(&actual.eval).unwrap(),
        serde_json::to_vec(&serial.eval).unwrap()
    );
}

#[test]
fn time_series_combine_parallel_folds_match_serial_bit_for_bit() {
    use qsuite_core::{
        BarInterval, BarTime, CryptoExchange, CryptoInstrumentId, CryptoProductKind,
    };
    use qsuite_data_engine::CryptoDataView;
    use qsuite_eval::TimeSeriesEvalConfig;
    use qsuite_factor::{BuiltinField, ColumnBuffer, LoadedColumns, MISSING_GROUP, MarketPanel};

    let rows = 48_usize;
    let instruments = vec![
        CryptoInstrumentId::new(
            "BTCUSDT",
            CryptoProductKind::UsdtPerp,
            CryptoExchange::Binance,
        )
        .unwrap(),
        CryptoInstrumentId::new(
            "ETHUSDT",
            CryptoProductKind::UsdtPerp,
            CryptoExchange::Binance,
        )
        .unwrap(),
    ];
    let cols = instruments.len();
    let cells = rows * cols;
    let start_ms = 1_704_067_200_000_i64;
    let step_ms = BarInterval::H1.millis();
    let bar_times: Vec<_> = (0..rows)
        .map(|t| BarTime::from_millis(start_ms + t as i64 * step_ms))
        .collect();
    let mut open = vec![0.0_f64; cells];
    let mut high = vec![0.0_f64; cells];
    let mut low = vec![0.0_f64; cells];
    let mut close = vec![0.0_f64; cells];
    let mut volume = vec![0.0_f64; cells];
    for t in 0..rows {
        for c in 0..cols {
            let k = t * cols + c;
            let wave = ((t * (c + 3)) as f64 * 0.41).sin() * 2.5
                + ((t * (c + 5)) as f64 * 0.17).cos() * 1.2;
            let base = 100.0 + c as f64 * 25.0 + t as f64 * (0.4 + 0.1 * c as f64) + wave;
            let cls = base + ((t + c * 2) as f64 * 0.63).sin() * 0.8;
            open[k] = base;
            close[k] = cls;
            high[k] = base.max(cls) + 0.6;
            low[k] = base.min(cls) - 0.6;
            volume[k] = 500.0 + ((t * 7 + c * 11) % 23) as f64 * 10.0;
        }
    }
    let mut loaded = LoadedColumns::default();
    loaded.numeric.insert(
        BuiltinField::AdjOpen,
        ColumnBuffer::contiguous(open.clone(), cols),
    );
    loaded
        .numeric
        .insert(BuiltinField::AdjHigh, ColumnBuffer::contiguous(high, cols));
    loaded
        .numeric
        .insert(BuiltinField::AdjLow, ColumnBuffer::contiguous(low, cols));
    loaded.numeric.insert(
        BuiltinField::AdjClose,
        ColumnBuffer::contiguous(close.clone(), cols),
    );
    loaded.numeric.insert(
        BuiltinField::AdjVolume,
        ColumnBuffer::contiguous(volume, cols),
    );
    let eval_start_idx = 20_usize;
    let panel = MarketPanel {
        market: qsuite_core::MarketDomain::Crypto,
        interval: BarInterval::H1,
        bar_times: bar_times.clone(),
        asset_ids: instruments.iter().map(ToString::to_string).collect(),
        calendar_offset: 0,
        loaded,
        eval_start_idx,
        latest_bar_time: *bar_times.last().unwrap(),
        securities: Vec::new(),
        adj_factor: ColumnBuffer::contiguous(vec![1.0; cells], cols),
        trade_status: ColumnBuffer::contiguous(
            vec![Some(qsuite_core::TradeStatus::Trading); cells],
            cols,
        ),
        risk_status: ColumnBuffer::contiguous(vec![None; cells], cols),
        sector_group: ColumnBuffer::contiguous(vec![MISSING_GROUP; cells], cols),
        industry_group: ColumnBuffer::contiguous(vec![MISSING_GROUP; cells], cols),
        subindustry_group: ColumnBuffer::contiguous(vec![MISSING_GROUP; cells], cols),
    };
    let mask = qsuite_factor::UniverseMask::new(rows, cols, vec![true; cells]).unwrap();
    let view = CryptoDataView {
        panel,
        mask,
        instrument_ids: instruments,
        interval: BarInterval::H1,
        eval_start_idx,
        data_cutoff_time_ms: bar_times.last().unwrap().as_millis(),
        exec_open: open,
        exec_vwap: close.clone(),
        halted: vec![false; cells],
        mark_close: close,
        funding_by_asset: vec![Vec::new(); cols],
    };

    let factors = vec![
        CombineInputFactor {
            id: Some(1),
            name: "price".into(),
            spec: FactorSpec::parse_toml("[steps]\noutput = 'close'").unwrap(),
        },
        CombineInputFactor {
            id: Some(2),
            name: "ret2".into(),
            spec: FactorSpec::parse_toml("[steps]\noutput = 'ts_ret(close, 2)'").unwrap(),
        },
    ];
    let mut eval_config =
        TimeSeriesEvalConfig::new(BarInterval::H1, bar_times[eval_start_idx].as_millis());
    eval_config.end_time_ms = Some(bar_times.last().unwrap().as_millis());
    let combine_config = CombineConfig {
        preprocess: FeaturePreprocess::TsZscore,
        label_mode: LabelMode::VolScaledReturn,
        train_window: 12,
        valid_window: 4,
        retrain_every: 3,
        label_horizon: 1,
        ts_norm_window: Some(6),
        vol_halflife_bars: Some(6),
        lgbm: qsuite_factor_types::combine::TrainParams {
            num_boost_round: 8,
            early_stopping_rounds: 3,
            num_leaves: 4,
            min_data_in_leaf: 2,
            num_threads: 1,
            ..Default::default()
        },
        ..CombineConfig::default()
    };

    let stop = AtomicBool::new(false);
    let serial = run_time_series_combine_with_threads(
        &view,
        &factors,
        &combine_config,
        &eval_config,
        None,
        &stop,
        1,
    )
    .unwrap();
    let parallel = run_time_series_combine_with_threads(
        &view,
        &factors,
        &combine_config,
        &eval_config,
        None,
        &stop,
        4,
    )
    .unwrap();
    let public =
        run_time_series_combine(&view, &factors, &combine_config, &eval_config, None, &stop)
            .unwrap();

    assert!(serial.folds.len() >= 4);
    for actual in [&parallel, &public] {
        assert_eq!(actual.folds, serial.folds);
        assert_eq!(actual.fold_models, serial.fold_models);
        assert_eq!(actual.feature_importance, serial.feature_importance);
        assert_eq!(
            serde_json::to_vec(&actual.eval).unwrap(),
            serde_json::to_vec(&serial.eval).unwrap()
        );
    }

    // Linear crypto time-series combine runs without lib_lightgbm and is bit-exact.
    let mut linear_cfg = combine_config.clone();
    linear_cfg.linear = Some(qsuite_factor_types::combine::LinearTrainParams {
        loss: qsuite_factor_types::combine::LinearLoss::Huber,
        alpha: 1.0,
        alpha_grid: Some(vec![0.1, 1.0, 10.0]),
        valid_metric: qsuite_factor_types::combine::LinearValidMetric::RankIc,
        l1_ratio: 0.25,
        time_decay_halflife: Some(8.0),
        ..Default::default()
    });
    let no_lgbm = Some(Path::new("/nonexistent/lib_lightgbm.so"));
    let lin_serial = run_time_series_combine_with_threads(
        &view,
        &factors,
        &linear_cfg,
        &eval_config,
        no_lgbm,
        &stop,
        1,
    )
    .unwrap();
    let lin_par = run_time_series_combine_with_threads(
        &view,
        &factors,
        &linear_cfg,
        &eval_config,
        no_lgbm,
        &stop,
        4,
    )
    .unwrap();
    assert!(lin_serial.fold_models.iter().all(|m| m.linear.is_some()));
    assert!(lin_serial.folds.iter().all(|f| f.selected_alpha.is_some()));
    assert!(lin_serial.folds.iter().all(|f| f.active_features.is_some()));
    assert_eq!(lin_serial.combo_hash, lin_par.combo_hash);
    assert_eq!(lin_serial.fold_models, lin_par.fold_models);
    assert_eq!(lin_serial.feature_importance, lin_par.feature_importance);
    assert_eq!(
        serde_json::to_vec(&lin_serial.eval).unwrap(),
        serde_json::to_vec(&lin_par.eval).unwrap()
    );
    linear_cfg.lgbm.num_leaves = 99;
    let lin_lgbm_ignored = run_time_series_combine_with_threads(
        &view,
        &factors,
        &linear_cfg,
        &eval_config,
        no_lgbm,
        &stop,
        1,
    )
    .unwrap();
    assert_eq!(lin_serial.combo_hash, lin_lgbm_ignored.combo_hash);

    let cancelled = run_time_series_combine_with_threads(
        &view,
        &factors,
        &combine_config,
        &eval_config,
        None,
        &AtomicBool::new(true),
        4,
    );
    assert!(matches!(cancelled, Err(CombineError::Cancelled)));
}

#[test]
fn intra_fold_parallel_seeds_match_serial_bit_for_bit() {
    let (_dir, store, dates) = common::fixture(false);
    let (eval, mut config) = common::configs(&dates);
    config.retrain_every = 60;
    config.ensemble_seeds = Some(vec![7, 42, 1024]);
    config.signal_ema_halflife = Some(2.0);
    config.lgbm.num_threads = 1;
    let inputs = common::inputs().to_vec();

    let run = |threads| {
        let mut engine = DataEngine::new(store.clone());
        let (_, report) = run_combine_with_options(
            &mut engine,
            &inputs,
            &eval,
            &config,
            None,
            || Ok((Some(threads), ())),
            || false,
            None,
            None,
            CombineRuntimeOptions::default(),
        )
        .unwrap();
        report
    };
    let serial = run(1);
    let parallel = run(4);
    assert_eq!(serial.folds.len(), 1);
    assert_eq!(parallel.combo_hash, serial.combo_hash);
    assert_eq!(parallel.folds, serial.folds);
    assert_eq!(parallel.fold_models, serial.fold_models);
    assert_eq!(parallel.feature_importance, serial.feature_importance);
    assert_eq!(
        serde_json::to_vec(&parallel.eval).unwrap(),
        serde_json::to_vec(&serial.eval).unwrap()
    );
}

#[test]
fn shard_codec_validation_and_parallel_fold_cancellation() {
    assert!(matches!(
        decode_signals_blob(&[], usize::MAX),
        Err(CombineError::Data(msg)) if msg.contains("overflow")
    ));
    assert!(matches!(
        decode_signals_blob(b"not-zstd", 2),
        Err(CombineError::Data(msg)) if msg.contains("decompress")
    ));
    let encoded = encode_signals_blob(&[1.0, 2.0]).unwrap();
    assert!(matches!(
        decode_signals_blob(&encoded, 3),
        Err(CombineError::Data(msg)) if msg.contains("mismatch")
    ));

    let (_dir, store, dates) = common::fixture(false);
    let (eval, mut config) = common::configs(&dates);
    config.lgbm.num_threads = 1;
    let inputs = common::inputs().to_vec();
    let mut engine = DataEngine::new(store.clone());

    let err = finalize_combine_shards(
        &mut engine,
        &inputs,
        &eval,
        &config,
        Vec::new(),
        Vec::new(),
        || false,
    );
    assert!(matches!(err, Err(CombineError::InvalidConfig(_))));

    let shard = run_combine_shard_with_options(
        &mut engine,
        &inputs,
        &eval,
        &config,
        None,
        0..1,
        || Ok((Some(1), ())),
        || false,
        None,
        None,
        CombineRuntimeOptions::default(),
    )
    .unwrap();
    let factors_meta = shard.factors.clone();

    let err = finalize_combine_shards(
        &mut engine,
        &inputs,
        &eval,
        &config,
        factors_meta.clone(),
        Vec::new(),
        || false,
    );
    assert!(matches!(err, Err(CombineError::Data(_))));

    let make_part = |s: &CombineShardResult| CombineShardFinalInput {
        fold_start: s.fold_start,
        fold_end: s.fold_end,
        oos_row_start: s.oos_row_start,
        oos_row_end: s.oos_row_end,
        securities_count: s.securities_count,
        folds: s.folds.clone(),
        fold_models: s.fold_models.clone(),
        per_fold_gain: s.per_fold_gain.clone(),
        per_fold_split: s.per_fold_split.clone(),
        oos_raw_signals: s.oos_raw_signals.clone(),
    };

    let mut bad_start = make_part(&shard);
    bad_start.fold_start = 1;
    assert!(matches!(
        finalize_combine_shards(
            &mut engine,
            &inputs,
            &eval,
            &config,
            factors_meta.clone(),
            vec![bad_start],
            || false,
        ),
        Err(CombineError::Data(msg)) if msg.contains("inconsistent")
    ));

    let mut bad_width = make_part(&shard);
    bad_width.per_fold_gain[0].pop();
    assert!(matches!(
        finalize_combine_shards(
            &mut engine,
            &inputs,
            &eval,
            &config,
            factors_meta.clone(),
            vec![bad_width],
            || false,
        ),
        Err(CombineError::Data(msg)) if msg.contains("width mismatch")
    ));

    assert!(matches!(
        finalize_combine_shards(
            &mut engine,
            &inputs,
            &eval,
            &config,
            factors_meta,
            vec![make_part(&shard)],
            || false,
        ),
        Err(CombineError::Data(msg)) if msg.contains("full OOS range")
    ));

    let cancelled = AtomicBool::new(false);
    let mut on_progress = |_ev: CombineProgressEvent| {
        cancelled.store(true, Ordering::Release);
    };
    let res = run_combine_with_options(
        &mut engine,
        &inputs,
        &eval,
        &config,
        None,
        || Ok((Some(4), ())),
        || cancelled.load(Ordering::Acquire),
        Some(&mut on_progress),
        None,
        CombineRuntimeOptions::default(),
    );
    assert!(matches!(res, Err(CombineError::Cancelled)));
}

#[test]
fn start_dependent_extra_ts_zscore_exercises_overrides() {
    let (_dir, store, dates) = common::fixture(false);
    let (eval, mut config) = common::configs(&dates);
    config.lgbm.num_threads = 1;
    config.extra_factor_ids = Some(vec![99]);
    config.ts_zscore_factor_ids = Some(vec![99]);
    config.ts_norm_window = Some(10);
    config.train_window = config.train_window.saturating_sub(4);
    let inputs = common::inputs().to_vec();
    let extra_inputs = vec![CombineInputFactor {
        id: Some(99),
        name: "extra_sma".into(),
        spec: FactorSpec::parse_toml("[steps]\noutput = 'ts_sma(close, 5, 2)'").unwrap(),
    }];
    let mut engine = DataEngine::new(store);
    let (_scope, report) = run_combine_with_extra_options(
        &mut engine,
        &inputs,
        &extra_inputs,
        &[],
        0,
        &eval,
        &config,
        None,
        || Ok((Some(1), ())),
        || false,
        None,
        None,
        CombineRuntimeOptions::default(),
    )
    .unwrap();
    assert_eq!(report.extra_factors.len(), 1);
    assert!(!report.eval.daily.is_empty());
}
