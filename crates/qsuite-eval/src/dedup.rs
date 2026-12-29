#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]

mod rank_panel;
pub use rank_panel::DedupRankPanel;

use crate::{
    EvalConfig, EvalContext, EvalError, NeutralizeMode,
    metrics::{RankCorrelation, RankWorkspace},
    neutralize::CrossSectionNeutralizer,
    prepare_factor,
};
use qsuite_core::TradeDate;
use qsuite_data_engine::DataView;
use qsuite_factor::FactorSpec;

use sha2::{Digest, Sha256};
use std::{
    cmp::Ordering,
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
};

pub use qsuite_factor_types::eval::{FactorFingerprint, FingerprintConfig};
#[derive(Debug, Clone)]
pub struct NeutralizedPanel {
    pub dates: Vec<TradeDate>,
    pub security_count: usize,
    row_offsets: Vec<u32>,
    cols: Vec<u32>,
    values: Vec<f64>,
    pub coverage_ratio: f64,
}

impl NeutralizedPanel {
    pub fn from_rows(
        dates: Vec<TradeDate>,
        security_count: usize,
        rows: Vec<Vec<(usize, f64)>>,
        coverage_ratio: f64,
    ) -> Self {
        assert_eq!(dates.len(), rows.len());
        let mut panel = Self::empty(dates, security_count, coverage_ratio);
        for row in rows {
            panel.push_row(row);
        }
        panel.compact();
        panel
    }

    fn empty(dates: Vec<TradeDate>, security_count: usize, coverage_ratio: f64) -> Self {
        let mut row_offsets = Vec::with_capacity(dates.capacity() + 1);
        row_offsets.push(0);
        Self {
            dates,
            security_count,
            row_offsets,
            cols: Vec::new(),
            values: Vec::new(),
            coverage_ratio,
        }
    }

    fn push_row(&mut self, row: impl IntoIterator<Item = (usize, f64)>) {
        for (index, value) in row {
            self.cols
                .push(u32::try_from(index).expect("panel column exceeds u32"));
            self.values.push(value);
        }
        self.row_offsets
            .push(u32::try_from(self.cols.len()).expect("panel offset exceeds u32"));
    }

    fn compact(&mut self) {
        self.dates.shrink_to_fit();
        self.row_offsets.shrink_to_fit();
        self.cols.shrink_to_fit();
        self.values.shrink_to_fit();
    }

    pub fn day_count(&self) -> usize {
        self.dates.len()
    }
    pub fn row(&self, day: usize) -> (&[u32], &[f64]) {
        let range = self.row_offsets[day] as usize..self.row_offsets[day + 1] as usize;
        (&self.cols[range.clone()], &self.values[range])
    }
    pub fn heap_bytes(&self) -> usize {
        Self::storage_size(
            self.dates.capacity(),
            self.row_offsets.capacity(),
            self.cols.capacity(),
            self.values.capacity(),
        )
    }
    fn storage_size(dates: usize, offsets: usize, cols: usize, values: usize) -> usize {
        size_of::<Self>()
            + dates * size_of::<TradeDate>()
            + offsets * size_of::<u32>()
            + cols * size_of::<u32>()
            + values * size_of::<f64>()
    }
}

pub const DEFAULT_DEDUP_PANEL_CACHE_BYTES: usize = 2048 * 1024 * 1024;

type PanelKey = (String, i64);

#[derive(Clone, PartialEq, Eq)]
pub struct RecomputedPanelSource {
    manifest: String,
    warmup: usize,
    eval_start_idx: usize,
    sim_context: Option<qsuite_data_engine::SimContextRequest>,
    expression: Arc<str>,
}

impl RecomputedPanelSource {
    pub fn new(
        manifest: &qsuite_data_engine::ManifestId,
        view: &qsuite_data_engine::DataView,
        expression: &str,
    ) -> Self {
        Self {
            manifest: manifest.as_str().to_owned(),
            warmup: view.max_warmup_days,
            eval_start_idx: view.panel.eval_start_idx,
            sim_context: view.sim_context,
            expression: Arc::from(expression),
        }
    }
}

struct CachedEntry {
    tick: u64,
    last_used: std::time::Instant,
    panel: DedupRankPanel,
    source: Option<RecomputedPanelSource>,
}

#[derive(Default)]
struct CacheState {
    entries: HashMap<PanelKey, CachedEntry>,
    // Mirror raw-byte LRU in L1Index to keep early-exit conflict_id exact;
    // compact_bytes <= raw_bytes keeps L1 pinned while L2 uses spare RAM.
    priority: BTreeMap<u64, PanelKey>,
    secondary: BTreeMap<u64, PanelKey>,
    tick: u64,
    priority_bytes: usize,
    target: Option<usize>,
    used_bytes: usize,
}

impl CacheState {
    fn remove(&mut self, key: &PanelKey) {
        if let Some(entry) = self.entries.remove(key) {
            if self.priority.remove(&entry.tick).is_some() {
                self.priority_bytes -= entry.panel.raw_bytes();
            } else {
                self.secondary.remove(&entry.tick);
            }
            self.used_bytes -= entry.panel.heap_bytes();
        }
    }

    fn trim(&mut self, limit: usize) {
        while self.priority_bytes > limit {
            let (tick, key) = self.priority.pop_first().expect("nonempty priority cache");
            let entry = &self.entries[&key];
            self.priority_bytes -= entry.panel.raw_bytes();
            if entry.source.is_some() {
                self.secondary.insert(tick, key);
            } else {
                self.used_bytes -= self.entries.remove(&key).unwrap().panel.heap_bytes();
            }
        }
        // Shrink only L2 (`secondary`) under memory pressure; keep L1 (`priority`) intact
        // so pass-1 hits and early-exit `conflict_id` stay bit-for-bit identical.
        let target = self.target.unwrap_or(limit);
        while self.used_bytes > target
            && let Some((_, key)) = self.secondary.pop_first()
        {
            self.used_bytes -= self.entries.remove(&key).unwrap().panel.heap_bytes();
        }
    }
}

pub struct DedupPanelCache {
    max_bytes: usize,
    state: Mutex<CacheState>,
}

impl Default for DedupPanelCache {
    fn default() -> Self {
        Self::new(DEFAULT_DEDUP_PANEL_CACHE_BYTES)
    }
}

impl DedupPanelCache {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            state: Mutex::default(),
        }
    }
    fn lock(&self) -> std::sync::MutexGuard<'_, CacheState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
    pub fn max_bytes(&self) -> usize {
        self.max_bytes
    }
    pub fn oldest_idle_instant(&self) -> Option<std::time::Instant> {
        let state = self.lock();
        state
            .secondary
            .values()
            .chain(state.priority.values())
            .filter_map(|key| {
                let entry = state.entries.get(key)?;
                entry.panel.is_unshared().then_some(entry.last_used)
            })
            .min()
    }
    pub fn evict_one_oldest_idle(&self) -> usize {
        let mut state = self.lock();
        let oldest = state
            .secondary
            .values()
            .chain(state.priority.values())
            .filter_map(|key| {
                let entry = state.entries.get(key)?;
                entry
                    .panel
                    .is_unshared()
                    .then_some((entry.last_used, key.clone()))
            })
            .min_by_key(|(t, _)| *t)
            .map(|(_, k)| k);
        let Some(key) = oldest else {
            return 0;
        };
        let entry = state.entries.remove(&key).unwrap();
        if state.priority.remove(&entry.tick).is_some() {
            state.priority_bytes -= entry.panel.raw_bytes();
        } else {
            state.secondary.remove(&entry.tick);
        }
        let freed = entry.panel.heap_bytes();
        state.used_bytes -= freed;
        drop(state);
        drop(entry);
        freed
    }
    pub fn evict_idle(&self) {
        let mut state = self.lock();
        let idle: Vec<_> = state
            .secondary
            .values()
            .chain(state.priority.values())
            .filter(|key| state.entries[*key].panel.is_unshared())
            .cloned()
            .collect();
        let mut retired = Vec::with_capacity(idle.len());
        for key in idle {
            if let Some(entry) = state.entries.remove(&key) {
                if state.priority.remove(&entry.tick).is_some() {
                    state.priority_bytes -= entry.panel.raw_bytes();
                } else {
                    state.secondary.remove(&entry.tick);
                }
                state.used_bytes -= entry.panel.heap_bytes();
                retired.push(entry);
            }
        }
        drop(state);
        drop(retired);
    }
    pub fn set_resident_target(&self, bytes: usize) {
        let mut state = self.lock();
        state.target = Some(bytes.min(self.max_bytes));
        state.trim(self.max_bytes);
    }
    pub fn used_bytes(&self) -> usize {
        self.lock().used_bytes
    }
    pub fn stats(&self) -> (usize, usize, usize, Option<std::time::Instant>) {
        let state = self.lock();
        let mut reclaimable = 0usize;
        let mut oldest_idle: Option<std::time::Instant> = None;
        for entry in state.entries.values() {
            if entry.panel.is_unshared() {
                reclaimable = reclaimable.saturating_add(entry.panel.heap_bytes());
                if oldest_idle.is_none_or(|best| entry.last_used < best) {
                    oldest_idle = Some(entry.last_used);
                }
            }
        }
        (
            state.used_bytes,
            reclaimable,
            state.entries.len(),
            oldest_idle,
        )
    }
    pub fn len(&self) -> usize {
        self.lock().entries.len()
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn get(&self, scope: &str, factor_id: i64) -> Option<DedupRankPanel> {
        self.get_checked(scope, factor_id, None, None, None)
    }

    pub fn get_checked(
        &self,
        scope: &str,
        factor_id: i64,
        expected_expr: Option<&str>,
        expected_manifest: Option<&str>,
        expected_width: Option<usize>,
    ) -> Option<DedupRankPanel> {
        let key = (scope.to_owned(), factor_id);
        let mut state = self.lock();
        let CacheState {
            entries,
            priority,
            tick,
            ..
        } = &mut *state;
        let entry = entries.get_mut(&key)?;
        if expected_width.is_some_and(|w| entry.panel.security_count() != w) {
            return None;
        }
        if let Some(src) = &entry.source
            && (expected_expr.is_some_and(|e| src.expression.as_ref() != e)
                || expected_manifest.is_some_and(|m| src.manifest != m))
        {
            return None;
        }
        priority.remove(&entry.tick)?;
        *tick += 1;
        entry.tick = *tick;
        entry.last_used = std::time::Instant::now();
        priority.insert(*tick, key);
        Some(entry.panel.clone())
    }

    pub fn reusable(
        &self,
        scope: &str,
        factor_id: i64,
        source: &RecomputedPanelSource,
    ) -> Option<DedupRankPanel> {
        let mut state = self.lock();
        let CacheState {
            entries,
            secondary,
            tick,
            ..
        } = &mut *state;
        let entry = entries.get_mut(&(scope.to_owned(), factor_id))?;
        if entry.source.as_ref() != Some(source) {
            return None;
        }
        if let Some(key) = secondary.remove(&entry.tick) {
            *tick += 1;
            entry.tick = *tick;
            entry.last_used = std::time::Instant::now();
            secondary.insert(*tick, key);
        }
        Some(entry.panel.clone())
    }

    /// Recomputed panels may use spare memory without changing the priority
    /// order used for early-exit deduplication. Pressure can evict them all.
    pub fn insert_reusable(
        &self,
        scope: &str,
        factor_id: i64,
        panel: DedupRankPanel,
        source: RecomputedPanelSource,
    ) {
        self.store_panel((scope.to_owned(), factor_id), panel, Some(source), false);
    }

    pub fn insert(
        &self,
        scope: &str,
        factor_id: i64,
        panel: DedupRankPanel,
        source: Option<RecomputedPanelSource>,
    ) {
        self.store_panel((scope.to_owned(), factor_id), panel, source, true);
    }

    fn store_panel(
        &self,
        key: PanelKey,
        panel: DedupRankPanel,
        source: Option<RecomputedPanelSource>,
        priority: bool,
    ) {
        let mut state = self.lock();
        if !priority
            && (panel.heap_bytes() > state.target.unwrap_or(self.max_bytes)
                || state
                    .entries
                    .get(&key)
                    .is_some_and(|e| state.priority.contains_key(&e.tick)))
        {
            return;
        }
        state.remove(&key);
        if priority && panel.raw_bytes() > self.max_bytes {
            return;
        }
        debug_assert!(panel.heap_bytes() <= panel.raw_bytes());
        state.tick += 1;
        let tick = state.tick;
        if priority {
            state.priority.insert(tick, key.clone());
            state.priority_bytes += panel.raw_bytes();
        } else {
            state.secondary.insert(tick, key.clone());
        }
        state.used_bytes += panel.heap_bytes();
        state.entries.insert(
            key,
            CachedEntry {
                tick,
                last_used: std::time::Instant::now(),
                panel,
                source,
            },
        );
        state.trim(self.max_bytes);
    }

    pub fn invalidate_factor(&self, factor_id: i64) {
        let mut state = self.lock();
        let keys: Vec<_> = state
            .entries
            .keys()
            .filter(|key| key.1 == factor_id)
            .cloned()
            .collect();
        for key in keys {
            state.remove(&key);
        }
    }
}

#[derive(Debug, Clone)]
pub struct CoarseMatch {
    pub id: i64,
    pub approx_abs_corr: f64,
    pub approx_corr: f64,
    pub low_coverage_fallback: bool,
}

#[derive(Debug, Clone)]
pub struct ExactCorrResult {
    pub id: i64,
    pub mean_rank_corr: f64,
    pub abs_mean_rank_corr: f64,
    pub overlap_days: usize,
    pub avg_overlap_securities: f64,
}

pub fn sample_day_indices(total_days: usize, sample_days: usize) -> Vec<usize> {
    if total_days <= sample_days {
        return (0..total_days).collect();
    }
    match sample_days {
        0 => vec![],
        1 => vec![total_days / 2],
        _ => (0..sample_days)
            .map(|k| (k as u128 * (total_days - 1) as u128 / (sample_days - 1) as u128) as usize)
            .collect(),
    }
}

fn quantize_row(
    cols: &[u32],
    values: &[f64],
    projection: Option<&qsuite_data_engine::FingerprintColumns>,
    output: &mut [i8],
    workspace: &mut RankWorkspace,
    ranks: &mut Vec<f64>,
) {
    if values.len() < 2 {
        return;
    }
    workspace.rank_into(values, ranks);
    quantize_ranks(cols.iter().map(|&c| c as usize), ranks, projection, output);
}

fn quantize_ranks(
    cols: impl Iterator<Item = usize>,
    ranks: &[f64],
    projection: Option<&qsuite_data_engine::FingerprintColumns>,
    output: &mut [i8],
) {
    let variance = ranks.iter().map(|rank| (rank - 0.5).powi(2)).sum::<f64>() / ranks.len() as f64;
    if variance == 0.0 {
        return;
    }
    let scale = 127.0 / (3.0 * variance).sqrt();
    for (col, &rank) in cols.zip(ranks.iter()) {
        let index = match projection {
            Some(fc) => fc
                .map(col)
                .expect("active observation column missing from canonical fingerprint columns"),
            None => col,
        };
        output[index] = ((rank - 0.5) * scale).round().clamp(-127.0, 127.0) as i8;
    }
}

#[derive(Debug)]
pub struct PreparedFingerprint {
    raw: FactorFingerprint,
    norms: Vec<i64>,
}

impl PreparedFingerprint {
    pub fn new(raw: FactorFingerprint) -> Self {
        let norms = day_norms(&raw);
        Self { raw, norms }
    }

    pub fn raw(&self) -> &FactorFingerprint {
        &self.raw
    }

    pub fn heap_bytes(&self) -> usize {
        self.raw.data.capacity()
            + self.norms.capacity() * size_of::<i64>()
            + self.raw.fp_config_hash.as_str().len()
            + self.raw.universe.capacity()
    }
}

fn dot(a: &[i8], b: &[i8]) -> i64 {
    // Chunk <= 4096 keeps i32 dot sums overflow-free even for i8::MIN.
    a.chunks(4096)
        .zip(b.chunks(4096))
        .map(|(x, y)| {
            i64::from(
                x.iter()
                    .zip(y)
                    .map(|(&x, &y)| i32::from(x) * i32::from(y))
                    .sum::<i32>(),
            )
        })
        .sum()
}

fn day_norms(fp: &FactorFingerprint) -> Vec<i64> {
    fp.data
        .chunks_exact(fp.security_count.max(1))
        .map(|day| dot(day, day))
        .collect()
}

#[derive(Default, Debug, Clone, Copy)]
pub struct CoarseStats {
    pub pairs: usize,
    pub pruned: usize,
    pub skipped_days: usize,
}

fn bound_excludes(sum: f64, remaining: usize, total: usize, cutoff: f64, signed: bool) -> bool {
    // Exact RN bound: fold +1.0 k times (not +k) so rounding never
    // underestimates the maximum reachable sum; keep low_coverage_fallback for total_cmp.
    let start = if signed { sum } else { sum.abs() };
    let upper = (0..remaining).fold(start, |v, _| v + 1.0);
    upper / (total as f64) < cutoff
}

#[expect(
    clippy::too_many_arguments,
    reason = "internal cosine kernel with optional cached norms and signed/unsigned mode"
)]
fn mean_cosine(
    a: &[i8],
    b: &[i8],
    width: usize,
    norms: &[i64],
    other: Option<&[i64]>,
    cutoff: f64,
    signed: bool,
    stats: &mut CoarseStats,
) -> Option<f64> {
    let mut sum = 0.;
    let mut days = 0;
    let total = if let Some(other) = other
        && cutoff > 0.
        && norms.len() >= 8
    {
        norms
            .iter()
            .zip(other)
            .filter(|&(&x, &y)| x != 0 && y != 0)
            .count()
    } else {
        0
    };
    // Check 2-3 points after total*(1.0-cutoff) to avoid O(T^2).
    let skip = (total as f64 * cutoff.min(1.) * 0.9) as usize;
    let first = total - skip;
    let second = total - skip / 2;
    for (i, (x, y)) in a
        .chunks_exact(width.max(1))
        .zip(b.chunks_exact(width.max(1)))
        .enumerate()
    {
        let aa = norms[i];
        if aa == 0 {
            continue;
        }
        let bb = other.map_or_else(|| dot(y, y), |other| other[i]);
        if bb == 0 {
            continue;
        }
        let dot = dot(x, y);
        sum += (dot as f64 / (aa as f64 * bb as f64).sqrt()).clamp(-1., 1.);
        days += 1;
        if (days == first || days == second)
            && days < total
            && bound_excludes(sum, total - days, total, cutoff, signed)
        {
            stats.pruned += 1;
            stats.skipped_days += total - days;
            return None;
        }
    }
    Some(sum / days.max(1) as f64)
}

pub fn coarse_screen(
    candidate: &FactorFingerprint,
    existing: &[(i64, &FactorFingerprint)],
    threshold: f64,
    cfg: &FingerprintConfig,
) -> Result<Vec<CoarseMatch>, EvalError> {
    screen(
        candidate,
        existing.iter().map(|&(id, fp)| (id, fp, None)),
        threshold,
        cfg,
        false,
    )
}

pub fn screen_prepared<'a>(
    candidate: &FactorFingerprint,
    existing: impl Iterator<Item = (i64, &'a PreparedFingerprint)>,
    threshold: f64,
    cfg: &FingerprintConfig,
) -> Result<Vec<CoarseMatch>, EvalError> {
    screen(
        candidate,
        existing.map(|(id, fp)| (id, &fp.raw, Some(fp.norms.as_slice()))),
        threshold,
        cfg,
        false,
    )
}

pub fn screen_prepared_signed<'a>(
    candidate: &FactorFingerprint,
    existing: impl Iterator<Item = (i64, &'a PreparedFingerprint)>,
    threshold: f64,
    cfg: &FingerprintConfig,
) -> Result<Vec<CoarseMatch>, EvalError> {
    screen(
        candidate,
        existing.map(|(id, fp)| (id, &fp.raw, Some(fp.norms.as_slice()))),
        threshold,
        cfg,
        true,
    )
}

struct FingerprintScreen<'a> {
    candidate: &'a FactorFingerprint,
    norms: Vec<i64>,
    cutoff: f64,
    min_coverage: f64,
    signed: bool,
    hits: Vec<CoarseMatch>,
}

impl<'a> FingerprintScreen<'a> {
    fn new(
        candidate: &'a FactorFingerprint,
        threshold: f64,
        cfg: &FingerprintConfig,
        signed: bool,
    ) -> Result<Self, EvalError> {
        if candidate.sample_days.checked_mul(candidate.security_count) != Some(candidate.data.len())
        {
            return Err(EvalError::InvalidConfig(
                "candidate fingerprint dimensions do not match its data length".into(),
            ));
        }
        Ok(Self {
            candidate,
            norms: Vec::new(),
            cutoff: threshold - cfg.coarse_margin,
            min_coverage: cfg.low_coverage_fallback,
            signed,
            hits: Vec::new(),
        })
    }
    fn visit(
        &mut self,
        id: i64,
        other: &FactorFingerprint,
        cached: Option<&[i64]>,
        stats: &mut CoarseStats,
    ) -> Result<(), EvalError> {
        let a = self.candidate;
        if other.sample_days != a.sample_days
            || other.security_count != a.security_count
            || other.data.len() != a.data.len()
        {
            return Err(EvalError::InvalidConfig(format!(
                "fingerprint {id} dimensions or data length do not match the candidate"
            )));
        }
        if self.norms.is_empty() && !a.data.is_empty() {
            self.norms = day_norms(a);
        }
        stats.pairs += 1;
        let low_coverage_fallback =
            a.coverage_ratio < self.min_coverage || other.coverage_ratio < self.min_coverage;
        let cutoff = if low_coverage_fallback {
            0.
        } else {
            self.cutoff
        };
        let Some(approx_corr) = mean_cosine(
            &a.data,
            &other.data,
            a.security_count,
            &self.norms,
            cached,
            cutoff,
            self.signed,
            stats,
        ) else {
            return Ok(());
        };
        let approx_abs_corr = approx_corr.abs();
        let score = if self.signed {
            approx_corr
        } else {
            approx_abs_corr
        };
        if score >= self.cutoff || (low_coverage_fallback && (!self.signed || approx_corr >= 0.0)) {
            self.hits.push(CoarseMatch {
                id,
                approx_abs_corr,
                approx_corr,
                low_coverage_fallback,
            });
        }
        Ok(())
    }

    fn finish(mut self) -> Vec<CoarseMatch> {
        if self.signed {
            self.hits
                .sort_by(|a, b| b.approx_corr.total_cmp(&a.approx_corr));
        } else {
            self.hits
                .sort_by(|a, b| b.approx_abs_corr.total_cmp(&a.approx_abs_corr));
        }
        self.hits
    }
}

fn screen<'a>(
    candidate: &FactorFingerprint,
    existing: impl Iterator<Item = (i64, &'a FactorFingerprint, Option<&'a [i64]>)>,
    threshold: f64,
    cfg: &FingerprintConfig,
    signed: bool,
) -> Result<Vec<CoarseMatch>, EvalError> {
    let mut query = FingerprintScreen::new(candidate, threshold, cfg, signed)?;
    let mut stats = CoarseStats::default();
    for (id, fp, cached) in existing {
        query.visit(id, fp, cached, &mut stats)?;
    }
    Ok(query.finish())
}

pub fn screen_prepared_batch<'a>(
    candidates: impl Iterator<Item = &'a FactorFingerprint>,
    existing: &[(i64, Arc<PreparedFingerprint>)],
    threshold: f64,
    cfg: &FingerprintConfig,
) -> (Vec<Result<Vec<CoarseMatch>, EvalError>>, CoarseStats) {
    let mut screens = candidates
        .map(|fp| FingerprintScreen::new(fp, threshold, cfg, false))
        .collect::<Vec<_>>();
    let mut stats = CoarseStats::default();
    for (id, prepared) in existing {
        for screen in &mut screens {
            if let Ok(query) = screen
                && let Err(error) =
                    query.visit(*id, &prepared.raw, Some(&prepared.norms), &mut stats)
            {
                *screen = Err(error);
            }
        }
    }
    let results = screens
        .into_iter()
        .map(|screen| screen.map(FingerprintScreen::finish))
        .collect();
    (results, stats)
}

pub fn exact_rank_corr(
    id: i64,
    a: &NeutralizedPanel,
    b: &NeutralizedPanel,
) -> Result<ExactCorrResult, EvalError> {
    if a.dates != b.dates
        || a.day_count() + 1 != a.row_offsets.len()
        || b.day_count() + 1 != b.row_offsets.len()
    {
        return Err(EvalError::InvalidConfig(
            "neutralized panel dates and rows must align".into(),
        ));
    }
    let (mut sum, mut overlap_days, mut overlap_securities) = (0.0, 0, 0);
    let mut correlation = RankCorrelation::default();
    let (mut x, mut y) = (Vec::new(), Vec::new());
    for day in 0..a.day_count() {
        let (a_row, a_values) = a.row(day);
        let (b_row, b_values) = b.row(day);
        x.clear();
        y.clear();
        let (mut i, mut j) = (0, 0);
        while let (Some(&a_index), Some(&b_index)) = (a_row.get(i), b_row.get(j)) {
            match a_index.cmp(&b_index) {
                Ordering::Less => i += 1,
                Ordering::Greater => j += 1,
                Ordering::Equal => {
                    x.push(a_values[i]);
                    y.push(b_values[j]);
                    i += 1;
                    j += 1;
                }
            }
        }
        if x.len() >= 2 {
            sum += correlation.correlation_and_x_median(&x, &y).0;
            overlap_days += 1;
            overlap_securities += x.len();
        }
    }
    let days = overlap_days.max(1) as f64;
    let mean_rank_corr = sum / days;
    Ok(ExactCorrResult {
        id,
        mean_rank_corr,
        abs_mean_rank_corr: mean_rank_corr.abs(),
        overlap_days,
        avg_overlap_securities: overlap_securities as f64 / days,
    })
}

pub(crate) fn exact_rank_corr_strict(
    id: i64,
    a: &NeutralizedPanel,
    b: &NeutralizedPanel,
) -> Result<ExactCorrResult, EvalError> {
    if a.dates != b.dates
        || a.day_count() + 1 != a.row_offsets.len()
        || b.day_count() + 1 != b.row_offsets.len()
    {
        return Err(EvalError::InvalidConfig(
            "neutralized panel dates and rows must align".into(),
        ));
    }
    let mut corr = StrictRankCorrelation::default();
    fn row(panel: &NeutralizedPanel, day: usize) -> impl Iterator<Item = (usize, f64)> + '_ {
        let (cols, values) = panel.row(day);
        cols.iter()
            .zip(values)
            .map(|(&col, &value)| (col as usize, value))
    }
    for day in 0..a.day_count() {
        corr.push(row(a, day), row(b, day));
    }
    Ok(corr.finish(id))
}

/// Strict Spearman correlation over consecutive, complete cross sections.
#[derive(Default)]
pub struct StrictRankCorrelation {
    sum: f64,
    overlap_days: usize,
    overlap_securities: usize,
    correlation: RankCorrelation,
    x: Vec<f64>,
    y: Vec<f64>,
}

impl StrictRankCorrelation {
    /// Both rows must be in increasing base-grid column order. Rank only
    /// after intersection so ties and partial coverage match the raw panel.
    pub fn push(
        &mut self,
        left: impl Iterator<Item = (usize, f64)>,
        right: impl Iterator<Item = (usize, f64)>,
    ) {
        self.x.clear();
        self.y.clear();
        let (mut a, mut b) = (left.peekable(), right.peekable());
        while let (Some(&(i, x)), Some(&(j, y))) = (a.peek(), b.peek()) {
            match i.cmp(&j) {
                Ordering::Less => {
                    a.next();
                }
                Ordering::Greater => {
                    b.next();
                }
                Ordering::Equal => {
                    self.x.push(x);
                    self.y.push(y);
                    a.next();
                    b.next();
                }
            }
        }
        if self.x.len() >= 2
            && let Some(r) = self.correlation.correlation_strict(&self.x, &self.y)
        {
            self.sum += r;
            self.overlap_days += 1;
            self.overlap_securities += self.x.len();
        }
    }

    pub fn finish(self, id: i64) -> ExactCorrResult {
        let days = self.overlap_days.max(1) as f64;
        let mean_rank_corr = if self.overlap_days == 0 {
            f64::NAN
        } else {
            self.sum / days
        };
        ExactCorrResult {
            id,
            mean_rank_corr,
            abs_mean_rank_corr: mean_rank_corr.abs(),
            overlap_days: self.overlap_days,
            avg_overlap_securities: self.overlap_securities as f64 / days,
        }
    }
}

fn neutralized_values(
    obs: &crate::universe::Observation<'_>,
    mode: NeutralizeMode,
    neutralizer: &mut CrossSectionNeutralizer,
    values: &mut Vec<f64>,
) {
    neutralizer.neutralize_values_vec(obs, mode, values);
}

struct FingerprintRows {
    indices: Vec<usize>,
    cursor: usize,
    data: Vec<i8>,
    coverage: f64,
}
impl FingerprintRows {
    fn new(days: usize, width: usize, sample_days: usize) -> Self {
        let indices = sample_day_indices(days, sample_days);
        Self {
            cursor: 0,
            data: vec![0; indices.len() * width],
            indices,
            coverage: 0.,
        }
    }
}

impl EvalContext<'_> {
    pub fn avg_universe_size(&self) -> f64 {
        let window = self.sample_observation_range();
        let days = window.len();
        let total: usize = window.map(|day| self.observation_mask_count(day)).sum();
        total as f64 / days.max(1) as f64
    }

    pub(crate) fn fingerprint_security_count(&self) -> usize {
        self.fingerprint_columns
            .as_ref()
            .map_or_else(|| self.security_count(), |fc| fc.width())
    }

    pub fn fingerprint_dimensions(&self, fp_config: &FingerprintConfig) -> (usize, usize) {
        (
            self.fingerprint_security_count(),
            self.sample_observation_range()
                .len()
                .min(fp_config.sample_days),
        )
    }

    pub fn panel_cache_scope(&self, config: &EvalConfig) -> String {
        let bytes = serde_json::to_vec(&(
            "panel_v3",
            self.manifest_id.as_str(),
            self.latest.to_string(),
            config.start.to_string(),
            config.end.unwrap_or(self.latest).to_string(),
            config.sample_universe(),
            config.min_list_days,
            self.mode(),
            config.decay,
            config.resolved_benchmark().to_string(),
            &config.param_overrides,
        ))
        .expect("serializable panel config");
        format!("{:x}", Sha256::digest(bytes))
    }

    pub fn fingerprint_config_hash(
        &self,
        config: &EvalConfig,
        fp_config: &FingerprintConfig,
    ) -> String {
        if config.scope_universe.is_some() {
            return fp_config.scoped_window_hash(&self.base_eval_config_hash(config));
        }
        let bytes = serde_json::to_vec(&(
            "fp_v2",
            self.manifest_id.as_str(),
            self.latest.to_string(),
            config.start.to_string(),
            config.end.unwrap_or(self.latest).to_string(),
            config.universe.to_string(),
            config.min_list_days,
            self.mode(),
            fp_config.sample_days,
        ))
        .expect("serializable fingerprint config");
        let mut hash = Sha256::new();
        hash.update(bytes);
        if let Some(benchmark) = config.benchmark
            && benchmark != config.default_benchmark()
        {
            hash.update(benchmark.to_string());
        }
        format!("{:x}", hash.finalize())
    }

    pub fn extract_neutralized_panel(
        &self,
        spec: &FactorSpec,
        config: &EvalConfig,
    ) -> Result<NeutralizedPanel, EvalError> {
        self.check_config(config)?;
        let (_, checked) = prepare_factor(spec, config)?;
        let (values, _) = self.evaluate_factor_signal(&checked)?;
        let sample = self.build_sample_from_factor_signal(&values, checked.warmup_days)?;
        Ok(self.neutralized_panel_from_sample(sample))
    }

    pub fn extract_neutralized_panel_from_signal(
        &self,
        values: &[f64],
        warmup_days: usize,
        config: &EvalConfig,
    ) -> Result<NeutralizedPanel, EvalError> {
        self.check_projection_config(config)?;
        let sample = self.build_sample_from_factor_signal(values, warmup_days)?;
        Ok(self.neutralized_panel_from_sample(sample))
    }

    fn neutralized_panel_from_sample(
        &self,
        sample: crate::universe::Sample<'_>,
    ) -> NeutralizedPanel {
        let security_count = self.security_count();
        let mut neutralizer = CrossSectionNeutralizer::default();
        let mut values = Vec::new();
        let days = sample.observations.len() - sample.first;
        let mut panel = NeutralizedPanel::empty(Vec::with_capacity(days), security_count, 0.0);
        let observations = &sample.observations[sample.first..];
        let cells = observations.iter().map(|obs| obs.members.len()).sum();
        panel.cols.reserve_exact(cells);
        panel.values.reserve_exact(cells);
        let mut coverage = 0.0;
        for (offset, obs) in observations.iter().enumerate() {
            panel.dates.push(obs.date);
            let mask_count = self.observation_mask_count(sample.first + offset).max(1);
            coverage += obs.members.len() as f64 / mask_count as f64;
            neutralized_values(obs, self.mode(), &mut neutralizer, &mut values);
            panel.push_row(obs.members.iter().copied().zip(values.iter().copied()));
        }
        panel.coverage_ratio = (coverage / days.max(1) as f64).clamp(0.0, 1.0);
        panel.compact();
        panel
    }

    fn stream_projection(
        &self,
        signal: &[f64],
        mut builder: Option<rank_panel::PanelBuilder>,
        mut fp: Option<&mut FingerprintRows>,
    ) -> Option<DedupRankPanel> {
        let width = self.security_count();
        let fp_proj = self.fingerprint_columns.as_ref();
        let fp_width = self.fingerprint_security_count();
        let mode = self.mode();
        let mut neutralizer = CrossSectionNeutralizer::default();
        let mut members = Vec::with_capacity(width);
        let mut values = Vec::with_capacity(width);
        let mut workspace = RankWorkspace::default();
        let mut ranks = Vec::new();
        for (day, o) in self.sample_observation_range().enumerate() {
            let obs = self.observation_at(signal, o, members);
            let out = fp.as_deref_mut().and_then(|f| {
                f.coverage +=
                    obs.members.len() as f64 / self.observation_mask_count(o).max(1) as f64;
                if f.indices.get(f.cursor) != Some(&day) {
                    return None;
                }
                let start = f.cursor * fp_width;
                f.cursor += 1;
                Some(&mut f.data[start..start + fp_width])
            });
            if builder.is_some() || out.is_some() {
                neutralized_values(&obs, mode, &mut neutralizer, &mut values);
                let order = workspace.sort(&values);
                if let Some(builder) = &mut builder {
                    if values.iter().any(|v| v.is_nan()) {
                        return None;
                    }
                    builder.push(obs.date, &obs.members, &values, order);
                }
                // Reuse daily sorted order on sampled days for bit-exact fingerprints.
                if let Some(output) = out
                    && values.len() >= 2
                {
                    workspace.fill_ranks(&values, &mut ranks);
                    quantize_ranks(obs.members.iter().copied(), &ranks, fp_proj, output);
                }
            }
            members = obs.members;
        }
        builder.and_then(rank_panel::PanelBuilder::finish)
    }

    pub fn extract_dedup_panel(
        &self,
        spec: &FactorSpec,
        config: &EvalConfig,
    ) -> Result<DedupRankPanel, EvalError> {
        self.check_projection_config(config)?;
        let (_, checked) = prepare_factor(spec, config)?;
        let (values, _) = self.evaluate_factor_signal(&checked)?;
        self.rank_panel(&values, checked.warmup_days, config)
    }

    /// Project a signal already aligned to this view. Matrix comparisons
    /// consume ranks only and can use a view without simulation prices.
    pub fn extract_dedup_panel_from_signals(
        &self,
        values: &[f64],
        config: &EvalConfig,
    ) -> Result<DedupRankPanel, EvalError> {
        self.check_projection_config(config)?;
        self.rank_panel(values, 0, config)
    }

    fn rank_panel(
        &self,
        values: &[f64],
        warmup_days: usize,
        config: &EvalConfig,
    ) -> Result<DedupRankPanel, EvalError> {
        let signal = self.observation_values(values, warmup_days)?;
        // Stream signal into Dense codes, avoiding the 60MiB CSR peak.
        if let Some(builder) = rank_panel::PanelBuilder::new(
            self.sample_observation_range().len(),
            self.security_count(),
        ) && let Some(panel) = self.stream_projection(signal, Some(builder), None)
        {
            return Ok(panel);
        }
        let raw = self.extract_neutralized_panel_from_signal(signal, warmup_days, config)?;
        Ok(DedupRankPanel::new(Arc::new(raw)))
    }

    pub fn dedup_panel_and_fingerprint(
        &self,
        values: &[f64],
        warmup_days: usize,
        config: &EvalConfig,
        fp_config: &FingerprintConfig,
    ) -> Result<(DedupRankPanel, FactorFingerprint), EvalError> {
        self.check_config(config)?;
        let signal = self.observation_values(values, warmup_days)?;
        let days = self.sample_observation_range().len();
        let panel_width = self.security_count();
        let fp_width = self.fingerprint_security_count();
        if let Some(builder) = rank_panel::PanelBuilder::new(days, panel_width) {
            let mut rows = FingerprintRows::new(days, fp_width, fp_config.sample_days);
            if let Some(panel) = self.stream_projection(signal, Some(builder), Some(&mut rows)) {
                return Ok((
                    panel,
                    self.finish_fingerprint(
                        config,
                        fp_config,
                        fp_width,
                        rows.indices.len(),
                        (rows.coverage / days.max(1) as f64).clamp(0., 1.),
                        rows.data,
                    ),
                ));
            }
        }
        // Fall back to Raw on sparse, wide, NaN, or non-shrinking panels.
        let raw = self.extract_neutralized_panel_from_signal(values, warmup_days, config)?;
        let fp = self.fingerprint_from_panel(&raw, config, fp_config);
        Ok((DedupRankPanel::new(Arc::new(raw)), fp))
    }

    pub fn extract_neutralized_panel_from_signals(
        &self,
        values: &[f64],
        config: &EvalConfig,
    ) -> Result<NeutralizedPanel, EvalError> {
        self.extract_neutralized_panel_from_signal(values, 0, config)
    }

    pub fn extract_fingerprint_from_signals(
        &self,
        values: &[f64],
        config: &EvalConfig,
        fp_cfg: &FingerprintConfig,
    ) -> Result<(NeutralizedPanel, FactorFingerprint), EvalError> {
        let panel = self.extract_neutralized_panel_from_signals(values, config)?;
        let fingerprint = self.fingerprint_from_panel(&panel, config, fp_cfg);
        Ok((panel, fingerprint))
    }

    pub fn extract_fingerprint(
        &self,
        spec: &FactorSpec,
        config: &EvalConfig,
        fp_config: &FingerprintConfig,
    ) -> Result<FactorFingerprint, EvalError> {
        self.check_config(config)?;
        let (_, checked) = prepare_factor(spec, config)?;
        let (values, _) = self.evaluate_factor_signal(&checked)?;
        self.fingerprint_from_signal(&values, checked.warmup_days, config, fp_config)
    }
    pub fn fingerprint_from_signal(
        &self,
        values: &[f64],
        warmup_days: usize,
        config: &EvalConfig,
        fp_config: &FingerprintConfig,
    ) -> Result<FactorFingerprint, EvalError> {
        self.check_config(config)?;
        let signal = self.observation_values(values, warmup_days)?;
        let days = self.sample_observation_range().len();
        let fp_width = self.fingerprint_security_count();
        let mut rows = FingerprintRows::new(days, fp_width, fp_config.sample_days);
        self.stream_projection(signal, None, Some(&mut rows));
        Ok(self.finish_fingerprint(
            config,
            fp_config,
            fp_width,
            rows.indices.len(),
            (rows.coverage / days.max(1) as f64).clamp(0., 1.),
            rows.data,
        ))
    }

    pub fn fingerprint_from_panel(
        &self,
        panel: &NeutralizedPanel,
        config: &EvalConfig,
        fp_config: &FingerprintConfig,
    ) -> FactorFingerprint {
        let indices = sample_day_indices(panel.day_count(), fp_config.sample_days);
        let projection = self
            .fingerprint_columns
            .as_ref()
            .filter(|_| panel.security_count == self.security_count());
        let width = projection.map_or(panel.security_count, |fc| fc.width());
        let mut data = vec![0; indices.len() * width];
        let mut workspace = RankWorkspace::default();
        let mut ranks = Vec::new();
        for (output, &index) in data.chunks_exact_mut(width.max(1)).zip(&indices) {
            let (cols, values) = panel.row(index);
            quantize_row(cols, values, projection, output, &mut workspace, &mut ranks);
        }
        self.finish_fingerprint(
            config,
            fp_config,
            width,
            indices.len(),
            panel.coverage_ratio,
            data,
        )
    }

    fn finish_fingerprint(
        &self,
        config: &EvalConfig,
        fp_config: &FingerprintConfig,
        width: usize,
        sample_days: usize,
        coverage_ratio: f64,
        data: Vec<i8>,
    ) -> FactorFingerprint {
        FactorFingerprint {
            fp_config_hash: qsuite_factor_types::FingerprintConfigHash::new(
                self.fingerprint_config_hash(config, fp_config),
            )
            .expect("sha256 fingerprint config hash is non-empty"),
            data_latest_date: self.latest,
            start_date: config.start,
            end_date: config.end.unwrap_or(self.latest),
            universe: config.sample_universe(),
            neutralize: self.mode(),
            sample_days,
            security_count: width,
            coverage_ratio,
            data,
        }
    }
}

pub fn aligned_signals<'a>(
    source: &DataView,
    target: &DataView,
    values: &'a [f64],
) -> Result<std::borrow::Cow<'a, [f64]>, EvalError> {
    let width = source.securities().len();
    if source.latest_trade_date() != target.latest_trade_date()
        || source.obs_dates() != target.obs_dates()
        || values.len() != source.obs_dates().len() * width
    {
        return Err(EvalError::InvalidConfig(
            "inconsistent GRU observation grid".into(),
        ));
    }
    let source_ids = source.securities().iter().map(|s| s.security_id);
    let target_ids = target.securities().iter().map(|s| s.security_id);
    if source_ids.clone().eq(target_ids.clone()) {
        return Ok(values.into());
    }
    let cols: std::collections::BTreeMap<_, _> =
        source_ids.enumerate().map(|(i, id)| (id, i)).collect();
    let indices: Vec<_> = target_ids.map(|id| cols.get(&id).copied()).collect();
    let mut aligned = Vec::with_capacity(target.obs_dates().len() * indices.len());
    for row in values.chunks_exact(width.max(1)) {
        aligned.extend(
            indices
                .iter()
                .map(|index| index.map_or(f64::NAN, |i| row[i])),
        );
    }
    Ok(aligned.into())
}

/// Retain the matrix's coordinate system without pinning a second market panel.
pub struct CorrelationGrid {
    manifest: qsuite_data_engine::ManifestId,
    latest: TradeDate,
    dates: Vec<TradeDate>,
    first: usize,
    columns: BTreeMap<qsuite_core::SecurityId, usize>,
}

impl CorrelationGrid {
    pub fn new(base: &DataView) -> Self {
        Self {
            manifest: base.manifest_id.clone(),
            latest: base.latest_trade_date(),
            dates: base.obs_dates().to_vec(),
            first: base.first,
            columns: base
                .securities()
                .iter()
                .enumerate()
                .map(|(i, s)| (s.security_id, i))
                .collect(),
        }
    }
    pub fn days(&self) -> usize {
        self.dates.len() - self.first
    }
    pub fn width(&self) -> usize {
        self.columns.len()
    }

    pub fn projector<'a>(
        &self,
        source: &'a DataView,
        config: &EvalConfig,
    ) -> Result<NeutralizedRows<'a>, EvalError> {
        let ctx = EvalContext(source);
        ctx.check_projection_config(config)?;
        if self.manifest != source.manifest_id
            || self.latest != source.latest_trade_date()
            || self.dates != source.obs_dates()
            || self.first != source.first
        {
            return Err(EvalError::InvalidConfig(
                "inconsistent correlation observation grid".into(),
            ));
        }
        Ok(NeutralizedRows {
            ctx,
            columns: source
                .securities()
                .iter()
                .map(|s| self.columns.get(&s.security_id).copied())
                .collect(),
            members: Vec::new(),
            values: Vec::new(),
            neutralizer: CrossSectionNeutralizer::default(),
        })
    }
}

/// Project source observations onto the matrix grid one cross section at a time.
pub struct NeutralizedRows<'a> {
    ctx: EvalContext<'a>,
    columns: Vec<Option<usize>>,
    members: Vec<usize>,
    values: Vec<f64>,
    neutralizer: CrossSectionNeutralizer,
}

impl NeutralizedRows<'_> {
    pub fn project(
        &mut self,
        observation: usize,
        signal: &[f64],
    ) -> Result<(&[usize], &[f64]), EvalError> {
        if signal.len() != self.columns.len()
            || !self.ctx.sample_observation_range().contains(&observation)
        {
            return Err(EvalError::InvalidConfig(
                "invalid correlation observation row".into(),
            ));
        }
        // For a fixed manifest and config the mask, risk, industry and size
        // inputs depend only on (date, security). Warmup can widen the source.
        // Exclude extra columns and restore base order *before* any reduction.
        let mut obs =
            self.ctx
                .observation_row(signal, observation, std::mem::take(&mut self.members));
        obs.members.retain(|&i| self.columns[i].is_some());
        obs.members.sort_unstable_by_key(|&i| self.columns[i]);
        neutralized_values(
            &obs,
            self.ctx.mode(),
            &mut self.neutralizer,
            &mut self.values,
        );
        self.members = obs.members;
        for i in &mut self.members {
            *i = self.columns[*i].unwrap();
        }
        Ok((&self.members, &self.values))
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn formula_and_evaluated_signals_produce_identical_dedup_fingerprints() {
        let mut config = EvalConfig::new("2024-01-04".parse().unwrap());
        config.neutralize = Some(NeutralizeMode::Market);
        let context = EvalContext(&EvalContext::fingerprint_fixture(&config));
        let spec = FactorSpec::parse_toml("[steps]\noutput = 'close'").unwrap();
        let (_, values) = context.evaluate_with_signal(&spec, &config).unwrap();
        let values = &values;
        let fp_config = FingerprintConfig::default();
        let expected = context
            .extract_fingerprint(&spec, &config, &fp_config)
            .unwrap();
        let (_, actual) = context
            .extract_fingerprint_from_signals(values, &config, &fp_config)
            .unwrap();
        assert_eq!(
            serde_json::to_vec(&actual).unwrap(),
            serde_json::to_vec(&expected).unwrap()
        );
        assert!(
            context
                .extract_neutralized_panel_from_signals(&[], &config)
                .is_err()
        );
    }

    use super::*;
    use crate::{ExecPriceMode, UniverseSpec};

    fn config() -> EvalConfig {
        let mut config = EvalConfig::new("2024-01-04".parse().unwrap());
        config.universe = UniverseSpec::AllStock;
        config.neutralize = Some(NeutralizeMode::None);
        config
    }

    #[test]
    fn correlation_grid_matches_aligned_projection_and_rejects_inconsistent_rows() {
        use qsuite_core::RiskStatus;
        use qsuite_factor::{BuiltinField, ColumnBuffer, UniverseMask};
        for mode in [
            NeutralizeMode::Market,
            NeutralizeMode::MarketSize,
            NeutralizeMode::SectorSize,
        ] {
            let mut cfg = config();
            cfg.neutralize = Some(mode);
            cfg.decay = 2;
            let mut base = EvalContext::fingerprint_fixture(&cfg);
            let cells = base.panel.rows() * 5;
            base.mask = UniverseMask::new(base.panel.rows(), 5, vec![true; cells]).unwrap();
            base.panel.risk_status =
                ColumnBuffer::contiguous(vec![Some(RiskStatus::Normal); cells], 5);
            base.panel.loaded.numeric.insert(
                BuiltinField::CircCap,
                ColumnBuffer::contiguous([15., 12., 2., 5., 7.].repeat(cells / 5), 5),
            );
            base.obs_groups.fill(vec![1, 1, 1, 2, 2]);
            let grid = CorrelationGrid::new(&base);
            let mut source = base.clone();
            source.panel.securities.reverse();
            source.panel.securities[0].security_id = "600500.SH".parse().unwrap();
            source.panel.loaded.numeric.insert(
                BuiltinField::CircCap,
                ColumnBuffer::contiguous([7., 5., 2., 12., 15.].repeat(cells / 5), 5),
            );
            source.obs_groups.fill(vec![2, 2, 1, 1, 1]);
            let signal = [1e20, 1., 1e16, -1e16, 2.].repeat(base.obs_dates.len());
            let aligned = aligned_signals(&source, &base, &signal).unwrap();
            let expected = EvalContext(&base)
                .extract_neutralized_panel_from_signals(&aligned, &cfg)
                .unwrap();
            let mut rows = grid.projector(&source, &cfg).unwrap();
            assert_eq!(grid.days(), expected.day_count());
            assert_eq!(grid.width(), 5);
            for day in 0..grid.days() {
                let o = day + base.first;
                let (cols, vals) = rows.project(o, &signal[o * 5..o * 5 + 5]).unwrap();
                let (want_cols, want_vals) = expected.row(day);
                assert_eq!(cols, &[0, 1, 2, 3]);
                assert!(cols.iter().map(|&i| i as u32).eq(want_cols.iter().copied()));
                assert!(
                    vals.iter()
                        .map(|v| v.to_bits())
                        .eq(want_vals.iter().map(|v| v.to_bits()))
                );
            }
            assert!(rows.project(0, &signal[..5]).is_err());
            assert!(rows.project(base.first, &[]).is_err());
            source.obs_dates.pop();
            assert!(grid.projector(&source, &cfg).is_err());
        }
    }

    #[test]
    fn strict_stream_intersects_before_ranking_and_skips_degenerate_days() {
        let mut corr = StrictRankCorrelation::default();
        corr.push(
            [(0, 1.), (1, 2.)].into_iter(),
            [(2, 1.), (3, 2.)].into_iter(),
        );
        corr.push(
            [(0, 1.), (1, 1.)].into_iter(),
            [(0, 1.), (1, 2.)].into_iter(),
        );
        corr.push(
            [(0, 1.), (1, 3.), (2, 2.), (4, 3.)].into_iter(),
            [(0, 7.), (1, 3.), (3, 6.), (4, 3.)].into_iter(),
        );
        let result = corr.finish(42);
        assert_eq!((result.id, result.overlap_days), (42, 1));
        assert_eq!(result.mean_rank_corr.to_bits(), (-1.0_f64).to_bits());
        assert_eq!(result.avg_overlap_securities.to_bits(), 3.0_f64.to_bits());
        let empty = StrictRankCorrelation::default().finish(17);
        assert!(empty.mean_rank_corr.is_nan() && empty.abs_mean_rank_corr.is_nan());
        assert_eq!(empty.overlap_days, 0);
    }

    fn panel(width: usize, rows: Vec<Vec<(usize, f64)>>) -> NeutralizedPanel {
        NeutralizedPanel::from_rows(
            (1..=rows.len())
                .map(|day| format!("2024-01-{day:02}").parse().unwrap())
                .collect(),
            width,
            rows,
            0.9,
        )
    }

    #[test]
    fn csr_preserves_bits_and_accounts_for_compact_storage() {
        let config = config();
        let ctx = EvalContext(&EvalContext::fingerprint_fixture(&config));
        let next = 1.0_f64 + f64::EPSILON;
        let a = panel(3, vec![vec![], vec![(0, 1.0), (2, next)], vec![(1, -0.0)]]);
        assert_eq!(a.day_count(), 3);
        assert_eq!(a.row_offsets, [0, 0, 2, 3]);
        assert_eq!(a.cols, [0, 2, 1]);
        assert_eq!(a.row(1).1[1].to_bits(), next.to_bits());
        assert_eq!(a.row(2).1[0].to_bits(), (-0.0_f64).to_bits());
        assert_eq!(
            a.heap_bytes(),
            size_of::<NeutralizedPanel>()
                + 3 * size_of::<TradeDate>()
                + 7 * size_of::<u32>()
                + 3 * size_of::<f64>()
        );
        let b = panel(3, vec![vec![], vec![(0, 3.0), (2, 1.0)], vec![]]);
        let corr = exact_rank_corr(1, &a, &b).unwrap();
        assert_eq!(corr.mean_rank_corr.to_bits(), (-1.0_f64).to_bits());
        assert_eq!(corr.overlap_days, 1);
        let fp = ctx.fingerprint_from_panel(&a, &config, &FingerprintConfig::default());
        assert_eq!(fp.data, [0, 0, 0, -73, 0, 73, 0, 0, 0]);
        assert_eq!(fp.coverage_ratio.to_bits(), 0.9_f64.to_bits());
    }

    #[test]
    fn panel_cache_refreshes_recency_and_invalidates_all_scopes() {
        let p = DedupRankPanel::new(Arc::new(panel(2, vec![vec![(0, 1.0)]])));
        let bytes = p.heap_bytes();
        let cache = DedupPanelCache::new(2 * bytes);
        cache.insert("a", 1, p.clone(), None);
        cache.insert("a", 2, p.clone(), None);
        assert!(cache.get("b", 1).is_none());
        assert!(cache.get("a", 1).unwrap().shares_storage(&p));
        cache.insert("b", 1, p.clone(), None);
        assert!(cache.get("a", 2).is_none());
        assert_eq!(cache.len(), 2);
        assert_eq!(cache.used_bytes(), cache.max_bytes());
        cache.invalidate_factor(1);
        assert!(cache.is_empty());
        assert_eq!(cache.used_bytes(), 0);
    }

    #[test]
    fn panel_cache_skips_disabled_and_oversized_replacements() {
        let small = DedupRankPanel::new(Arc::new(panel(2, vec![vec![]])));
        let large = DedupRankPanel::new(Arc::new(panel(2, vec![vec![(1, 1.0)]])));
        for limit in [0, small.heap_bytes()] {
            let cache = DedupPanelCache::new(limit);
            cache.insert("a", 1, small.clone(), None);
            cache.insert("a", 1, small.clone(), None);
            assert_eq!(cache.used_bytes(), limit);
            cache.insert("a", 1, large.clone(), None);
            assert_eq!(cache.used_bytes(), 0);
            assert!(cache.get("a", 1).is_none());
        }
    }

    fn panel_source() -> RecomputedPanelSource {
        RecomputedPanelSource {
            manifest: "snapshot".to_owned(),
            warmup: 80,
            eval_start_idx: 79,
            sim_context: None,
            expression: Arc::from("close"),
        }
    }

    #[test]
    fn compact_cache_preserves_priority_eviction_and_verifies_recomputation_context() {
        let source = panel_source();
        let p = DedupRankPanel::new(Arc::new(panel(
            768,
            vec![(0..768).map(|i| (i, i as f64)).collect()],
        )));
        assert!(p.heap_bytes() * 4 < p.raw_bytes());
        let cache = DedupPanelCache::new(2 * p.raw_bytes());
        for id in 1..=4 {
            cache.insert("a", id, p.clone(), Some(source.clone()));
        }
        assert_eq!(cache.len(), 4);
        assert_eq!(cache.used_bytes(), 4 * p.heap_bytes());
        assert!(cache.get("a", 1).is_none());
        assert!(cache.get("a", 2).is_none());
        assert!(cache.get("a", 3).is_some());
        assert!(
            cache
                .get_checked("a", 3, Some("close"), Some("snapshot"), Some(768))
                .is_some()
        );
        assert!(
            cache
                .get_checked("a", 3, Some("close"), Some("snapshot"), Some(769))
                .is_none()
        );
        assert!(
            cache
                .get_checked("a", 3, Some("open"), Some("snapshot"), Some(768))
                .is_none()
        );
        assert!(
            cache
                .get_checked("a", 3, Some("close"), Some("backfilled"), Some(768))
                .is_none()
        );
        assert!(cache.reusable("a", 1, &source).is_some());
        assert!(cache.reusable("b", 1, &source).is_none());
        for different in [
            RecomputedPanelSource {
                warmup: 81,
                ..source.clone()
            },
            RecomputedPanelSource {
                eval_start_idx: 80,
                ..source.clone()
            },
            RecomputedPanelSource {
                manifest: "changed".to_owned(),
                ..source.clone()
            },
            RecomputedPanelSource {
                expression: Arc::from("open"),
                ..source.clone()
            },
        ] {
            assert!(cache.reusable("a", 1, &different).is_none());
        }
        let saved = cache.reusable("a", 1, &source).unwrap();
        cache.insert("a", 1, saved, Some(source.clone()));
        assert!(cache.get("a", 4).is_none());
        assert!(cache.get("a", 3).is_some());
        assert!(cache.get("a", 1).is_some());
        cache.invalidate_factor(2);
        assert!(cache.reusable("a", 2, &source).is_none());
        for id in 5..=35 {
            cache.insert("a", id, p.clone(), Some(source.clone()));
            assert!(cache.used_bytes() <= cache.max_bytes());
        }
        assert!(cache.reusable("a", 1, &source).is_none());
        assert_eq!(cache.len(), cache.max_bytes() / p.heap_bytes());
        cache.insert("a", 33, p.clone(), None);
        assert!(cache.reusable("a", 33, &source).is_none());
        assert!(cache.get("a", 33).is_some());
    }

    #[test]
    fn matrix_panels_share_the_budget_without_displacing_priority_entries() {
        let p = DedupRankPanel::new(Arc::new(panel(
            1024,
            vec![(0..1024).map(|i| (i, i as f64)).collect()],
        )));
        let cache = DedupPanelCache::new(p.raw_bytes());
        cache.insert("mining", 1, p.clone(), None);
        cache.set_resident_target(3 * p.heap_bytes());
        let source = panel_source();
        let put = |scope, id| cache.insert_reusable(scope, id, p.clone(), source.clone());
        put("mining", 1);
        assert!(cache.reusable("mining", 1, &source).is_none());
        put("corr", 1);
        put("corr", 2);
        assert_eq!(cache.len(), 3);
        assert!(cache.get("corr", 1).is_none());
        assert!(cache.reusable("corr", 1, &source).is_some());
        put("corr", 3);
        assert!(cache.reusable("corr", 1, &source).is_some());
        assert!(cache.reusable("corr", 2, &source).is_none());
        assert!(cache.reusable("corr", 3, &source).is_some());
        assert_eq!(cache.used_bytes(), 3 * p.heap_bytes());
        cache.set_resident_target(0);
        put("corr", 2);
        assert_eq!(cache.len(), 1);
        assert!(cache.get("mining", 1).is_some());
    }

    #[test]
    fn memory_pressure_only_sheds_secondary_panels() {
        let p = DedupRankPanel::new(Arc::new(panel(
            1024,
            vec![(0..1024).map(|i| (i, i as f64)).collect()],
        )));
        let cache = DedupPanelCache::new(2 * p.raw_bytes());
        for i in 1..=5 {
            cache.insert("x", i, p.clone(), Some(panel_source()));
        }
        assert_eq!(cache.len(), 5);
        cache.set_resident_target(0);
        assert_eq!(cache.len(), 2);
        assert!(cache.reusable("x", 3, &panel_source()).is_none());
        assert!(cache.get("x", 4).is_some());
        cache.insert("x", 6, p.clone(), Some(panel_source()));
        assert!(cache.get("x", 5).is_none());
        assert!(cache.get("x", 4).is_some());
        assert_eq!(cache.len(), 2);
        cache.set_resident_target(usize::MAX);
        cache.insert("x", 7, p.clone(), Some(panel_source()));
        assert_eq!(cache.len(), 3);
        assert_eq!(cache.used_bytes(), 3 * p.heap_bytes());
    }

    #[test]
    fn compressed_priority_hits_match_raw_lru_after_mixed_updates() {
        let panels: Vec<_> = [500, 10, 901, 129, 19, 2000]
            .map(|n| {
                DedupRankPanel::new(Arc::new(panel(
                    n,
                    vec![(0..n).map(|i| (i, i as f64)).collect()],
                )))
            })
            .into();
        let cap = panels[2].raw_bytes() * 2;
        let cache = DedupPanelCache::new(cap);
        let mut lru = Vec::<(i64, usize)>::new();
        let mut seed = 91u64;
        for _ in 0..800 {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            let id = (seed >> 32) as i64 % 11;
            let prev = lru.iter().position(|&(k, _)| k == id);
            match seed % 6 {
                0 => {
                    cache.invalidate_factor(id);
                    lru.retain(|&(k, _)| k != id);
                }
                1 | 2 => {
                    let actual = cache.get("s", id);
                    assert_eq!(actual.is_some(), prev.is_some());
                    if let Some(i) = prev {
                        let item = lru.remove(i);
                        lru.push(item);
                    }
                }
                _ => {
                    let p = panels[(seed >> 24) as usize % panels.len()].clone();
                    let size = p.raw_bytes();
                    cache.insert("s", id, p, Some(panel_source()));
                    lru.retain(|&(k, _)| k != id);
                    if size <= cap {
                        lru.push((id, size));
                        while lru.iter().map(|&(_, n)| n).sum::<usize>() > cap {
                            lru.remove(0);
                        }
                    }
                }
            }
            let state = cache.lock();
            assert!(state.used_bytes <= cap);
            assert_eq!(
                state.priority_bytes,
                lru.iter().map(|&(_, n)| n).sum::<usize>()
            );
            assert!(
                state
                    .priority
                    .values()
                    .map(|(_, id)| *id)
                    .eq(lru.iter().map(|&(k, _)| k))
            );
            assert_eq!(
                state.priority.len() + state.secondary.len(),
                state.entries.len()
            );
            assert_eq!(
                state.used_bytes,
                state
                    .entries
                    .values()
                    .map(|e| e.panel.heap_bytes())
                    .sum::<usize>()
            );
        }
    }

    fn near(actual: f64, expected: f64, tolerance: f64) {
        assert!(
            (actual - expected).abs() < tolerance,
            "{actual} differs from {expected} by at least {tolerance}"
        );
    }

    #[test]
    fn neutralized_panel_from_signal_matches_factor_bit_for_bit() {
        let mut config = config();
        config.neutralize = Some(NeutralizeMode::Sector);
        let ctx = EvalContext(&EvalContext::fingerprint_fixture(&config));
        let spec = FactorSpec::parse_toml("[steps]\noutput = 'close'").unwrap();
        let (report, signal) = ctx.evaluate_with_signal(&spec, &config).unwrap();
        let actual = ctx
            .extract_neutralized_panel_from_signal(&signal, report.config.warmup_days, &config)
            .unwrap();
        let expected = ctx.extract_neutralized_panel(&spec, &config).unwrap();

        let row_bits = |panel: &NeutralizedPanel| {
            (0..panel.day_count())
                .map(|day| {
                    let (cols, values) = panel.row(day);
                    cols.iter()
                        .zip(values)
                        .map(|(&id, &value)| (id, value.to_bits()))
                        .collect::<Vec<_>>()
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(actual.dates, expected.dates);
        assert_eq!(actual.security_count, expected.security_count);
        assert_eq!(
            actual.coverage_ratio.to_bits(),
            expected.coverage_ratio.to_bits()
        );
        assert!(!actual.values.is_empty());
        assert_eq!(row_bits(&actual), row_bits(&expected));
    }

    #[test]
    fn average_universe_size_matches_coverage_adjusted_pool_count_for_one_day() {
        let mut config = config();
        config.decay = 3;
        config.end = Some("2024-01-05".parse().unwrap());
        let ctx = EvalContext(&EvalContext::fingerprint_fixture(&config));
        let spec = FactorSpec::parse_toml("[steps]\noutput = 'close'").unwrap();
        let report = ctx.evaluate(&spec, &config).unwrap();
        let panel = ctx.extract_neutralized_panel(&spec, &config).unwrap();
        assert_eq!(
            ctx.avg_universe_size(),
            report.portfolio.avg_pool_count / panel.coverage_ratio
        );
    }

    #[test]
    fn average_universe_size_counts_empty_mask_dates() {
        let mut config = config();
        config.decay = 3;
        let ctx = EvalContext(&EvalContext::fingerprint_fixture(&config));
        let spec = FactorSpec::parse_toml("[steps]\noutput = 'close'").unwrap();
        let report = ctx.evaluate(&spec, &config).unwrap();
        let panel = ctx.extract_neutralized_panel(&spec, &config).unwrap();
        near(ctx.avg_universe_size(), 2.0, 1e-12);
        near(
            report.portfolio.avg_pool_count / panel.coverage_ratio,
            4.0,
            1e-12,
        );
    }

    #[test]
    fn average_universe_size_is_zero_for_an_empty_window() {
        let mut config = config();
        config.start = "2024-01-06".parse().unwrap();
        assert_eq!(
            EvalContext(&EvalContext::fingerprint_fixture(&config)).avg_universe_size(),
            0.0
        );
    }

    #[test]
    fn sampling_includes_endpoints_and_handles_large_day_counts() {
        assert!(sample_day_indices(0, 60).is_empty());
        assert!(sample_day_indices(12, 0).is_empty());
        assert_eq!(sample_day_indices(4, 4), vec![0, 1, 2, 3]);
        assert_eq!(sample_day_indices(4, 60), vec![0, 1, 2, 3]);
        assert_eq!(sample_day_indices(8, 1), vec![4]);
        assert_eq!(sample_day_indices(9, 1), vec![4]);
        assert_eq!(sample_day_indices(11, 4), vec![0, 3, 6, 10]);
        let last = usize::MAX - 1;
        assert_eq!(sample_day_indices(usize::MAX, 3), vec![0, last / 2, last]);
    }

    #[test]
    fn quantization_scatters_ties_and_zeroes_missing_or_degenerate_rows() {
        let config = config();
        let ctx = EvalContext(&EvalContext::fingerprint_fixture(&config));
        let panel = panel(
            5,
            vec![
                vec![(0, 1.0), (2, 1.0), (3, 4.0)],
                vec![(0, 0.0), (1, 0.0), (2, 0.0), (3, 0.0), (4, 10.0)],
                vec![(0, 3.0), (3, 3.0)],
                vec![(4, 2.0)],
                vec![],
            ],
        );
        let mut fp_config = FingerprintConfig::default();
        let fingerprint = ctx.fingerprint_from_panel(&panel, &config, &fp_config);
        assert_eq!(fingerprint.sample_days, 5);
        assert_eq!(fingerprint.security_count, 5);
        assert_eq!(&fingerprint.data[..5], &[-52, 0, -52, 104, 0]);
        assert_eq!(&fingerprint.data[5..10], &[-37, -37, -37, -37, 127]);
        assert_eq!(&fingerprint.data[10..], &[0; 15]);
        fp_config.sample_days = 2;
        let sampled = ctx.fingerprint_from_panel(&panel, &config, &fp_config);
        assert_eq!(sampled.sample_days, 2);
        assert_eq!(sampled.data, [-52, 0, -52, 104, 0, 0, 0, 0, 0, 0]);
        fp_config.sample_days = 0;
        let empty = ctx.fingerprint_from_panel(&panel, &config, &fp_config);
        assert_eq!(empty.sample_days, 0);
        assert!(empty.data.is_empty());
    }

    #[test]
    fn quantized_cosine_tracks_spearman_with_ties_and_missing_securities() {
        let config = config();
        let ctx = EvalContext(&EvalContext::fingerprint_fixture(&config));
        let fp_config = FingerprintConfig::default();
        let width = 257;
        let synthetic = |value: fn(usize, usize) -> usize, extra_missing: Option<usize>| {
            panel(
                width,
                (0..24)
                    .map(|day| {
                        (0..width)
                            .filter(|&i| {
                                (i + day * 3) % 23 != 0
                                    && extra_missing
                                        .is_none_or(|offset| i != (day * 5 + offset) % width)
                            })
                            .map(|i| (i, value(i, day) as f64))
                            .collect()
                    })
                    .collect(),
            )
        };
        let anchor = synthetic(|i, day| ((i * 73 + day * 37) % 257) / 4, Some(0));
        let mut negated = anchor.clone();
        for value in &mut negated.values {
            *value = -*value;
        }
        let similar = synthetic(
            |i, day| 5 * (((i * 73 + day * 37) % 257) / 4) + 4 * (((i * 97 + day * 71) % 257) / 4),
            Some(1),
        );
        let orthogonal = synthetic(|i, day| (i * 97 + day * 71) % 257, Some(0));
        let candidate = ctx.fingerprint_from_panel(&anchor, &config, &fp_config);
        let existing = [(1, &orthogonal), (2, &similar), (3, &negated)]
            .map(|(id, panel)| (id, ctx.fingerprint_from_panel(panel, &config, &fp_config)));
        let refs = existing.each_ref().map(|(id, fp)| (*id, fp));
        let coarse = coarse_screen(&candidate, &refs, 0.0, &fp_config).unwrap();
        assert_eq!(
            coarse.iter().map(|m| m.id).collect::<Vec<_>>(),
            vec![3, 2, 1]
        );
        for (m, other) in coarse.iter().zip([&negated, &similar, &orthogonal]) {
            let exact = exact_rank_corr(m.id, &anchor, other).unwrap();
            assert_eq!(exact.id, m.id);
            assert_eq!(exact.overlap_days, 24);
            near(m.approx_abs_corr, exact.abs_mean_rank_corr, 0.005);
        }
        let negative = exact_rank_corr(3, &anchor, &negated).unwrap();
        near(negative.mean_rank_corr, -1.0, 1e-12);
        near(negative.abs_mean_rank_corr, 1.0, 1e-12);
        near(coarse[0].approx_abs_corr, 1.0, 1e-12);
        assert!(coarse[2].approx_abs_corr < 0.05);
        assert!(
            exact_rank_corr(1, &anchor, &orthogonal)
                .unwrap()
                .abs_mean_rank_corr
                < 0.05
        );
    }

    fn coarse_bits(hits: &[CoarseMatch]) -> Vec<(i64, u64, bool)> {
        hits.iter()
            .map(|h| (h.id, h.approx_abs_corr.to_bits(), h.low_coverage_fallback))
            .collect()
    }

    #[test]
    fn batched_screen_keeps_threshold_neighbors_low_coverage_and_ties() {
        let config = config();
        let view = EvalContext::fingerprint_fixture(&config);
        let ctx = EvalContext(&view);
        let mut cfg = FingerprintConfig {
            coarse_margin: 0.,
            ..Default::default()
        };
        let mut a =
            ctx.fingerprint_from_panel(&panel(2, vec![vec![(0, 0.), (1, 1.)]]), &config, &cfg);
        a.coverage_ratio = 1.;
        a.security_count = 2;
        a.sample_days = 60;
        a.data = [1, 0].repeat(60);
        let mut perpendicular = a.clone();
        perpendicular.data = [0, 1].repeat(60);
        let mut half = perpendicular.clone();
        half.data[60..].copy_from_slice(&a.data[60..]);
        let mut negative = half.clone();
        negative.data.iter_mut().for_each(|v| *v = -*v);
        let mut low = perpendicular.clone();
        low.coverage_ratio = 0.49;
        let mut empty = a.clone();
        empty.data.fill(0);
        let mut holes = half.clone();
        holes.data[..20].fill(0);
        holes.data[100..].fill(0);
        let all = [a.clone(), perpendicular, half, negative, low, empty, holes];
        let refs = all
            .iter()
            .enumerate()
            .map(|(i, x)| (i as i64, x))
            .collect::<Vec<_>>();
        let prepared = all
            .iter()
            .enumerate()
            .map(|(i, x)| (i as i64, Arc::new(PreparedFingerprint::new(x.clone()))))
            .collect::<Vec<_>>();
        for cutoff in [
            0.,
            -0.,
            f64::NAN,
            0.5_f64.next_down(),
            0.5,
            0.5_f64.next_up(),
            1.,
            1.0_f64.next_up(),
        ] {
            let (batch, stats) = screen_prepared_batch(all.iter(), &prepared, cutoff, &cfg);
            let batch = batch.into_iter().collect::<Result<Vec<_>, _>>().unwrap();
            assert_eq!(stats.pairs, all.len() * all.len());
            if cutoff == 0.5 {
                assert!(stats.pruned > 0 && stats.skipped_days > 0);
                assert_eq!(
                    batch[0].iter().map(|h| h.id).collect::<Vec<_>>(),
                    [0, 2, 3, 6, 4]
                );
            }
            for (candidate, result) in all.iter().zip(&batch) {
                let expected = coarse_screen(candidate, &refs, cutoff, &cfg).unwrap();
                assert_eq!(coarse_bits(result), coarse_bits(&expected));
            }
        }
        cfg.low_coverage_fallback = 1.;
        let (_, stats) = screen_prepared_batch(std::iter::once(&all[4]), &prepared, 0.8, &cfg);
        assert_eq!(stats.pruned, 0);
        a.data.pop();
        assert!(screen_prepared_batch(std::iter::once(&a), &prepared, 0.7, &cfg).0[0].is_err());
        let malformed = vec![(88, Arc::new(PreparedFingerprint::new(a.clone())))];
        let (results, _) = screen_prepared_batch([&all[0], &a].into_iter(), &malformed, 0.7, &cfg);
        assert!(
            results[0]
                .as_ref()
                .unwrap_err()
                .to_string()
                .contains("fingerprint 88")
        );
        assert!(
            results[1]
                .as_ref()
                .unwrap_err()
                .to_string()
                .contains("candidate fingerprint")
        );
        let mismatch = FactorFingerprint {
            sample_days: 30,
            security_count: 4,
            ..all[0].clone()
        };
        let (results, _) =
            screen_prepared_batch([&all[0], &mismatch].into_iter(), &prepared, 0.7, &cfg);
        assert!(results[0].is_ok());
        assert!(
            results[1]
                .as_ref()
                .unwrap_err()
                .to_string()
                .contains("fingerprint 0")
        );
    }

    #[test]
    fn upper_bound_never_prunes_a_match_at_one_ulp() {
        let config = config();
        let ctx = EvalContext(&EvalContext::fingerprint_fixture(&config));
        let cfg = FingerprintConfig {
            coarse_margin: 0.,
            ..Default::default()
        };
        let mut a =
            ctx.fingerprint_from_panel(&panel(2, vec![vec![(0, 1.), (1, 2.)]]), &config, &cfg);
        a.coverage_ratio = 1.;
        let mut seed = 64782_u64;
        let mut next = || {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            (seed >> 35) as i8
        };
        for (width, days) in [
            (0, 80),
            (1, 0),
            (3, 1),
            (7, 8),
            (97, 60),
            (17, 121),
            (4097, 61),
        ] {
            a.sample_days = days;
            a.security_count = width;
            a.data = (0..width * days).map(|_| next()).collect();
            for suffix in [0, 1.min(days), days / 3, days / 2, days] {
                let mut b = a.clone();
                for v in &mut b.data[0..(days - suffix) * width] {
                    *v = next();
                }
                for i in (0..days).step_by(13) {
                    b.data[i * width..(i + 1) * width].fill(0);
                }
                for i in (1..days).step_by(11) {
                    a.data[i * width..(i + 1) * width].fill(0);
                }
                let score = coarse_screen(&a, &[(1, &b)], 0., &cfg).unwrap()[0].approx_abs_corr;
                let history = vec![(1, Arc::new(PreparedFingerprint::new(b.clone())))];
                for threshold in [score.next_down(), score, score.next_up()] {
                    let expected = coarse_screen(&a, &[(1, &b)], threshold, &cfg).unwrap();
                    let (actual, _) =
                        screen_prepared_batch(std::iter::once(&a), &history, threshold, &cfg);
                    assert_eq!(
                        coarse_bits(actual[0].as_ref().unwrap()),
                        coarse_bits(&expected)
                    );
                }
            }
        }
    }

    #[test]
    fn streamed_rank_projection_and_fingerprints_match_raw_panels() {
        use qsuite_core::RiskStatus;
        use qsuite_factor::{ColumnBuffer, MISSING_GROUP, UniverseMask};
        let width = 513;
        for mode in [
            NeutralizeMode::Sector,
            NeutralizeMode::Industry,
            NeutralizeMode::Market,
            NeutralizeMode::None,
        ] {
            let mut cfg = config();
            cfg.neutralize = Some(mode);
            cfg.decay = 2;
            let mut v = EvalContext::fingerprint_fixture(&cfg);
            let sec = v.panel.securities[0].clone();
            v.panel.securities.resize(width, sec);
            let days = 73;
            let end = days + v.panel.eval_start_idx + 2;
            v.panel
                .bar_times
                .resize(end, qsuite_core::BarTime::from_cn_a_trade_date(v.latest));
            v.dates.resize(end, v.latest);
            v.obs_dates.resize(days, v.latest);
            let groups: Vec<_> = (0..width)
                .map(|i| {
                    if i % 23 == 0 {
                        MISSING_GROUP
                    } else {
                        (i % 19) as u16
                    }
                })
                .collect();
            v.obs_groups = vec![groups; days];
            v.panel.risk_status = ColumnBuffer::contiguous(
                (0..width * end)
                    .map(|i| {
                        Some(if i % 13 == 0 {
                            RiskStatus::St
                        } else {
                            RiskStatus::Normal
                        })
                    })
                    .collect(),
                width,
            );
            v.mask = UniverseMask::new(
                end,
                width,
                (0..end * width)
                    .map(|i| i % 7 != 0 && i / width != 9)
                    .collect(),
            )
            .unwrap();
            let ctx = EvalContext(&v);
            let mut previous = None;
            for variant in 0..5 {
                let values = (0..(days + 2) * width)
                    .map(|i| match variant {
                        0 => {
                            if i % 3 == 0 {
                                -0.0
                            } else {
                                0.
                            }
                        }
                        1 => match i % 13 {
                            0 => f64::NAN,
                            1 => f64::INFINITY,
                            2 => -f64::MAX,
                            _ => ((i * 33) % 17) as f64,
                        },
                        2 => {
                            if i % 31 == 0 {
                                i as f64
                            } else {
                                f64::NAN
                            }
                        }
                        3 => f64::from_bits(1.0_f64.to_bits() + (i % 131) as u64),
                        _ => {
                            if i % 3 == 0 {
                                -1e308
                            } else {
                                1e308
                            }
                        }
                    })
                    .collect::<Vec<_>>();
                let raw = ctx
                    .extract_neutralized_panel_from_signal(&values, 1, &cfg)
                    .unwrap();
                for k in [0, 1, 7, 60, 90] {
                    let fp = FingerprintConfig {
                        sample_days: k,
                        ..Default::default()
                    };
                    let expected = ctx.fingerprint_from_panel(&raw, &cfg, &fp);
                    let (packed, got) = ctx
                        .dedup_panel_and_fingerprint(&values, 1, &cfg, &fp)
                        .unwrap();
                    assert_eq!(
                        expected.coverage_ratio.to_bits(),
                        got.coverage_ratio.to_bits()
                    );
                    assert_eq!(expected.data, got.data);
                    assert_eq!(packed.raw_bytes(), raw.heap_bytes());
                    assert_eq!(
                        packed.heap_bytes(),
                        DedupRankPanel::new(Arc::new(raw.clone())).heap_bytes()
                    );
                    let (reference, other) =
                        previous.as_ref().map_or((&raw, &packed), |(r, p)| (r, p));
                    let corr = packed.correlate(1, other).unwrap();
                    let original = exact_rank_corr(1, &raw, reference).unwrap();
                    assert_eq!(
                        corr.mean_rank_corr.to_bits(),
                        original.mean_rank_corr.to_bits()
                    );
                    assert_eq!(corr.overlap_days, original.overlap_days);
                    assert_eq!(
                        corr.avg_overlap_securities.to_bits(),
                        original.avg_overlap_securities.to_bits()
                    );
                }
                let prev = DedupRankPanel::new(Arc::new(raw.clone()));
                previous = Some((raw, prev));
                assert!(
                    ctx.dedup_panel_and_fingerprint(
                        &values[1..],
                        1,
                        &cfg,
                        &FingerprintConfig::default()
                    )
                    .is_err()
                );
                assert!(
                    ctx.dedup_panel_and_fingerprint(
                        &values,
                        usize::MAX,
                        &cfg,
                        &FingerprintConfig::default()
                    )
                    .is_err()
                );
            }
        }
    }

    #[test]
    fn prepared_screen_matches_scalar_cosine_and_stable_order() {
        let config = config();
        let ctx = EvalContext(&EvalContext::fingerprint_fixture(&config));
        let cfg = FingerprintConfig::default();
        let fp = ctx.fingerprint_from_panel(&panel(3, vec![vec![(0, 1.), (2, 2.)]]), &config, &cfg);
        for width in [1, 4095, 4096, 4097, 5568, 131073] {
            let mut a = fp.clone();
            a.sample_days = 4;
            a.security_count = width;
            a.data = (0..width * 4)
                .map(|i| match i / width {
                    0 => 0,
                    1 => i8::MIN,
                    _ => i as i8,
                })
                .collect();
            let mut b = a.clone();
            for (i, x) in b.data.iter_mut().enumerate().skip(width * 2) {
                *x = if i < width * 3 {
                    0
                } else {
                    (i * 177 + 23) as i8
                };
            }
            let mut sum = 0.0;
            let mut days = 0;
            for (x, y) in a.data.chunks(width).zip(b.data.chunks(width)) {
                let (mut aa, mut bb, mut ab) = (0i64, 0i64, 0i64);
                for (&u, &v) in x.iter().zip(y) {
                    let (u, v) = (i64::from(u), i64::from(v));
                    aa += u * u;
                    bb += v * v;
                    ab += u * v;
                }
                if aa != 0 && bb != 0 {
                    sum += (ab as f64 / (aa as f64 * bb as f64).sqrt()).clamp(-1., 1.);
                    days += 1;
                }
            }
            let expected = (sum / days as f64).abs();
            let old = coarse_screen(&a, &[(42, &b)], 0., &cfg).unwrap();
            let b = PreparedFingerprint::new(b);
            let new = screen_prepared(&a, [(42, &b), (12, &b)].into_iter(), 0., &cfg).unwrap();
            assert_eq!(old[0].approx_abs_corr.to_bits(), expected.to_bits());
            assert_eq!(new[0].approx_abs_corr.to_bits(), expected.to_bits());
            assert_eq!(new.iter().map(|m| m.id).collect::<Vec<_>>(), [42, 12]);
        }
    }

    #[test]
    fn coarse_screen_uses_the_margin_and_either_low_coverage() {
        let config = config();
        let ctx = EvalContext(&EvalContext::fingerprint_fixture(&config));
        let fp_config = FingerprintConfig::default();
        assert_eq!(fp_config.sample_days, 60);
        assert_eq!(fp_config.coarse_margin, 0.10);
        assert_eq!(fp_config.low_coverage_fallback, 0.50);
        let panel = panel(3, vec![vec![(0, 1.0), (1, 2.0), (2, 3.0)]]);
        let mut candidate = ctx.fingerprint_from_panel(&panel, &config, &fp_config);
        candidate.data = vec![1, 0, 0];
        let mut margin_match = candidate.clone();
        margin_match.data = vec![4, 3, 0];
        let mut low = candidate.clone();
        low.data = vec![0, 1, 0];
        low.coverage_ratio = 0.49;
        let mut at_cutoff = low.clone();
        at_cutoff.coverage_ratio = 0.50;
        let existing = [(1, &low), (2, &at_cutoff), (3, &margin_match)];
        let matches = coarse_screen(&candidate, &existing, 0.85, &fp_config).unwrap();
        assert_eq!(matches.len(), 2);
        assert_eq!(matches[0].id, 3);
        near(matches[0].approx_abs_corr, 0.8, 1e-12);
        assert!(!matches[0].low_coverage_fallback);
        assert_eq!(matches[1].id, 1);
        assert_eq!(matches[1].approx_abs_corr, 0.0);
        assert!(matches[1].low_coverage_fallback);
        candidate.coverage_ratio = 0.49;
        let matches = coarse_screen(&candidate, &existing, 0.85, &fp_config).unwrap();
        assert_eq!(matches.len(), 3);
        assert!(matches.iter().all(|m| m.low_coverage_fallback));
    }

    #[test]
    fn coarse_screen_validates_shapes_and_handles_zero_width() {
        let config = config();
        let ctx = EvalContext(&EvalContext::fingerprint_fixture(&config));
        let fp_config = FingerprintConfig::default();
        let panel = panel(0, vec![vec![], vec![]]);
        let zero = ctx.fingerprint_from_panel(&panel, &config, &fp_config);
        assert_eq!(zero.sample_days, 2);
        assert!(zero.data.is_empty());
        let matches = coarse_screen(&zero, &[(1, &zero)], 0.0, &fp_config).unwrap();
        assert_eq!(matches[0].approx_abs_corr, 0.0);
        let mut bad = zero.clone();
        bad.sample_days = 1;
        assert!(coarse_screen(&zero, &[(1, &bad)], 0.0, &fp_config).is_err());
        bad = zero.clone();
        bad.data.push(0);
        assert!(coarse_screen(&zero, &[(1, &bad)], 0.0, &fp_config).is_err());
        assert!(coarse_screen(&bad, &[], 0.0, &fp_config).is_err());
        bad.sample_days = usize::MAX;
        bad.security_count = 2;
        assert!(coarse_screen(&bad, &[], 0.0, &fp_config).is_err());
    }

    #[test]
    fn exact_reranks_the_intersection_and_skips_thin_days() {
        let a = panel(
            10,
            vec![
                vec![(0, 100.0), (2, 10.0), (4, 20.0), (7, 30.0), (9, 15.0)],
                vec![(2, 1.0), (4, 2.0)],
                vec![(1, 1.0), (3, 2.0)],
            ],
        );
        let mut b = panel(
            10,
            vec![
                vec![(1, -100.0), (2, 1.0), (3, 30.0), (4, 3.0), (7, 2.0)],
                vec![(2, 2.0), (3, 1.0)],
                vec![],
            ],
        );
        let result = exact_rank_corr(7, &a, &b).unwrap();
        near(result.mean_rank_corr, 0.5, 1e-12);
        near(result.abs_mean_rank_corr, 0.5, 1e-12);
        assert_eq!(result.overlap_days, 1);
        assert_eq!(result.avg_overlap_securities, 3.0);
        b = panel(10, vec![vec![], vec![(2, 2.0), (3, 1.0)], vec![]]);
        let empty = exact_rank_corr(7, &a, &b).unwrap();
        assert_eq!(empty.mean_rank_corr, 0.0);
        assert_eq!(empty.abs_mean_rank_corr, 0.0);
        assert_eq!(empty.overlap_days, 0);
        assert_eq!(empty.avg_overlap_securities, 0.0);
        b.dates.swap(0, 1);
        assert!(exact_rank_corr(7, &a, &b).is_err());
        b.dates = a.dates.clone();
        b.row_offsets.pop();
        assert!(exact_rank_corr(7, &a, &b).is_err());
        b.dates.pop();
        assert!(exact_rank_corr(7, &a, &b).is_err());
    }

    #[test]
    fn both_stages_average_signed_daily_correlations() {
        let config = config();
        let ctx = EvalContext(&EvalContext::fingerprint_fixture(&config));
        let fp_config = FingerprintConfig::default();
        let rising = vec![(0, 0.0), (1, 1.0)];
        let falling = vec![(0, 1.0), (1, 0.0)];
        let flat = vec![(0, 3.0), (1, 3.0), (2, 3.0)];
        let wide = vec![(0, 1.0), (1, 2.0), (2, 3.0)];
        let a = panel(3, vec![rising.clone(), rising.clone(), wide]);
        let mut b = panel(3, vec![rising, falling, flat]);
        let candidate = ctx.fingerprint_from_panel(&a, &config, &fp_config);
        let fp = ctx.fingerprint_from_panel(&b, &config, &fp_config);
        let matches = coarse_screen(&candidate, &[(1, &fp)], 0.0, &fp_config).unwrap();
        assert_eq!(matches[0].approx_abs_corr, 0.0);
        let exact = exact_rank_corr(1, &a, &b).unwrap();
        assert_eq!(exact.abs_mean_rank_corr, 0.0);
        assert_eq!(exact.overlap_days, 3);
        near(exact.avg_overlap_securities, 7.0 / 3.0, 1e-12);
        b = panel(
            3,
            vec![
                vec![(0, 0.0), (1, 1.0)],
                vec![],
                vec![(0, 3.0), (1, 3.0), (2, 3.0)],
            ],
        );
        let fp = ctx.fingerprint_from_panel(&b, &config, &fp_config);
        let matches = coarse_screen(&candidate, &[(1, &fp)], 0.0, &fp_config).unwrap();
        near(matches[0].approx_abs_corr, 1.0, 1e-12);
    }

    #[test]
    fn hash_tracks_fingerprint_scope_and_metadata_round_trips() {
        let config = config();
        let mut view = EvalContext::fingerprint_fixture(&config);
        let ctx = EvalContext(&view);
        let fp_config = FingerprintConfig::default();
        let hash = ctx.fingerprint_config_hash(&config, &fp_config);
        let scope = serde_json::to_vec(&(
            "fp_v2",
            view.manifest_id.as_str(),
            "2024-01-06",
            "2024-01-04",
            "2024-01-06",
            "all-stock",
            60,
            "none",
            60,
        ))
        .unwrap();
        assert_eq!(hash, format!("{:x}", Sha256::digest(scope)));
        assert_eq!(hash, ctx.fingerprint_config_hash(&config, &fp_config));
        let panel_scope = ctx.panel_cache_scope(&config);
        let expected_panel_scope = serde_json::to_vec(&(
            "panel_v3",
            view.manifest_id.as_str(),
            "2024-01-06",
            "2024-01-04",
            "2024-01-06",
            "all-stock",
            60,
            "none",
            0,
            config.resolved_benchmark().to_string(),
            &config.param_overrides,
        ))
        .unwrap();
        assert_eq!(
            panel_scope,
            format!("{:x}", Sha256::digest(expected_panel_scope))
        );
        let mut widened = view.clone();
        widened
            .panel
            .securities
            .push(widened.panel.securities[0].clone());
        assert_ne!(ctx.security_count(), EvalContext(&widened).security_count());
        assert_eq!(
            panel_scope,
            EvalContext(&widened).panel_cache_scope(&config)
        );
        let mut backfilled = view.clone();
        backfilled.manifest_id = qsuite_data_engine::ManifestId::digest(b"backfilled");
        assert_ne!(
            hash,
            EvalContext(&backfilled).fingerprint_config_hash(&config, &fp_config)
        );
        assert_ne!(
            panel_scope,
            EvalContext(&backfilled).panel_cache_scope(&config)
        );
        let mut changed = config.clone();
        changed.end = Some(ctx.latest);
        assert_eq!(hash, ctx.fingerprint_config_hash(&changed, &fp_config));
        changed.benchmark = Some(config.resolved_benchmark());
        assert_eq!(hash, ctx.fingerprint_config_hash(&changed, &fp_config));
        changed.benchmark = Some("000852.SH".parse().unwrap());
        let alternate = EvalContext(&EvalContext::fingerprint_fixture(&changed));
        assert_ne!(
            hash,
            alternate.fingerprint_config_hash(&changed, &fp_config)
        );
        changed.benchmark = None;
        for change in [
            EvalConfig {
                start: "2024-01-03".parse().unwrap(),
                ..config.clone()
            },
            EvalConfig {
                end: Some("2024-01-05".parse().unwrap()),
                ..config.clone()
            },
            EvalConfig {
                universe: UniverseSpec::AllEtf,
                ..config.clone()
            },
            EvalConfig {
                min_list_days: 1,
                ..config.clone()
            },
        ] {
            assert_ne!(hash, ctx.fingerprint_config_hash(&change, &fp_config));
        }
        changed.decay = 3;
        changed.exec_price = ExecPriceMode::Vwap;
        changed.truncation = 0.2;
        changed.booksize = 50.0;
        changed.ic_horizon = 2;
        changed.quantiles = false;
        let mut changed_fp = FingerprintConfig {
            coarse_margin: 0.2,
            low_coverage_fallback: 0.7,
            ..fp_config.clone()
        };
        assert_eq!(hash, ctx.fingerprint_config_hash(&changed, &changed_fp));
        changed_fp.sample_days = 1;
        assert_ne!(hash, ctx.fingerprint_config_hash(&config, &changed_fp));
        changed.neutralize = Some(NeutralizeMode::Market);
        let market = EvalContext(&EvalContext::fingerprint_fixture(&changed));
        assert_ne!(hash, market.fingerprint_config_hash(&changed, &fp_config));
        view.latest = "2024-01-07".parse().unwrap();
        let ctx = EvalContext(&view);
        assert_ne!(hash, ctx.fingerprint_config_hash(&changed, &fp_config));

        let panel = panel(2, vec![vec![(0, 0.0), (1, 1.0)]]);
        let fp = market.fingerprint_from_panel(&panel, &changed, &fp_config);
        let json = serde_json::to_value(fp).unwrap();
        assert_eq!(json["data_latest_date"], "2024-01-06");
        assert_eq!(json["start_date"], "2024-01-04");
        assert_eq!(json["end_date"], "2024-01-06");
        assert_eq!(json["universe"], "all-stock");
        assert_eq!(json["neutralize"], "market");
        let restored: FactorFingerprint = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(restored.data, vec![-73, 73]);
        assert_eq!(serde_json::to_value(restored).unwrap(), json);
    }

    #[test]
    fn extraction_neutralizes_members_and_keeps_empty_signal_dates() {
        let spec = FactorSpec::parse_toml("[steps]\noutput = 'close'").unwrap();
        let mut config = config();
        let fp_config = FingerprintConfig::default();
        for (mode, expected) in [
            (NeutralizeMode::None, [2.0, 6.0, 9.0]),
            (NeutralizeMode::Market, [-11.0 / 3.0, 1.0 / 3.0, 10.0 / 3.0]),
            (NeutralizeMode::Sector, [-2.0, 2.0, 0.0]),
            (NeutralizeMode::Industry, [0.0, -1.5, 1.5]),
        ] {
            config.neutralize = Some(mode);
            config.decay = 0;
            let without_decay = EvalContext(&EvalContext::fingerprint_fixture(&config));
            let baseline = without_decay
                .extract_fingerprint(&spec, &config, &fp_config)
                .unwrap();
            config.decay = 3;
            let ctx = EvalContext(&EvalContext::fingerprint_fixture(&config));
            let panel = ctx.extract_neutralized_panel(&spec, &config).unwrap();
            assert_eq!(
                panel.dates,
                ["2024-01-03", "2024-01-04"].map(|date| date.parse().unwrap())
            );
            assert_eq!(panel.security_count, 5);
            let (cols, values) = panel.row(0);
            assert_eq!(cols.len(), 3);
            for (i, ((&index, &actual), expected)) in
                cols.iter().zip(values).zip(expected).enumerate()
            {
                assert_eq!(index as usize, i);
                near(actual, expected, 1e-12);
            }
            assert!(panel.row(1).0.is_empty());
            assert_eq!(panel.coverage_ratio, 0.375);
            let fingerprint = ctx.extract_fingerprint(&spec, &config, &fp_config).unwrap();
            assert_eq!(fingerprint.coverage_ratio, panel.coverage_ratio);
            assert_eq!(fingerprint.sample_days, 2);
            assert_eq!(fingerprint.fp_config_hash, baseline.fp_config_hash);
            assert_eq!(fingerprint.data, baseline.data);
            assert_eq!(
                fingerprint.data,
                ctx.fingerprint_from_panel(&panel, &config, &fp_config).data
            );
            assert!(
                without_decay
                    .extract_neutralized_panel(&spec, &config)
                    .is_err()
            );
        }
    }

    #[test]
    fn screen_prepared_signed_rejects_negated_signal_and_matches_positive() {
        let mk = |cov: f64, vals: Vec<i8>| FactorFingerprint {
            fp_config_hash: qsuite_factor_types::FingerprintConfigHash::new("h").unwrap(),
            data_latest_date: "2024-01-12".parse().unwrap(),
            start_date: "2024-01-01".parse().unwrap(),
            end_date: "2024-01-12".parse().unwrap(),
            universe: "all-stock".into(),
            neutralize: NeutralizeMode::None,
            sample_days: 12,
            security_count: 4,
            coverage_ratio: cov,
            data: vals,
        };
        let pos: Vec<i8> = (0..12).flat_map(|_| [10, 20, -10, -20]).collect();
        let neg: Vec<i8> = pos.iter().map(|v| -v).collect();
        let a = mk(0.9, pos.clone());
        let p_pos = PreparedFingerprint::new(mk(0.9, pos.clone()));
        let p_neg = PreparedFingerprint::new(mk(0.9, neg.clone()));
        let cfg = FingerprintConfig {
            sample_days: 12,
            coarse_margin: 0.0,
            low_coverage_fallback: 0.20,
        };
        let unsigned =
            screen_prepared(&a, [(1, &p_pos), (2, &p_neg)].into_iter(), 0.5, &cfg).unwrap();
        assert_eq!(unsigned.len(), 2);
        let signed =
            screen_prepared_signed(&a, [(1, &p_pos), (2, &p_neg)].into_iter(), 0.5, &cfg).unwrap();
        assert_eq!(signed.len(), 1);
        assert_eq!(signed[0].id, 1);
        assert!((signed[0].approx_corr - 1.0).abs() < 1e-12);

        // Even under low_coverage_fallback, negated signal must NOT match in signed mode.
        let low_a = mk(0.1, pos);
        let low_neg = PreparedFingerprint::new(mk(0.1, neg));
        let low_signed =
            screen_prepared_signed(&low_a, [(2, &low_neg)].into_iter(), 0.98, &cfg).unwrap();
        assert!(low_signed.is_empty());
    }
}
