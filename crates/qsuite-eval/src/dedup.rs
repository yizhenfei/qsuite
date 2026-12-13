#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]

mod rank_panel;
pub use rank_panel::DedupRankPanel;

use crate::{
    EvalConfig, EvalContext, EvalError, NeutralizeMode,
    metrics::{RankCorrelation, RankWorkspace},
    prepare_factor,
    sim::GroupMeans,
};
use qsuite_core::TradeDate;
use qsuite_factor::FactorSpec;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    cmp::Ordering,
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex, Weak},
};

#[derive(Debug, Clone)]
pub struct FingerprintConfig {
    pub sample_days: usize,
    pub coarse_margin: f64,
    pub low_coverage_fallback: f64,
}

impl Default for FingerprintConfig {
    fn default() -> Self {
        Self {
            sample_days: 60,
            coarse_margin: 0.10,
            low_coverage_fallback: 0.50,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FactorFingerprint {
    pub fp_config_hash: String,
    #[serde(with = "crate::display_serde")]
    pub data_latest_date: TradeDate,
    #[serde(with = "crate::display_serde")]
    pub start_date: TradeDate,
    #[serde(with = "crate::display_serde")]
    pub end_date: TradeDate,
    pub universe: String,
    pub neutralize: NeutralizeMode,
    pub sample_days: usize,
    pub security_count: usize,
    pub coverage_ratio: f64,
    pub data: Vec<i8>,
}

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
        size_of::<Self>()
            + self.dates.capacity() * size_of::<TradeDate>()
            + self.row_offsets.capacity() * size_of::<u32>()
            + self.cols.capacity() * size_of::<u32>()
            + self.values.capacity() * size_of::<f64>()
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
    fingerprints: Mutex<HashMap<PanelKey, Weak<PreparedFingerprint>>>,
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
            fingerprints: Mutex::default(),
        }
    }
    fn lock(&self) -> std::sync::MutexGuard<'_, CacheState> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
    pub fn max_bytes(&self) -> usize {
        self.max_bytes
    }
    pub fn set_resident_target(&self, bytes: usize) {
        let mut state = self.lock();
        state.target = Some(bytes.min(self.max_bytes));
        state.trim(self.max_bytes);
    }
    pub fn used_bytes(&self) -> usize {
        self.lock().used_bytes
    }
    pub fn len(&self) -> usize {
        self.lock().entries.len()
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn get(&self, scope: &str, factor_id: i64) -> Option<DedupRankPanel> {
        let key = (scope.to_owned(), factor_id);
        let mut state = self.lock();
        let CacheState {
            entries,
            priority,
            tick,
            ..
        } = &mut *state;
        let entry = entries.get_mut(&key)?;
        priority.remove(&entry.tick)?;
        *tick += 1;
        entry.tick = *tick;
        priority.insert(*tick, key);
        Some(entry.panel.clone())
    }

    pub fn reusable(
        &self,
        scope: &str,
        factor_id: i64,
        source: &RecomputedPanelSource,
    ) -> Option<DedupRankPanel> {
        let state = self.lock();
        let entry = state.entries.get(&(scope.to_owned(), factor_id))?;
        (entry.source.as_ref() == Some(source)).then(|| entry.panel.clone())
    }

    pub fn insert(
        &self,
        scope: &str,
        factor_id: i64,
        panel: DedupRankPanel,
        source: Option<RecomputedPanelSource>,
    ) {
        let key = (scope.to_owned(), factor_id);
        let mut state = self.lock();
        state.remove(&key);
        if panel.raw_bytes() > self.max_bytes {
            return;
        }
        debug_assert!(panel.heap_bytes() <= panel.raw_bytes());
        state.tick += 1;
        let tick = state.tick;
        state.priority.insert(tick, key.clone());
        state.priority_bytes += panel.raw_bytes();
        state.used_bytes += panel.heap_bytes();
        state.entries.insert(
            key,
            CachedEntry {
                tick,
                panel,
                source,
            },
        );
        state.trim(self.max_bytes);
    }

    pub fn share_fingerprint(
        &self,
        factor_id: i64,
        fingerprint: FactorFingerprint,
    ) -> (Arc<PreparedFingerprint>, bool) {
        let key = (fingerprint.fp_config_hash.clone(), factor_id);
        let mut entries = self.fingerprints.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(current) = entries.get(&key).and_then(Weak::upgrade)
            && current.matches(&fingerprint)
        {
            return (current, true);
        }
        let prepared = Arc::new(PreparedFingerprint::new(fingerprint));
        entries.insert(key, Arc::downgrade(&prepared));
        (prepared, false)
    }

    pub fn prune_fingerprints(&self) {
        self.fingerprints
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|_, fp| fp.strong_count() > 0);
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
    output: &mut [i8],
    workspace: &mut RankWorkspace,
    ranks: &mut Vec<f64>,
) {
    if values.len() < 2 {
        return;
    }
    workspace.rank_into(values, ranks);
    let variance = ranks.iter().map(|rank| (rank - 0.5).powi(2)).sum::<f64>() / ranks.len() as f64;
    if variance == 0.0 {
        return;
    }
    let scale = 127.0 / (3.0 * variance).sqrt();
    for (&index, &rank) in cols.iter().zip(ranks.iter()) {
        output[index as usize] = ((rank - 0.5) * scale).round().clamp(-127.0, 127.0) as i8;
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

    fn matches(&self, other: &FactorFingerprint) -> bool {
        let fp = &self.raw;
        fp.fp_config_hash == other.fp_config_hash
            && fp.data_latest_date == other.data_latest_date
            && fp.start_date == other.start_date
            && fp.end_date == other.end_date
            && fp.universe == other.universe
            && fp.neutralize == other.neutralize
            && fp.sample_days == other.sample_days
            && fp.security_count == other.security_count
            && fp.coverage_ratio.to_bits() == other.coverage_ratio.to_bits()
            && fp.data == other.data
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

fn mean_cosine(a: &[i8], b: &[i8], width: usize, norms: &[i64], other: Option<&[i64]>) -> f64 {
    let mut sum = 0.0;
    let mut days = 0;
    for (i, (a_day, b_day)) in a
        .chunks_exact(width.max(1))
        .zip(b.chunks_exact(width.max(1)))
        .enumerate()
    {
        let aa = norms[i];
        if aa == 0 {
            continue;
        }
        let bb = other.map_or_else(|| dot(b_day, b_day), |norms| norms[i]);
        if bb != 0 {
            let dot = dot(a_day, b_day);
            sum += (dot as f64 / (aa as f64 * bb as f64).sqrt()).clamp(-1.0, 1.0);
            days += 1;
        }
    }
    sum / days.max(1) as f64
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
    )
}

fn screen<'a>(
    candidate: &FactorFingerprint,
    existing: impl Iterator<Item = (i64, &'a FactorFingerprint, Option<&'a [i64]>)>,
    threshold: f64,
    cfg: &FingerprintConfig,
) -> Result<Vec<CoarseMatch>, EvalError> {
    let shape = (candidate.sample_days, candidate.security_count);
    if shape.0.checked_mul(shape.1) != Some(candidate.data.len()) {
        return Err(EvalError::InvalidConfig(
            "candidate fingerprint dimensions do not match its data length".into(),
        ));
    }
    let mut matches = Vec::new();
    let mut norms = None;
    for (id, fingerprint, cached) in existing {
        if (fingerprint.sample_days, fingerprint.security_count) != shape
            || fingerprint.data.len() != candidate.data.len()
        {
            return Err(EvalError::InvalidConfig(format!(
                "fingerprint {id} dimensions or data length do not match the candidate"
            )));
        }
        let approx_abs_corr = mean_cosine(
            &candidate.data,
            &fingerprint.data,
            shape.1,
            norms.get_or_insert_with(|| day_norms(candidate)),
            cached,
        )
        .abs();
        let low_coverage_fallback = candidate.coverage_ratio < cfg.low_coverage_fallback
            || fingerprint.coverage_ratio < cfg.low_coverage_fallback;
        if approx_abs_corr >= threshold - cfg.coarse_margin || low_coverage_fallback {
            matches.push(CoarseMatch {
                id,
                approx_abs_corr,
                low_coverage_fallback,
            });
        }
    }
    matches.sort_by(|a, b| b.approx_abs_corr.total_cmp(&a.approx_abs_corr));
    Ok(matches)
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

impl EvalContext<'_> {
    pub fn avg_universe_size(&self) -> f64 {
        let window = self.sample_observation_range();
        let days = window.len();
        let total: usize = window.map(|day| self.observation_mask_count(day)).sum();
        total as f64 / days.max(1) as f64
    }

    pub fn fingerprint_dimensions(&self, fp_config: &FingerprintConfig) -> (usize, usize) {
        (
            self.security_count(),
            self.sample_observation_range()
                .len()
                .min(fp_config.sample_days),
        )
    }

    pub fn panel_cache_scope(&self, config: &EvalConfig) -> String {
        let bytes = serde_json::to_vec(&(
            self.latest.to_string(),
            config.start.to_string(),
            config.end.unwrap_or(self.latest).to_string(),
            config.universe.to_string(),
            config.min_list_days,
            self.mode(),
            config.decay,
            self.security_count(),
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
        let bytes = serde_json::to_vec(&(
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
        self.check_config(config)?;
        let sample = self.build_sample_from_factor_signal(values, warmup_days)?;
        Ok(self.neutralized_panel_from_sample(sample))
    }

    fn neutralized_panel_from_sample(
        &self,
        sample: crate::universe::Sample<'_>,
    ) -> NeutralizedPanel {
        let security_count = self.security_count();
        let mut means = GroupMeans::default();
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
            if self.mode() == NeutralizeMode::None {
                panel.push_row(obs.members.iter().map(|&i| (i, obs.signal[i])));
            } else {
                means.compute(obs, obs.signal, None);
                panel.push_row(
                    obs.members
                        .iter()
                        .map(|&i| (i, obs.signal[i] - means.get(obs.groups[i]).unwrap())),
                );
            }
        }
        panel.coverage_ratio = (coverage / days.max(1) as f64).clamp(0.0, 1.0);
        panel.compact();
        panel
    }

    pub fn extract_fingerprint(
        &self,
        spec: &FactorSpec,
        config: &EvalConfig,
        fp_config: &FingerprintConfig,
    ) -> Result<FactorFingerprint, EvalError> {
        let panel = self.extract_neutralized_panel(spec, config)?;
        Ok(self.fingerprint_from_panel(&panel, config, fp_config))
    }

    pub fn fingerprint_from_panel(
        &self,
        panel: &NeutralizedPanel,
        config: &EvalConfig,
        fp_config: &FingerprintConfig,
    ) -> FactorFingerprint {
        let indices = sample_day_indices(panel.day_count(), fp_config.sample_days);
        let width = panel.security_count;
        let mut data = vec![0; indices.len() * width];
        let mut workspace = RankWorkspace::default();
        let mut ranks = Vec::new();
        for (output, &index) in data.chunks_exact_mut(width.max(1)).zip(&indices) {
            let (cols, values) = panel.row(index);
            quantize_row(cols, values, output, &mut workspace, &mut ranks);
        }
        FactorFingerprint {
            fp_config_hash: self.fingerprint_config_hash(config, fp_config),
            data_latest_date: self.latest,
            start_date: config.start,
            end_date: config.end.unwrap_or(self.latest),
            universe: config.universe.to_string(),
            neutralize: self.mode(),
            sample_days: indices.len(),
            security_count: width,
            coverage_ratio: panel.coverage_ratio,
            data,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ExecPriceMode, UniverseSpec};

    fn config() -> EvalConfig {
        let mut config = EvalConfig::new("2024-01-04".parse().unwrap());
        config.universe = UniverseSpec::AllStock;
        config.neutralize = Some(NeutralizeMode::None);
        config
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

    #[test]
    fn shared_fingerprints_are_exact_and_released_with_sessions() {
        let cache = DedupPanelCache::new(0);
        let config = config();
        let ctx = EvalContext(&EvalContext::fingerprint_fixture(&config));
        let fp = ctx.fingerprint_from_panel(
            &panel(3, vec![vec![(0, 3.), (2, 5.)]]),
            &config,
            &FingerprintConfig::default(),
        );
        let (first, hit) = cache.share_fingerprint(42, fp.clone());
        assert!(!hit);
        let (duplicate, hit) = cache.share_fingerprint(42, fp.clone());
        assert!(hit && Arc::ptr_eq(&first, &duplicate));
        let mut changed = fp.clone();
        changed.data[0] = 0;
        let (different, hit) = cache.share_fingerprint(42, changed);
        assert!(!hit && !Arc::ptr_eq(&first, &different));
        let mut revised = fp.clone();
        revised.coverage_ratio = 0.2;
        let (_, hit) = cache.share_fingerprint(42, fp.clone());
        assert!(!hit);
        let (again, _) = cache.share_fingerprint(42, fp);
        let (latest, hit) = cache.share_fingerprint(42, revised);
        assert!(!hit && !Arc::ptr_eq(&again, &latest));
        let weak = Arc::downgrade(&latest);
        drop(latest);
        assert!(weak.upgrade().is_none());
        cache.prune_fingerprints();
        assert!(cache.fingerprints.lock().unwrap().is_empty());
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
        let scope = br#"["2024-01-06","2024-01-04","2024-01-06","all-stock",60,"none",60]"#;
        assert_eq!(hash, format!("{:x}", Sha256::digest(scope)));
        assert_eq!(hash, ctx.fingerprint_config_hash(&config, &fp_config));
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
}
