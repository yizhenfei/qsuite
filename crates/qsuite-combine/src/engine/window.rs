use super::{Fold, check_stop, finite_f32};
use crate::{CombineError, FeaturePreprocess, preprocess};
use qsuite_data_engine::SamplePool;
use qsuite_factor::{
    BuiltinField, CheckedFactor, FactorStream, MarketPanel, UniverseMask, fill_base_investable_row,
};
use std::{fs::File, io, ops::Range, path::Path};

mod spill;
pub use spill::{
    ScratchAdmission, ScratchLease, ScratchVolumeStats, combine_scratch_required_bytes,
    default_scratch_dir, estimate_combine_window_bytes, probe_scratch_volume,
    scratch_reserve_bytes,
};
use spill::{Spill, WindowFile};

const MAX_FEATURE_THREADS: usize = 16;
const MAX_BLOCK_DAYS: usize = 64;
const BLOCK_BYTES: usize = 256 * 1024 * 1024;
const IO_BYTES: usize = 8 * 1024 * 1024;

pub(super) struct Samples {
    pub rows: usize,
    pub securities: usize,
    pub row_offsets: Vec<usize>,
    pub sample_cells: Vec<usize>,
}

impl Samples {
    fn new(panel: &MarketPanel, mask: &UniverseMask, start: usize) -> Result<Self, CombineError> {
        let securities = panel.securities.len();
        let rows = panel.rows() - start;
        if !panel
            .loaded
            .numeric
            .get(&BuiltinField::AdjVolume)
            .is_some_and(|v| v.rows() == panel.rows() && v.cols() == securities)
        {
            return Err(CombineError::Data(
                "market panel missing adj_volume column".into(),
            ));
        }
        let mut row_offsets = Vec::with_capacity(rows + 1);
        let mut sample_cells = Vec::new();
        let mut row_flags = vec![false; securities];
        row_offsets.push(0);
        for row in 0..rows {
            fill_base_investable_row(panel, mask, start + row, &mut row_flags);
            for (col, &included) in row_flags.iter().enumerate() {
                if included {
                    sample_cells.push(row * securities + col);
                }
            }
            row_offsets.push(sample_cells.len());
        }
        Ok(Self {
            rows,
            securities,
            row_offsets,
            sample_cells,
        })
    }

    pub fn samples(&self, rows: Range<usize>) -> Range<usize> {
        self.row_offsets[rows.start]..self.row_offsets[rows.end]
    }

    #[cfg(test)]
    pub fn preprocess(
        &self,
        rows: Range<usize>,
        values: &[f64],
        mode: FeaturePreprocess,
        reference: Option<&[bool]>,
    ) -> Vec<f32> {
        self.preprocess_with_sigma(rows, values, mode, None, reference)
    }

    pub fn preprocess_with_sigma(
        &self,
        rows: Range<usize>,
        values: &[f64],
        mode: FeaturePreprocess,
        winsor_clip_sigma: Option<f64>,
        reference: Option<&[bool]>,
    ) -> Vec<f32> {
        let samples = self.samples(rows.clone());
        let first = rows.start * self.securities;
        let mut column = vec![f32::NAN; samples.len()];
        let mut section = Vec::with_capacity(self.securities);
        for row in rows {
            section.clear();
            section.extend(self.samples(row..row + 1).filter_map(|sample| {
                let v = values[self.sample_cells[sample] - first];
                v.is_finite().then_some((sample - samples.start, v))
            }));
            if mode == FeaturePreprocess::TsZscore {
                unreachable!("cross-sectional rolling grid does not support TsZscore");
            }
            if let Some(reference) = reference {
                preprocess::preprocess_section_with_sigma(
                    &mut section,
                    mode,
                    winsor_clip_sigma,
                    Some(&|i| reference[self.sample_cells[samples.start + i]]),
                );
            } else {
                preprocess::preprocess_section_with_sigma(
                    &mut section,
                    mode,
                    winsor_clip_sigma,
                    None,
                );
            }
            for &(i, value) in &section {
                column[i] = finite_f32(value);
            }
        }
        column
    }
}

pub(super) struct FeatureBlock {
    pub rows: Range<usize>,
    pub samples: Range<usize>,
    columns: Vec<Vec<f32>>,
}

impl FeatureBlock {
    fn gather(&self, selected: impl ExactSizeIterator<Item = usize> + Clone) -> Vec<f32> {
        let width = self.columns.len();
        let mut out = vec![0.; selected.len() * width];
        const TILE: usize = 32;
        for (tile, cols) in self.columns.chunks(TILE).enumerate() {
            for (row, sample) in out.chunks_exact_mut(width).zip(selected.clone()) {
                let local = sample - self.samples.start;
                for (dst, src) in row[tile * TILE..].iter_mut().zip(cols) {
                    *dst = src[local];
                }
            }
        }
        out
    }

    pub fn matrix(&self, samples: Range<usize>) -> Vec<f32> {
        self.gather(samples)
    }
}

pub(super) struct Features<'a> {
    pub layout: Samples,
    pub next: usize,
    reference: Option<&'a [bool]>,
    origin: usize,
    oos_start: usize,
    streams: Vec<FactorStream<'a>>,
    overrides: Vec<(usize, FactorStream<'a>)>,
    mode: FeaturePreprocess,
    winsor_clip_sigma: Option<f64>,
    threads: usize,
}

impl<'a> Features<'a> {
    pub fn new(
        panel: &'a MarketPanel,
        mask: &'a UniverseMask,
        origin: usize,
        checked: &[CheckedFactor],
        mode: FeaturePreprocess,
        threads: usize,
        pool: Option<&'a SamplePool>,
    ) -> Result<Self, CombineError> {
        Self::new_for_range(
            panel,
            mask,
            origin,
            checked,
            mode,
            threads,
            pool,
            0,
            None,
            &|| false,
        )
    }

    #[expect(clippy::too_many_arguments)]
    pub fn new_for_range(
        panel: &'a MarketPanel,
        mask: &'a UniverseMask,
        origin: usize,
        checked: &[CheckedFactor],
        mode: FeaturePreprocess,
        threads: usize,
        pool: Option<&'a SamplePool>,
        start_row: usize,
        override_start_row: Option<usize>,
        stopped: &(impl Fn() -> bool + Sync),
    ) -> Result<Self, CombineError> {
        let clamped_threads = threads.clamp(1, MAX_FEATURE_THREADS);
        let oos_start = panel.eval_start_idx.saturating_sub(origin);
        let target_abs = origin + start_row;
        let override_target_abs = origin + override_start_row.unwrap_or(oos_start).max(oos_start);
        let mut streams = Vec::with_capacity(checked.len());
        let mut overrides = Vec::new();
        for (i, factor) in checked.iter().enumerate() {
            check_stop(stopped)?;
            let mut stream = FactorStream::new(factor, panel, mask, origin)?;
            let depends = stream.depends_on_start();
            if depends {
                if start_row > 0 {
                    fast_forward_stream(&mut stream, origin, target_abs, stopped)?;
                }
                if origin < panel.eval_start_idx {
                    let mut ov = FactorStream::new(factor, panel, mask, panel.eval_start_idx)?;
                    if override_target_abs > panel.eval_start_idx {
                        fast_forward_stream(
                            &mut ov,
                            panel.eval_start_idx,
                            override_target_abs,
                            stopped,
                        )?;
                    }
                    overrides.push((i, ov));
                }
            } else if start_row > 0 {
                stream = FactorStream::new(factor, panel, mask, target_abs)?;
            }
            streams.push(stream);
        }
        Ok(Self {
            layout: Samples::new(panel, mask, origin)?,
            reference: pool
                .filter(|p| p.policy.rank_within_filtered)
                .map(|p| &p.members[origin * panel.securities.len()..]),
            next: start_row,
            origin,
            oos_start,
            streams,
            overrides,
            mode,
            winsor_clip_sigma: None,
            threads: clamped_threads,
        })
    }

    pub fn with_winsor_clip_sigma(mut self, winsor_clip_sigma: Option<f64>) -> Self {
        self.winsor_clip_sigma = winsor_clip_sigma;
        self
    }

    pub fn extra_columns(&self) -> usize {
        self.overrides.len()
    }

    fn block_end(&self, limit: usize) -> usize {
        let max_samples = BLOCK_BYTES / size_of::<f32>() / self.streams.len();
        let mut end = limit.min(self.next + MAX_BLOCK_DAYS);
        if self.next < self.oos_start {
            end = end.min(self.oos_start);
        }
        while end > self.next + 1 && self.layout.samples(self.next..end).len() > max_samples {
            end -= 1;
        }
        end
    }

    pub fn advance(
        &mut self,
        limit: usize,
        cache: Option<&mut TrainingWindow>,
        stopped: &(impl Fn() -> bool + Sync + ?Sized),
    ) -> Result<FeatureBlock, CombineError> {
        self.advance_inner(limit, cache, true, stopped)
    }

    pub fn advance_window_only(
        &mut self,
        limit: usize,
        cache: Option<&mut TrainingWindow>,
        stopped: &(impl Fn() -> bool + Sync + ?Sized),
    ) -> Result<(), CombineError> {
        let _ = self.advance_inner(limit, cache, false, stopped)?;
        Ok(())
    }

    fn advance_inner(
        &mut self,
        limit: usize,
        mut cache: Option<&mut TrainingWindow>,
        want_predictions: bool,
        stopped: &(impl Fn() -> bool + Sync + ?Sized),
    ) -> Result<FeatureBlock, CombineError> {
        check_stop(stopped)?;
        if limit <= self.next || limit > self.layout.rows {
            return Err(CombineError::Data("invalid feature block range".into()));
        }
        let end = self.block_end(limit);
        let rows = self.next..end;
        let samples = self.layout.samples(rows.clone());
        let predicting = want_predictions && rows.start >= self.oos_start;
        if predicting && cache.as_ref().is_none_or(|c| c.finished()) {
            for (index, stream) in self.overrides.drain(..) {
                self.streams[index] = stream;
            }
        }
        let evaluate = |stream: &mut FactorStream<'a>| -> Result<Vec<f32>, CombineError> {
            check_stop(stopped)?;
            let raw = stream.advance(self.origin + end)?;
            check_stop(stopped)?;
            Ok(self.layout.preprocess_with_sigma(
                rows.clone(),
                &raw,
                self.mode,
                self.winsor_clip_sigma,
                self.reference,
            ))
        };
        let columns =
            qsuite_eval::evaluate_batch(self.streams.iter_mut().collect(), self.threads, evaluate)
                .into_iter()
                .collect::<Result<Vec<_>, _>>()?;
        check_stop(stopped)?;
        let mut block = FeatureBlock {
            rows: rows.clone(),
            samples,
            columns,
        };
        if let Some(cache) = cache.as_mut() {
            cache.append(&block, stopped)?;
        }
        // 先保存训练口径，随后只覆盖本批预测依赖的递推列。
        if predicting && !self.overrides.is_empty() {
            let replacements = qsuite_eval::evaluate_batch(
                self.overrides.iter_mut().collect(),
                self.threads,
                |(i, stream)| evaluate(stream).map(|column| (*i, column)),
            );
            for item in replacements {
                let (index, column) = item?;
                block.columns[index] = column;
            }
        }
        self.next = end;
        Ok(block)
    }
}

fn fast_forward_stream(
    stream: &mut FactorStream<'_>,
    mut cur: usize,
    target: usize,
    stopped: &(impl Fn() -> bool + Sync),
) -> Result<(), CombineError> {
    while cur < target {
        check_stop(stopped)?;
        let end = cur.saturating_add(MAX_BLOCK_DAYS).min(target);
        let _ = stream.advance(end)?;
        cur = end;
    }
    Ok(())
}

enum Storage<F> {
    Memory(Vec<f32>),
    Disk(Spill<F>),
}

pub(super) struct TrainingWindow<F = File> {
    offsets: Vec<usize>,
    source: Vec<usize>,
    labels: Vec<f32>,
    weights: Option<Vec<f32>>,
    features: usize,
    capacity: usize,
    written: usize,
    storage: Storage<F>,
}

impl TrainingWindow {
    #[cfg(test)]
    pub fn new(
        layout: &Samples,
        labels: &[f32],
        folds: &[Fold],
        features: usize,
        memory_limit: usize,
    ) -> Result<Self, CombineError> {
        Self::new_with_admission(layout, labels, None, folds, features, memory_limit, None)
    }

    pub fn new_with_admission(
        layout: &Samples,
        labels: &[f32],
        weights: Option<&[f32]>,
        folds: &[Fold],
        features: usize,
        memory_limit: usize,
        admission: Option<&dyn ScratchAdmission>,
    ) -> Result<Self, CombineError> {
        Self::with_file_and_admission(
            layout,
            labels,
            weights,
            folds,
            features,
            memory_limit,
            admission,
            |dir| tempfile::tempfile_in(dir),
        )
    }
}

impl<F: WindowFile> TrainingWindow<F> {
    #[cfg(test)]
    fn with_file(
        layout: &Samples,
        labels: &[f32],
        folds: &[Fold],
        features: usize,
        memory_limit: usize,
        create: impl FnOnce(&Path) -> io::Result<F>,
    ) -> Result<Self, CombineError> {
        Self::with_file_and_admission(
            layout,
            labels,
            None,
            folds,
            features,
            memory_limit,
            None,
            create,
        )
    }

    #[expect(clippy::too_many_arguments)]
    fn with_file_and_admission(
        layout: &Samples,
        labels: &[f32],
        weights: Option<&[f32]>,
        folds: &[Fold],
        features: usize,
        memory_limit: usize,
        admission: Option<&dyn ScratchAdmission>,
        create: impl FnOnce(&Path) -> io::Result<F>,
    ) -> Result<Self, CombineError> {
        let mut used = vec![false; layout.rows];
        for fold in folds {
            used[fold.train.clone()].fill(true);
            if let Some(valid) = &fold.valid {
                used[valid.clone()].fill(true);
            }
        }
        let mut offsets = Vec::with_capacity(layout.rows + 1);
        let mut source = Vec::new();
        let mut targets = Vec::new();
        let mut kept_weights = weights.map(|_| Vec::new());
        offsets.push(0);
        for (row, needed) in used.into_iter().enumerate() {
            if needed {
                for sample in layout.samples(row..row + 1) {
                    if labels[sample].is_finite() {
                        source.push(sample);
                        targets.push(labels[sample]);
                        if let (Some(src), Some(dst)) = (weights, kept_weights.as_mut()) {
                            dst.push(src[sample]);
                        }
                    }
                }
            }
            offsets.push(source.len());
        }
        let capacity = folds
            .iter()
            .map(|f| offsets[f.pred.start] - offsets[f.train.start])
            .max()
            .unwrap_or(0);
        let bytes = capacity
            .checked_mul(features)
            .and_then(|len| len.checked_mul(size_of::<f32>()))
            .ok_or_else(|| CombineError::Data("feature window size overflow".into()))?;
        let storage = if bytes <= memory_limit {
            Storage::Memory(vec![0.; capacity * features])
        } else {
            Storage::Disk(Spill::new(bytes, admission, create)?)
        };
        Ok(Self {
            offsets,
            source,
            labels: targets,
            weights: kept_weights,
            features,
            capacity,
            written: 0,
            storage,
        })
    }

    pub fn bytes(&self) -> usize {
        self.capacity * self.features * size_of::<f32>()
    }
    pub fn on_disk(&self) -> bool {
        matches!(self.storage, Storage::Disk(_))
    }
    fn finished(&self) -> bool {
        self.written == self.source.len()
    }

    fn append(
        &mut self,
        block: &FeatureBlock,
        stopped: &(impl Fn() -> bool + ?Sized),
    ) -> Result<(), CombineError> {
        let end = self.offsets[block.rows.end];
        debug_assert_eq!(self.written, self.offsets[block.rows.start]);
        let page = (IO_BYTES / size_of::<f32>() / self.features).max(1);
        while self.written < end {
            check_stop(stopped)?;
            let slot = self.written % self.capacity;
            let count = (end - self.written).min(self.capacity - slot).min(page);
            let data = block.gather(
                self.source[self.written..self.written + count]
                    .iter()
                    .copied(),
            );
            let offset = slot * self.features;
            match &mut self.storage {
                Storage::Memory(buf) => buf[offset..offset + data.len()].copy_from_slice(&data),
                Storage::Disk(file) => {
                    file.write_page(offset * size_of::<f32>(), bytemuck::cast_slice(&data))?;
                }
            }
            self.written += count;
        }
        Ok(())
    }

    #[cfg(test)]
    pub fn dataset(
        &mut self,
        rows: Range<usize>,
        fold: usize,
        stage: &str,
        stopped: &impl Fn() -> bool,
    ) -> Result<(Vec<f32>, Vec<f32>), CombineError> {
        self.dataset_bundle(rows, fold, stage, false, stopped)
            .map(|(x, y, _, _)| (x, y))
    }

    pub fn day_counts(&self, rows: Range<usize>) -> Vec<usize> {
        rows.map(|r| self.offsets[r + 1] - self.offsets[r])
            .collect()
    }

    #[expect(clippy::type_complexity)]
    pub fn dataset_bundle(
        &mut self,
        rows: Range<usize>,
        fold: usize,
        stage: &str,
        need_groups: bool,
        stopped: &(impl Fn() -> bool + ?Sized),
    ) -> Result<(Vec<f32>, Vec<f32>, Option<Vec<f32>>, Option<Vec<i32>>), CombineError> {
        let range = self.offsets[rows.start]..self.offsets[rows.end];
        if range.is_empty() {
            return Err(CombineError::Data(format!(
                "fold {fold} has no usable {stage} samples"
            )));
        }
        if range.start < self.written.saturating_sub(self.capacity) || range.end > self.written {
            return Err(CombineError::Data(format!(
                "fold {fold} {stage} samples outside feature window"
            )));
        }
        let mut x = vec![0.; range.len() * self.features];
        let mut src = range.start;
        while src < range.end {
            check_stop(stopped)?;
            let slot = src % self.capacity;
            let count = (range.end - src).min(self.capacity - slot);
            let offset = slot * self.features;
            let dst = (src - range.start) * self.features;
            let chunk = &mut x[dst..dst + count * self.features];
            match &mut self.storage {
                Storage::Memory(values) => {
                    chunk.copy_from_slice(&values[offset..offset + chunk.len()])
                }
                Storage::Disk(file) => {
                    file.seek_read(offset * size_of::<f32>())?;
                    for page in bytemuck::cast_slice_mut(chunk).chunks_mut(IO_BYTES) {
                        check_stop(stopped)?;
                        file.read_page(page)?;
                    }
                }
            }
            src += count;
        }
        let labels = self.labels[range.clone()].to_vec();
        let weights = self.weights.as_ref().map(|w| w[range.clone()].to_vec());
        let groups = if need_groups {
            let mut g = Vec::new();
            let mut total = 0usize;
            for r in rows {
                let len = self.offsets[r + 1] - self.offsets[r];
                if len > 0 {
                    let count = i32::try_from(len).map_err(|_| {
                        CombineError::Data("ranking query group exceeds i32".into())
                    })?;
                    g.push(count);
                    total += len;
                }
            }
            if g.is_empty() || total != labels.len() {
                return Err(CombineError::Data(format!(
                    "fold {fold} {stage} ranking group sum mismatch"
                )));
            }
            Some(g)
        } else {
            None
        };
        Ok((x, labels, weights, groups))
    }
}

#[cfg(test)]
mod tests;
