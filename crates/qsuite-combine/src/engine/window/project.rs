use super::{
    ColumnStream, CombineError, FactorStream, FeatureBlock, Features, Range, TrainingWindow,
    check_stop, finite_f32, preprocess,
};

use std::collections::VecDeque;

/// A projected time series never materializes future rows. Broadcast rows
/// occupy a single slot regardless of what later rows contain.
pub(super) struct CausalSeries<'a> {
    stream: FactorStream<'a>,
    window: usize,
    n: usize,
    history: VecDeque<Box<[f64]>>,
}

impl<'a> CausalSeries<'a> {
    pub(super) fn new(
        mut stream: FactorStream<'a>,
        start: usize,
        target: usize,
        n: usize,
        window: usize,
        stopped: &(impl Fn() -> bool + Sync),
    ) -> Result<Self, CombineError> {
        let window = window.max(2);
        let first = start.max(target.saturating_sub(window - 1));
        super::fast_forward_stream(&mut stream, start, first, stopped)?;
        let mut series = Self {
            stream,
            window,
            n,
            history: VecDeque::new(),
        };
        let mut row = first;
        while row < target {
            check_stop(stopped)?;
            row = target.min(row + super::MAX_BLOCK_DAYS);
            for values in series.stream.advance(row)?.chunks_exact(n) {
                series.push(values);
            }
        }
        Ok(series)
    }

    fn push(&mut self, values: &[f64]) {
        if self.history.len() == self.window {
            self.history.pop_front();
        }
        let uniform = values.iter().all(|v| v.to_bits() == values[0].to_bits());
        self.history.push_back(if uniform {
            Box::new([values[0]])
        } else {
            values.into()
        });
    }
    fn advance(&mut self, end: usize) -> Result<Vec<f64>, CombineError> {
        let mut raw = self.stream.advance(end)?;
        let min = preprocess::ts_min_valid(self.window);
        let mut buf = Vec::with_capacity(self.window);
        let mut devs = Vec::with_capacity(self.window);
        for row in raw.chunks_exact_mut(self.n) {
            self.push(row);
            let broadcast = self.history.iter().all(|r| r.len() == 1);
            let width = if broadcast { 1 } else { self.n };
            for (i, v) in row[..width].iter_mut().enumerate() {
                if !v.is_finite() {
                    *v = f64::NAN;
                    continue;
                }
                buf.clear();
                buf.extend(
                    self.history
                        .iter()
                        .map(|r| r[i.min(r.len() - 1)])
                        .filter(|x| x.is_finite()),
                );
                *v = if buf.len() < min {
                    f64::NAN
                } else {
                    preprocess::finish_ts_zscore(*v, &mut buf, &mut devs)
                };
            }
            if broadcast {
                row.fill(row[0]);
            }
        }
        Ok(raw)
    }
}

impl Features<'_> {
    /// Keep the original sample layout. A column may have a separate causal
    /// stream for scoring, in which case only the primary goes into the window.
    pub(super) fn advance_projected(
        &mut self,
        rows: Range<usize>,
        predicting: bool,
        cache: Option<&mut TrainingWindow>,
        stopped: &(impl Fn() -> bool + Sync + ?Sized),
    ) -> Result<FeatureBlock, CombineError> {
        let projector = self.projector.as_mut().expect("projection enabled");
        let layout = &self.layout;
        let n = layout.securities;
        let samples = layout.samples(rows.clone());
        let end = self.origin + rows.end;
        let overrides = if predicting { self.overrides.len() } else { 0 };
        let width = self.columns.len();
        let mut overridden = vec![false; width];
        for (i, _) in self.overrides.iter().take(overrides) {
            overridden[*i] = true;
        }
        let streams = self
            .columns
            .iter_mut()
            .enumerate()
            .map(|(i, col)| (i, false, col))
            .chain(
                self.overrides
                    .iter_mut()
                    .take(overrides)
                    .map(|(i, col)| (*i, true, col)),
            )
            .collect();
        // Even unused columns must advance their expression state. No sample
        // or value from a different column participates in a fitted section.
        let raw = qsuite_eval::evaluate_batch(streams, self.threads, |(i, alternate, stream)| {
            check_stop(stopped)?;
            let (values, preprocess) = match stream {
                ColumnStream::CrossSection(stream) => (stream.advance(end)?, true),
                ColumnStream::TsZscore(_) => unreachable!("projected series use rolling history"),
                ColumnStream::ProjectedTs(ts) => (ts.advance(end)?, false),
            };
            Ok::<_, CombineError>((i, alternate, values, preprocess))
        })
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
        let mut output = vec![vec![f32::NAN; samples.len()]; raw.len()];
        let mut section = Vec::with_capacity(n);
        let mut reference = vec![false; n];
        for row in rows.clone() {
            check_stop(stopped)?;
            let day = self.origin + row;
            let roles = projector.roles(day);
            if roles.is_empty() {
                continue;
            }
            let day_samples = layout.samples(row..row + 1);
            let sec = |s: usize| layout.sample_cells[s] % n;
            reference.fill(false);
            for s in day_samples.clone() {
                reference[sec(s)] = self.reference.is_none_or(|m| m[layout.sample_cells[s]]);
            }
            let mut columns = Vec::new();
            let mut slots = Vec::new();
            let mut report = Vec::new();
            let offset = (row - rows.start) * n;
            for (slot, (index, alternate, values, cross_section)) in raw.iter().enumerate() {
                let role = roles[*index];
                let emit = role & 2 != 0 && (*alternate || !overridden[*index]);
                if !emit && (*alternate || role & 1 == 0) {
                    continue;
                }
                section.clear();
                section.extend(day_samples.clone().filter_map(|s| {
                    let i = sec(s);
                    let v = values[offset + i];
                    v.is_finite().then_some((i, v))
                }));
                if *cross_section {
                    let belongs = |i: usize| reference[i];
                    preprocess::preprocess_section_with_sigma(
                        &mut section,
                        self.mode,
                        self.winsor_clip_sigma,
                        self.reference.map(|_| &belongs as &dyn Fn(usize) -> bool),
                    );
                }
                let mut dense = vec![f64::NAN; n];
                for &(i, v) in &section {
                    dense[i] = v;
                }
                columns.push(dense);
                slots.push(slot);
                report.push(emit);
            }
            projector.apply(self.panel, day, &reference, &mut columns, &report)?;
            for (slot, col) in slots.into_iter().zip(columns) {
                for s in day_samples.clone() {
                    output[slot][s - samples.start] = finite_f32(col[sec(s)]);
                }
            }
        }
        let replacements = output.split_off(width);
        let mut block = FeatureBlock {
            rows: rows.clone(),
            samples,
            columns: output,
        };
        if let Some(cache) = cache {
            cache.append(&block, stopped)?;
        }
        for ((i, _), col) in self.overrides.iter().zip(replacements) {
            block.columns[*i] = col;
        }
        self.next = rows.end;
        Ok(block)
    }
}
