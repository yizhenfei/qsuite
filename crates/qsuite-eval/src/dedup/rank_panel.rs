use super::{ExactCorrResult, NeutralizedPanel, exact_rank_corr};
use crate::{
    EvalError,
    metrics::{RankCorrelation, pearson},
};
use qsuite_core::TradeDate;
use qsuite_factor::RankSorter;
use std::sync::Arc;

const MISSING: u16 = u16::MAX;

#[derive(Clone)]
pub struct DedupRankPanel(Representation);

#[derive(Clone)]
enum Representation {
    Raw(Arc<NeutralizedPanel>),
    Dense(Arc<Groups>),
}

struct Groups {
    dates: Vec<TradeDate>,
    width: usize,
    codes: Vec<u16>,
    raw_bytes: usize,
}

impl Groups {
    fn row(&self, day: usize) -> &[u16] {
        &self.codes[day * self.width..(day + 1) * self.width]
    }

    fn storage_size(days: usize, cells: usize) -> usize {
        size_of::<Self>() + days * size_of::<TradeDate>() + cells * size_of::<u16>()
    }

    fn build(raw: &NeutralizedPanel) -> Option<Self> {
        let width = raw.security_count;
        if raw.row_offsets.len() != raw.day_count() + 1
            || width == 0
            || width > usize::from(MISSING)
        {
            return None;
        }
        let cells = raw.day_count().checked_mul(width)?;
        let raw_bytes = raw.heap_bytes();
        if cells < 128
            || cells >= raw.values.len().saturating_mul(6)
            || Self::storage_size(raw.day_count(), cells) >= raw_bytes
        {
            return None;
        }
        let mut codes = vec![MISSING; cells];
        let dates = raw.dates.clone();
        if Self::storage_size(dates.capacity(), codes.capacity()) >= raw_bytes {
            return None;
        }
        let mut sorter = RankSorter::default();
        let mut order = Vec::with_capacity(width);
        for (d, row) in codes.chunks_exact_mut(width).enumerate() {
            let (cols, values) = raw.row(d);
            if cols.is_empty() {
                continue;
            }
            if cols.last().is_some_and(|&c| c as usize >= width)
                || !cols.is_sorted_by(|a, b| a < b)
                || values.iter().any(|v| v.is_nan())
            {
                return None;
            }
            order.clear();
            order.extend(0..cols.len());
            sorter.sort(values, &mut order);
            let mut code = 0u16;
            let mut prev = values[order[0]];
            for &i in &order {
                let v = values[i];
                if v != prev {
                    code += 1;
                    prev = v;
                }
                row[cols[i] as usize] = code;
            }
        }
        Some(Self {
            dates,
            width,
            codes,
            raw_bytes,
        })
    }
}

impl DedupRankPanel {
    pub fn new(raw: Arc<NeutralizedPanel>) -> Self {
        Self(match Groups::build(&raw) {
            Some(dense) => Representation::Dense(Arc::new(dense)),
            None => Representation::Raw(raw),
        })
    }

    pub fn heap_bytes(&self) -> usize {
        match &self.0 {
            Representation::Raw(p) => p.heap_bytes(),
            Representation::Dense(p) => {
                Groups::storage_size(p.dates.capacity(), p.codes.capacity())
            }
        }
    }

    #[cfg(test)]
    pub(super) fn shares_storage(&self, other: &Self) -> bool {
        use Representation::{Dense, Raw};
        match (&self.0, &other.0) {
            (Raw(a), Raw(b)) => Arc::ptr_eq(a, b),
            (Dense(a), Dense(b)) => Arc::ptr_eq(a, b),
            _ => false,
        }
    }

    pub fn raw_bytes(&self) -> usize {
        match &self.0 {
            Representation::Raw(p) => p.heap_bytes(),
            Representation::Dense(p) => p.raw_bytes,
        }
    }

    fn dates(&self) -> &[TradeDate] {
        match &self.0 {
            Representation::Raw(p) => &p.dates,
            Representation::Dense(p) => &p.dates,
        }
    }

    pub fn correlate(&self, id: i64, other: &Self) -> Result<ExactCorrResult, EvalError> {
        use Representation::{Dense, Raw};
        let valid = |p: &Self| !matches!(&p.0,Raw(raw) if raw.row_offsets.len()!=raw.day_count()+1);
        if self.dates() != other.dates() || !valid(self) || !valid(other) {
            return Err(EvalError::InvalidConfig(
                "neutralized panel dates and rows must align".into(),
            ));
        }
        match (&self.0, &other.0) {
            (Raw(a), Raw(b)) => exact_rank_corr(id, a, b),
            (Dense(a), Dense(b)) => {
                let mut left = Ranks::new(a.width);
                let mut right = Ranks::new(b.width);
                Ok(aggregate(id, a.dates.len(), |day| {
                    let x = a.row(day);
                    let y = b.row(day);
                    left.reset();
                    right.reset();
                    for (&i, &j) in x.iter().zip(y) {
                        if i != MISSING && j != MISSING {
                            left.push(i);
                            right.push(j);
                        }
                    }
                    let n = left.indices.len();
                    (n >= 2).then(|| (n, pearson(left.values(), right.values())))
                }))
            }
            (Raw(raw), Dense(dense)) | (Dense(dense), Raw(raw)) => {
                let mut x = Vec::new();
                let mut y = Vec::new();
                let mut corr = RankCorrelation::default();
                let reverse = matches!(self.0, Dense(_));
                Ok(aggregate(id, dense.dates.len(), |day| {
                    let (cols, values) = raw.row(day);
                    let codes = dense.row(day);
                    x.clear();
                    y.clear();
                    let mut next = 0;
                    for (&col, &v) in cols.iter().zip(values) {
                        let i = col as usize;
                        if i < next {
                            continue;
                        }
                        let Some(&code) = codes.get(i) else {
                            break;
                        };
                        next = i + 1;
                        if code != MISSING {
                            x.push(v);
                            y.push(f64::from(code));
                        }
                    }
                    let n = x.len();
                    (n >= 2).then(|| {
                        let (left, right) = if reverse { (&y, &x) } else { (&x, &y) };
                        (n, corr.correlation_and_x_median(left, right).0)
                    })
                }))
            }
        }
    }
}

fn aggregate(
    id: i64,
    days: usize,
    mut day_corr: impl FnMut(usize) -> Option<(usize, f64)>,
) -> ExactCorrResult {
    let (mut sum, mut overlap_days, mut overlap_securities) = (0., 0, 0);
    for day in 0..days {
        if let Some((n, r)) = day_corr(day) {
            sum += r;
            overlap_days += 1;
            overlap_securities += n;
        }
    }
    let n = overlap_days.max(1) as f64;
    let mean_rank_corr = sum / n;
    ExactCorrResult {
        id,
        mean_rank_corr,
        abs_mean_rank_corr: mean_rank_corr.abs(),
        overlap_days,
        avg_overlap_securities: overlap_securities as f64 / n,
    }
}

struct Ranks {
    counts: Vec<u16>,
    lookup: Vec<f64>,
    indices: Vec<u16>,
    ranks: Vec<f64>,
}

impl Ranks {
    fn new(width: usize) -> Self {
        Self {
            counts: vec![0; width],
            lookup: vec![0.; width],
            indices: Vec::with_capacity(width),
            ranks: Vec::with_capacity(width),
        }
    }
    fn reset(&mut self) {
        self.counts.fill(0);
        self.indices.clear();
    }
    fn push(&mut self, id: u16) {
        self.counts[id as usize] += 1;
        self.indices.push(id);
    }
    fn values(&mut self) -> &[f64] {
        let n = self.indices.len();
        let mut start = 0;
        for (rank, &count) in self.lookup.iter_mut().zip(&self.counts) {
            if count != 0 {
                let end = start + usize::from(count);
                *rank = crate::metrics::rank_fraction(start, end, n);
                start = end;
            }
        }
        // Emit ranks in original security order to preserve IEEE-754 sum order.
        self.ranks.clear();
        self.ranks
            .extend(self.indices.iter().map(|&i| self.lookup[i as usize]));
        &self.ranks
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn compare(a: &Arc<NeutralizedPanel>, b: &Arc<NeutralizedPanel>) {
        let x = DedupRankPanel::new(a.clone());
        let y = DedupRankPanel::new(b.clone());
        for item in [&x, &y] {
            assert!(item.heap_bytes() <= item.raw_bytes());
        }
        let actual = x.correlate(12, &y).unwrap();
        let expected = exact_rank_corr(12, a, b).unwrap();
        assert_eq!(actual.id, expected.id);
        assert_eq!(
            actual.mean_rank_corr.to_bits(),
            expected.mean_rank_corr.to_bits()
        );
        assert_eq!(
            actual.abs_mean_rank_corr.to_bits(),
            expected.abs_mean_rank_corr.to_bits()
        );
        assert_eq!(actual.overlap_days, expected.overlap_days);
        assert_eq!(
            actual.avg_overlap_securities.to_bits(),
            expected.avg_overlap_securities.to_bits()
        );
    }

    fn panel(w: usize, rows: Vec<Vec<(usize, f64)>>) -> Arc<NeutralizedPanel> {
        let dates = (1..=rows.len())
            .map(|d| format!("2024-01-{d:02}").parse().unwrap())
            .collect();
        Arc::new(NeutralizedPanel::from_rows(dates, w, rows, 0.9))
    }

    #[test]
    fn intersection_ranks_match_raw_spearman_with_ties_and_sparse_masks() {
        let mut seed = 7619u64;
        let mut make = |w: usize, k: usize| {
            let rows = (0..13)
                .map(|t| {
                    (0..w)
                        .filter_map(|i| {
                            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                            if t == 0
                                || t == 1 && i != 1
                                || t == 2 && i > 1
                                || k == 3 && !i.is_multiple_of(19)
                                || (i + t * 7).is_multiple_of(k + 4)
                            {
                                return None;
                            }
                            let value = match (seed >> 18) % 17 {
                                0 => -0.,
                                1 => 0.,
                                2 => f64::INFINITY,
                                3 => f64::NEG_INFINITY,
                                4 => f64::MIN_POSITIVE,
                                5 => f64::from_bits(1.0_f64.to_bits() + seed % 32),
                                _ => match k {
                                    0 => seed as f64,
                                    1 => 0.,
                                    4 => f64::NAN,
                                    _ => (seed % 29) as f64,
                                },
                            };
                            Some((i, value))
                        })
                        .collect()
                })
                .collect();
            panel(w, rows)
        };
        let panels = [
            make(513, 0),
            make(517, 1),
            make(271, 2),
            make(513, 3),
            make(513, 4),
            make(0, 1),
        ];
        for (i, a) in panels.iter().enumerate() {
            let packed = DedupRankPanel::new(a.clone());
            assert_eq!(matches!(packed.0, Representation::Dense(_)), i < 3);
            for b in &panels {
                compare(a, b);
            }
        }
    }

    #[test]
    fn largest_encodable_row_and_wide_fallback_preserve_all_ties() {
        let n = usize::from(u16::MAX);
        let a = panel(n, vec![(0..n).map(|i| (i, 1.)).collect()]);
        let b = panel(n, vec![(0..n).map(|i| (i, i as f64)).collect()]);
        let wide = panel(n + 1, vec![(0..=n).map(|i| (i, (n - i) as f64)).collect()]);
        assert!(matches!(
            DedupRankPanel::new(a.clone()).0,
            Representation::Dense(_)
        ));
        assert!(matches!(
            DedupRankPanel::new(wide.clone()).0,
            Representation::Raw(_)
        ));
        compare(&a, &a);
        compare(&a, &b);
        compare(&b, &wide);
        compare(&wide, &b);
    }

    #[test]
    fn malformed_or_unaligned_panels_keep_original_behavior() {
        let dense = panel(300, vec![(0..300).map(|i| (i, i as f64)).collect()]);
        let unsorted = panel(
            300,
            vec![vec![
                (0, 2.),
                (7, 3.),
                (7, 1.),
                (3, 4.),
                (299, 0.),
                (301, 5.),
            ]],
        );
        compare(&dense, &unsorted);
        compare(&unsorted, &dense);
        let mut invalid = (*dense).clone();
        invalid.dates.clear();
        let a = DedupRankPanel::new(dense);
        let b = DedupRankPanel::new(Arc::new(invalid));
        assert!(a.correlate(1, &b).is_err());
        assert!(b.correlate(1, &b).is_err());
    }
}
