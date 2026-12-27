use super::{ExactCorrResult, NeutralizedPanel, exact_rank_corr};
use crate::{
    EvalError,
    metrics::{RankCorrelation, pearson},
};
use qsuite_core::TradeDate;
use qsuite_factor::RankSorter;
use std::sync::Arc;

const MISSING: u16 = u16::MAX;
const DOUBLE_RANK_WIDTH: usize = 1 << 15;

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
    members: Box<[u16]>,
    raw_bytes: usize,
}

pub(super) struct PanelBuilder {
    groups: Groups,
    nnz: usize,
}

impl PanelBuilder {
    pub(super) fn new(days: usize, width: usize) -> Option<Self> {
        let cells = width.checked_mul(days)?;
        if width == 0 || width > usize::from(MISSING) || cells < 128 || cells > u32::MAX as usize {
            return None;
        }
        Some(Self {
            groups: Groups {
                dates: Vec::with_capacity(days),
                width,
                codes: vec![MISSING; cells],
                members: vec![0; days].into_boxed_slice(),
                raw_bytes: 0,
            },
            nnz: 0,
        })
    }

    pub(super) fn push(
        &mut self,
        date: TradeDate,
        members: &[usize],
        values: &[f64],
        order: &[usize],
    ) {
        let start = self.groups.dates.len() * self.groups.width;
        let row = &mut self.groups.codes[start..start + self.groups.width];
        encode_row(row, values, order, |i| members[i]);
        self.groups.members[self.groups.dates.len()] = members.len() as u16;
        self.groups.dates.push(date);
        self.nnz += members.len();
    }

    pub(super) fn finish(mut self) -> Option<DedupRankPanel> {
        let p = &mut self.groups;
        let days = p.dates.len();
        p.raw_bytes = NeutralizedPanel::storage_size(days, days + 1, self.nnz, self.nnz);
        if p.codes.len() >= self.nnz.saturating_mul(6)
            || Groups::storage_size(p.dates.capacity(), p.codes.capacity()) >= p.raw_bytes
        {
            return None;
        }
        Some(DedupRankPanel(Representation::Dense(Arc::new(self.groups))))
    }
}

fn encode_row(row: &mut [u16], values: &[f64], order: &[usize], column: impl Fn(usize) -> usize) {
    // width<=32768: code = start + end - 1 (< MISSING); code and (code >> 1) < width keep order.
    let mut start = 0;
    while start < order.len() {
        let mut end = start + 1;
        while end < order.len() && values[order[start]] == values[order[end]] {
            end += 1;
        }
        let code = if row.len() <= DOUBLE_RANK_WIDTH {
            start + end - 1
        } else {
            start
        };
        for &i in &order[start..end] {
            row[column(i)] = code as u16;
        }
        start = end;
    }
}

impl Groups {
    fn row(&self, day: usize) -> &[u16] {
        &self.codes[day * self.width..(day + 1) * self.width]
    }

    fn storage_size(days: usize, cells: usize) -> usize {
        size_of::<Self>()
            + days * (size_of::<TradeDate>() + size_of::<u16>())
            + cells * size_of::<u16>()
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
        let mut members = vec![0; raw.day_count()].into_boxed_slice();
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
            members[d] = cols.len() as u16;
            order.clear();
            order.extend(0..cols.len());
            sorter.sort(values, &mut order);
            encode_row(row, values, &order, |i| cols[i] as usize);
        }
        Some(Self {
            dates,
            width,
            codes,
            members,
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

    pub fn security_count(&self) -> usize {
        match &self.0 {
            Representation::Raw(p) => p.security_count,
            Representation::Dense(p) => p.width,
        }
    }

    fn dates(&self) -> &[TradeDate] {
        match &self.0 {
            Representation::Raw(p) => &p.dates,
            Representation::Dense(p) => &p.dates,
        }
    }

    pub fn correlate(&self, id: i64, other: &Self) -> Result<ExactCorrResult, EvalError> {
        Self::correlator()(self, id, other)
    }

    /// Create a serial pair evaluator for exact deduplication. The closure owns
    /// scratch space only, and may be reused with different panels and widths.
    pub fn correlator() -> impl FnMut(&Self, i64, &Self) -> Result<ExactCorrResult, EvalError> {
        let mut scratch = DenseRanks::default();
        move |left, id, right| left.correlate_with::<false>(id, right, &mut scratch)
    }

    pub fn correlate_signed_strict(
        &self,
        id: i64,
        other: &Self,
    ) -> Result<ExactCorrResult, EvalError> {
        Self::signed_strict_correlator()(self, id, other)
    }

    /// Like [`Self::correlator`], but exclude degenerate days for signed matrices.
    pub fn signed_strict_correlator()
    -> impl FnMut(&Self, i64, &Self) -> Result<ExactCorrResult, EvalError> {
        let mut scratch = DenseRanks::default();
        move |left, id, right| left.correlate_with::<true>(id, right, &mut scratch)
    }

    fn correlate_with<const STRICT: bool>(
        &self,
        id: i64,
        other: &Self,
        scratch: &mut DenseRanks,
    ) -> Result<ExactCorrResult, EvalError> {
        use Representation::{Dense, Raw};
        let valid = |p: &Self| !matches!(&p.0,Raw(raw) if raw.row_offsets.len()!=raw.day_count()+1);
        if self.dates() != other.dates() || !valid(self) || !valid(other) {
            return Err(EvalError::InvalidConfig(
                "neutralized panel dates and rows must align".into(),
            ));
        }
        let finalize = |mut res: ExactCorrResult| {
            if STRICT && res.overlap_days == 0 {
                res.mean_rank_corr = f64::NAN;
                res.abs_mean_rank_corr = f64::NAN;
                res.avg_overlap_securities = 0.0;
            }
            res
        };
        match (&self.0, &other.0) {
            (Raw(a), Raw(b)) if STRICT => crate::dedup::exact_rank_corr_strict(id, a, b),
            (Raw(a), Raw(b)) => exact_rank_corr(id, a, b),
            (Dense(a), Dense(b)) => {
                let DenseRanks { left, right } = scratch;
                left.set_width(a.width);
                right.set_width(b.width);
                Ok(finalize(aggregate(id, a.dates.len(), |day| {
                    let x = a.row(day);
                    let y = b.row(day);
                    // Write in security order and read only the first n matches for this day.
                    let mut n = 0;
                    for (&i, &j) in x.iter().zip(y) {
                        if i != MISSING && j != MISSING {
                            left.indices[n] = i;
                            right.indices[n] = j;
                            n += 1;
                        }
                    }
                    if n < 2 {
                        return None;
                    }
                    let x = left.values(a.members[day], n);
                    let y = right.values(b.members[day], n);
                    let r = if STRICT {
                        crate::metrics::pearson_strict(x, y)?
                    } else {
                        pearson(x, y)
                    };
                    Some((n, r))
                })))
            }
            (Raw(raw), Dense(dense)) | (Dense(dense), Raw(raw)) => {
                let mut x = Vec::new();
                let mut y = Vec::new();
                let mut corr = RankCorrelation::default();
                let reverse = matches!(self.0, Dense(_));
                Ok(finalize(aggregate(id, dense.dates.len(), |day| {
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
                    if n < 2 {
                        return None;
                    }
                    let (left, right) = if reverse { (&y, &x) } else { (&x, &y) };
                    let r = if STRICT {
                        corr.correlation_strict(left, right)?
                    } else {
                        corr.correlation_and_x_median(left, right).0
                    };
                    Some((n, r))
                })))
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

#[derive(Default)]
struct DenseRanks {
    left: Ranks,
    right: Ranks,
}

#[derive(Default)]
struct Ranks {
    counts: Vec<u16>,
    lookup: Vec<f64>,
    indices: Vec<u16>,
    ranks: Vec<f64>,
}

impl Ranks {
    fn set_width(&mut self, width: usize) {
        // The active length, not the largest allocation, selects the code format.
        // Keep capacity on shrink, even across DOUBLE_RANK_WIDTH.
        if self.indices.len() < width {
            self.counts = vec![0; width];
            self.lookup = vec![0.; width];
            self.indices = vec![0; width];
            self.ranks = Vec::with_capacity(width);
        } else if self.counts.len() != width {
            self.counts.resize(width, 0);
            self.lookup.resize(width, 0.);
        }
    }
    fn values(&mut self, members: u16, n: usize) -> &[f64] {
        let indices = &self.indices[..n];
        let compact = self.counts.len() <= DOUBLE_RANK_WIDTH;
        self.ranks.clear();
        if compact && n == usize::from(members) {
            // Exact f64::from(code) / (2.0 * (n - 1)) in column order keeps IEEE-754 bit-identity.
            let denom = 2. * (n - 1) as f64;
            self.ranks
                .extend(indices.iter().map(|&code| f64::from(code) / denom));
            return &self.ranks;
        }
        self.counts.fill(0);
        let shift = usize::from(compact);
        for &code in indices {
            self.counts[(code as usize) >> shift] += 1;
        }
        let mut start = 0;
        for (rank, &count) in self.lookup.iter_mut().zip(&self.counts) {
            if count != 0 {
                let end = start + usize::from(count);
                *rank = qsuite_factor::stats::rank_unit_value(start, end, n);
                start = end;
            }
        }
        // Emit ranks in original security order to preserve IEEE-754 sum order.
        self.ranks
            .extend(indices.iter().map(|&i| self.lookup[(i as usize) >> shift]));
        &self.ranks
    }
}

impl DedupRankPanel {
    pub fn is_unshared(&self) -> bool {
        match &self.0 {
            Representation::Raw(p) => Arc::strong_count(p) == 1,
            Representation::Dense(p) => Arc::strong_count(p) == 1,
        }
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
        assert_bits(&actual, &expected);
    }

    fn assert_bits(actual: &ExactCorrResult, expected: &ExactCorrResult) {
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
    fn reuse_matches_raw_across_width_changes_errors_and_degenerate_days() {
        let make = |width: usize, step: usize, sign: f64| {
            let row: Vec<_> = (0..width)
                .step_by(step)
                .map(|i| (i, sign * (i / 5) as f64))
                .collect();
            panel(width, vec![row, vec![(0, 7.)], vec![(1, 0.), (2, 0.)]])
        };
        let wide = make(32769, 1, -1.);
        let compact = make(32768, 1, 1.);
        let small = make(193, 2, 1.);
        let sparse = make(193, 19, -1.);
        let empty = panel(193, vec![vec![], vec![], vec![]]);
        let invalid = DedupRankPanel::new(panel(10, vec![vec![]]));
        let mut exact = DedupRankPanel::correlator();
        let mut strict = DedupRankPanel::signed_strict_correlator();
        for (a, b) in [
            (&wide, &compact),
            (&small, &small),
            (&small, &sparse),
            (&sparse, &small),
            (&sparse, &empty),
            (&compact, &wide),
            (&small, &wide),
            (&wide, &small),
        ] {
            let x = DedupRankPanel::new(a.clone());
            let y = DedupRankPanel::new(b.clone());
            let expected = exact_rank_corr(9, a, b).unwrap();
            let actual = exact(&x, 9, &y).unwrap();
            assert_bits(&actual, &expected);
            let signed = strict(&x, 9, &y).unwrap();
            assert_bits(
                &signed,
                &crate::dedup::exact_rank_corr_strict(9, a, b).unwrap(),
            );
            if signed.mean_rank_corr < 0.0 {
                assert_eq!((actual.overlap_days, signed.overlap_days), (2, 1));
                let threshold = expected.abs_mean_rank_corr;
                assert_eq!(
                    [threshold.next_down(), threshold, threshold.next_up()]
                        .map(|t| actual.abs_mean_rank_corr >= t),
                    [true, true, false]
                );
            }
            for error in [exact(&x, 9, &invalid), strict(&invalid, 9, &y)] {
                assert!(
                    matches!(error, Err(EvalError::InvalidConfig(msg)) if msg == "neutralized panel dates and rows must align")
                );
            }
        }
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
    fn doubled_ranks_cover_tail_ties_mixed_widths_and_one_sided_overlap() {
        let mut v = Vec::new();
        for width in [32768, 32769] {
            v.push(panel(
                width,
                vec![(0..width).map(|i| (i, i as f64)).collect()],
            ));
            v.push(panel(
                width,
                vec![(0..width).map(|i| (i, (i / 2) as f64)).collect()],
            ));
            v.push(panel(
                width,
                vec![
                    (0..width)
                        .filter(|i| i % 7 != 0)
                        .map(|i| (i, (i % 113) as f64))
                        .collect(),
                ],
            ));
        }
        let dense = DedupRankPanel::new(v[0].clone());
        let Representation::Dense(g) = dense.0 else {
            panic!("expected dense ranks");
        };
        assert_eq!(g.row(0)[32767], u16::MAX - 1);
        for (l, r) in [
            (0, 1),
            (0, 2),
            (1, 3),
            (3, 4),
            (3, 2),
            (2, 5),
            (4, 1),
            (5, 0),
        ] {
            compare(&v[l], &v[r]);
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
        let invalid_width = invalid.security_count;
        let a = DedupRankPanel::new(dense.clone());
        let b = DedupRankPanel::new(Arc::new(invalid));
        assert!(a.correlate(1, &b).is_err());
        assert!(b.correlate(1, &b).is_err());
        let mut wider = (*dense).clone();
        wider.security_count += 1;
        let wider = DedupRankPanel::new(Arc::new(wider));
        assert_eq!(a.security_count(), dense.security_count);
        assert_eq!(b.security_count(), invalid_width);
        assert_eq!(wider.security_count(), dense.security_count + 1);
    }

    #[test]
    fn correlate_signed_strict_handles_sign_constant_ties_and_partial_overlap() {
        // Day 0: identical (+1), Day 1: ties (1, 1, 3), Day 2: constant (skipped)
        let a = DedupRankPanel::new(panel(
            4,
            vec![
                vec![(0, 1.0), (1, 2.0), (2, 3.0), (3, 4.0)],
                vec![(0, 1.0), (1, 1.0), (2, 3.0), (3, 4.0)],
                vec![(0, 5.0), (1, 5.0), (2, 5.0)],
            ],
        ));
        let neg_a = DedupRankPanel::new(panel(
            4,
            vec![
                vec![(0, -1.0), (1, -2.0), (2, -3.0), (3, -4.0)],
                vec![(0, -1.0), (1, -1.0), (2, -3.0), (3, -4.0)],
                vec![(0, -5.0), (1, -5.0), (2, -5.0)],
            ],
        ));
        let constant = DedupRankPanel::new(panel(
            4,
            vec![
                vec![(0, 2.0), (1, 2.0), (2, 2.0)],
                vec![(0, 2.0), (1, 2.0), (2, 2.0)],
                vec![(0, 2.0), (1, 2.0), (2, 2.0)],
            ],
        ));
        let partial = DedupRankPanel::new(panel(
            4,
            vec![
                vec![(0, 10.0)], // <2 overlap -> skipped
                vec![(0, 1.0), (1, 2.0), (2, 3.0), (3, 4.0)],
                vec![(0, 1.0), (1, 2.0), (2, 3.0), (3, 4.0)],
            ],
        ));
        // Orthogonal: symmetric V-shape vs monotone on 3 points
        let mono = DedupRankPanel::new(panel(3, vec![vec![(0, 1.0), (1, 2.0), (2, 3.0)]]));
        let vshape = DedupRankPanel::new(panel(3, vec![vec![(0, 1.0), (1, 0.0), (2, 1.0)]]));

        let self_res = a.correlate_signed_strict(1, &a).unwrap();
        assert_eq!(self_res.overlap_days, 2);
        assert!((self_res.mean_rank_corr - 1.0).abs() < 1e-12);

        let neg_res = a.correlate_signed_strict(2, &neg_a).unwrap();
        assert_eq!(neg_res.overlap_days, 2);
        assert!((neg_res.mean_rank_corr + 1.0).abs() < 1e-12);

        let const_res = a.correlate_signed_strict(3, &constant).unwrap();
        assert_eq!(const_res.overlap_days, 0);
        assert!(const_res.mean_rank_corr.is_nan());

        let const_self = constant.correlate_signed_strict(3, &constant).unwrap();
        assert_eq!(const_self.overlap_days, 0);
        assert!(const_self.mean_rank_corr.is_nan());

        let ortho_res = mono.correlate_signed_strict(4, &vshape).unwrap();
        assert_eq!(ortho_res.overlap_days, 1);
        assert!(ortho_res.mean_rank_corr.abs() < 1e-12);

        let part_res = a.correlate_signed_strict(5, &partial).unwrap();
        assert_eq!(part_res.overlap_days, 1);
        assert!(part_res.mean_rank_corr > 0.9);
    }
}
