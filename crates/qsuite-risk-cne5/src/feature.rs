//! Equal-weight projection of one day's feature columns onto sectors and styles.
#![expect(
    clippy::float_arithmetic,
    reason = "cross-sectional least squares and orthogonality checks use double precision"
)]

use qsuite_core::cne5::MIN_FEATURE_NEUTRALIZE_SAMPLES;
use std::collections::BTreeMap;

use crate::linalg::{Cholesky, Style};

mod qr;
use qr::Qr;

const EPS: f64 = 1e-12;

#[derive(Debug, Clone, Default)]
pub struct ProjectionStats {
    /// Distinct fitting masks, including those with insufficient observations.
    pub groups: u64,
    /// Cholesky attempts and actual QR factorizations, shared across right-hand sides.
    pub decompositions: u64,
    pub valid_cells: u64,
    pub insufficient_columns: u64,
    pub rank_deficient_columns: u64,
    /// Columns solved by QR, including those for which Cholesky was unsafe.
    pub recomputed_columns: u64,
    pub zero_columns: u64,
    pub max_error_f64: f64,
    pub max_error_f32: f64,
}

/// Replace each column with residuals in row order. Sector zero, non-finite
/// selected exposures and non-finite feature values produce missing cells (NaN).
/// Use sector one everywhere for a single intercept. Only reference rows fit
/// the model. Other rows require an identifiable prediction in a fitted sector.
///
/// Errors name the zero-based input column when applicable. Discard the day's
/// output on error, as earlier columns may already have been overwritten.
pub fn residualize(
    columns: &mut [Vec<f64>],
    reference: &[bool],
    sectors: &[u32],
    styles: &[[f64; 10]],
    k: usize,
) -> Result<ProjectionStats, String> {
    residualize_reported(
        columns,
        reference,
        sectors,
        styles,
        k,
        &vec![true; columns.len()],
    )
}

/// Count quality only for requested columns. A later fold may need additional
/// historical columns on the same day. They still share this factorization.
pub fn residualize_reported(
    columns: &mut [Vec<f64>],
    reference: &[bool],
    sectors: &[u32],
    styles: &[[f64; 10]],
    k: usize,
    report: &[bool],
) -> Result<ProjectionStats, String> {
    if report.len() != columns.len() {
        return Err("feature report mask length mismatch".into());
    }
    if !(1..=10).contains(&k) {
        return Err(format!("invalid style count k={k}, expected 1..=10"));
    }
    let n = reference.len();
    if sectors.len() != n || styles.len() != n {
        return Err("reference, sectors and styles must have equal lengths".into());
    }
    if let Some(j) = columns.iter().position(|x| x.len() != n) {
        return Err(format!(
            "column {j} has {} rows, expected {n}",
            columns[j].len()
        ));
    }
    if columns.is_empty() {
        return Ok(ProjectionStats::default());
    }

    let day = Day::new(reference, sectors, styles, k);
    let mut masks = BTreeMap::<Vec<u64>, Vec<usize>>::new();
    for (j, x) in columns.iter().enumerate() {
        let mut missing = vec![0; day.base.len().div_ceil(64)];
        for (p, &i) in day.base.iter().enumerate() {
            if !x[i].is_finite() {
                missing[p / 64] |= 1 << (p % 64);
            }
        }
        masks.entry(missing).or_default().push(j);
    }
    let mut stats = ProjectionStats {
        groups: masks.len() as u64,
        ..Default::default()
    };
    for (mask, indices) in masks {
        let gaps: usize = mask.iter().map(|w| w.count_ones() as usize).sum();
        let n = day.base.len() - gaps;
        if n >= MIN_FEATURE_NEUTRALIZE_SAMPLES {
            // Most histories have only a few gaps. Copy runs of valid rows
            // and visit each set bit once, retaining the security order.
            let mut absent = Vec::with_capacity(gaps);
            let mut rows = Vec::with_capacity(n + day.outside.len());
            let mut start = 0;
            for (block, mut bits) in mask.into_iter().enumerate() {
                while bits != 0 {
                    let p = block * 64 + bits.trailing_zeros() as usize;
                    rows.extend_from_slice(&day.base[start..p]);
                    absent.push(day.base[p]);
                    start = p + 1;
                    bits &= bits - 1;
                }
            }
            rows.extend_from_slice(&day.base[start..]);
            let moments = day.for_mask(&rows, &absent);
            rows.extend_from_slice(&day.outside);
            let sample = Sample {
                day: &day,
                rows,
                n,
                counts: &moments.counts,
            };
            // Dispatch outside the stock loops so the compiler can unroll
            // the short dot products without changing reduction order.
            let project = match k {
                1 => Sample::project::<1>,
                2 => Sample::project::<2>,
                3 => Sample::project::<3>,
                4 => Sample::project::<4>,
                5 => Sample::project::<5>,
                6 => Sample::project::<6>,
                7 => Sample::project::<7>,
                8 => Sample::project::<8>,
                9 => Sample::project::<9>,
                10 => Sample::project::<10>,
                _ => unreachable!("validated style count"),
            };
            if project(&sample, columns, &indices, &moments, &mut stats, report)? {
                continue;
            }
        }
        stats.insufficient_columns += indices.iter().filter(|&&j| report[j]).count() as u64;
        for j in indices {
            columns[j].fill(f64::NAN);
        }
    }
    Ok(stats)
}

#[derive(Clone)]
struct Moments {
    counts: Vec<usize>,
    sums: Vec<Style>,
    gram: [Style; 10],
}

impl Moments {
    fn new(c: usize) -> Self {
        Self {
            counts: vec![0; c],
            sums: vec![[0.; 10]; c],
            gram: [[0.; 10]; 10],
        }
    }

    fn update(&mut self, g: usize, v: &[f64], subtract: bool) {
        if subtract {
            self.counts[g] -= 1;
        } else {
            self.counts[g] += 1;
        }
        for (j, &value) in v.iter().enumerate() {
            let x = if subtract { -value } else { value };
            self.sums[g][j] += x;
            for (entry, other) in self.gram[j][..=j].iter_mut().zip(v) {
                *entry += x * other;
            }
        }
    }

    fn factor(&self, k: usize, scale: f64) -> Option<Cholesky> {
        let mut gram = self.gram;
        for (&count, sums) in self.counts.iter().zip(&self.sums) {
            if count == 0 {
                continue;
            }
            for (j, &s) in sums[..k].iter().enumerate() {
                let mean = s / count as f64;
                for (entry, other) in gram[j][..=j].iter_mut().zip(sums) {
                    *entry -= mean * other;
                }
            }
        }
        // Compare pivots to the scale *before* subtracting rows or sector means.
        // Normal equations square the condition number. Leave rank decisions to QR.
        Cholesky::factor(&gram, k, 0., 1e-8 * scale)
    }

    fn scale(&self, k: usize) -> f64 {
        (0..k).map(|j| self.gram[j][j]).fold(0., f64::max)
    }
}

struct Day<'a> {
    styles: &'a [Style],
    k: usize,
    sector: Vec<usize>,
    base: Vec<usize>,
    outside: Vec<usize>,
    full: Moments,
}

impl<'a> Day<'a> {
    fn new(reference: &[bool], sectors: &[u32], styles: &'a [Style], k: usize) -> Self {
        let mut codes = BTreeMap::new();
        let mut base = Vec::new();
        let mut outside = Vec::new();
        for (i, &code) in sectors.iter().enumerate() {
            if code == 0 || !styles[i][..k].iter().all(|v| v.is_finite()) {
                continue;
            }
            codes.insert(code, 0);
            if reference[i] {
                base.push(i);
            } else {
                outside.push(i);
            }
        }
        for (g, index) in codes.values_mut().enumerate() {
            *index = g;
        }
        let sector: Vec<_> = sectors
            .iter()
            .map(|code| codes.get(code).copied().unwrap_or(0))
            .collect();
        let mut full = Moments::new(codes.len());
        for &i in &base {
            full.update(sector[i], &styles[i][..k], false);
        }
        Self {
            styles,
            k,
            sector,
            base,
            outside,
            full,
        }
    }

    fn for_mask(&self, rows: &[usize], absent: &[usize]) -> Moments {
        let subtract = absent.len() <= rows.len();
        let mut moments = if subtract {
            self.full.clone()
        } else {
            Moments::new(self.full.counts.len())
        };
        for &i in if subtract { absent } else { rows } {
            moments.update(self.sector[i], &self.styles[i][..self.k], subtract);
        }
        moments
    }
}

/// The fitting rows form a prefix. No reduction may include the extrapolation tail.
struct Sample<'a> {
    day: &'a Day<'a>,
    rows: Vec<usize>,
    n: usize,
    counts: &'a [usize],
}

impl Sample<'_> {
    /// False means that no residual degrees of freedom remain.
    fn project<const K: usize>(
        &self,
        columns: &mut [Vec<f64>],
        indices: &[usize],
        moments: &Moments,
        stats: &mut ProjectionStats,
        report: &[bool],
    ) -> Result<bool, String> {
        let c = self.counts.iter().filter(|&&n| n > 0).count();
        if c == self.n {
            return Ok(false);
        }
        let k = K;
        let scale = if self.n * 2 >= self.day.base.len() {
            &self.day.full
        } else {
            moments
        }
        .scale(k);
        stats.decompositions += 1;
        let chol = moments.factor(k, scale);
        let mut qr = None;
        if chol.is_none() {
            let basis = Qr::new(self).map_err(|e| format!("column {}: {e}", indices[0]))?;
            stats.decompositions += 1;
            if basis.rank() < k {
                stats.rank_deficient_columns +=
                    indices.iter().filter(|&&j| report[j]).count() as u64;
            }
            if self.n <= c + basis.rank() {
                return Ok(false);
            }
            qr = Some(basis);
        } else if self.n <= c + k {
            return Ok(false);
        }

        let mut norms = [0.; 10];
        if chol.is_some() {
            // The uncentered diagonal already contains the squared norms.
            for (j, norm) in norms[..k].iter_mut().enumerate() {
                *norm = moments.gram[j][j].sqrt();
            }
        } else {
            // With suspected cancellation, recompute directly on valid rows.
            for &i in &self.rows[..self.n] {
                for (sum, v) in norms[..k].iter_mut().zip(&self.day.styles[i]) {
                    *sum += v * v;
                }
            }
            for norm in &mut norms[..k] {
                *norm = norm.sqrt();
            }
        }

        // Reuse the style means and residual buffer for all right-hand sides.
        let mut centers = moments.sums.clone();
        for (center, &count) in centers.iter_mut().zip(self.counts) {
            if count > 0 {
                for v in &mut center[..k] {
                    *v /= count as f64;
                }
            }
        }
        let mut r = Vec::with_capacity(self.rows.len());
        for &j in indices {
            let x = &mut columns[j];
            r.clear();
            let fast = chol.as_ref().and_then(|l| {
                self.solve::<K>(x, moments, &centers, l, &mut r)?;
                self.check::<K>(x, &mut r, &norms).ok()
            });
            let (zero, err64, err32) = if let Some(result) = fast {
                result
            } else {
                let basis = match &qr {
                    Some(basis) => basis,
                    None => {
                        stats.decompositions += 1;
                        qr.insert(Qr::new(self).map_err(|e| format!("column {j}: {e}"))?)
                    }
                };
                stats.recomputed_columns += u64::from(report[j]);
                basis
                    .solve(self, x, &mut r)
                    .map_err(|e| format!("column {j}: {e}"))?;
                self.check::<K>(x, &mut r, &norms)
                    .map_err(|e| format!("column {j}: {e}"))?
            };
            if report[j] {
                stats.valid_cells += self.n as u64;
                stats.zero_columns += u64::from(zero);
                stats.max_error_f64 = stats.max_error_f64.max(err64);
                stats.max_error_f32 = stats.max_error_f32.max(err32);
            }
            x.fill(f64::NAN);
            for (&i, &value) in self.rows.iter().zip(&r) {
                x[i] = value;
            }
        }
        Ok(true)
    }

    fn solve<const K: usize>(
        &self,
        x: &[f64],
        moments: &Moments,
        centers: &[Style],
        chol: &Cholesky,
        r: &mut Vec<f64>,
    ) -> Option<()> {
        let mut means = vec![0.; self.counts.len()];
        let mut rhs = [0.; 10];
        let k = K;
        for &i in &self.rows[..self.n] {
            means[self.day.sector[i]] += x[i];
            for (h, v) in rhs[..k].iter_mut().zip(&self.day.styles[i]) {
                *h += v * x[i];
            }
        }
        for (g, mean) in means.iter_mut().enumerate() {
            if self.counts[g] > 0 {
                *mean /= self.counts[g] as f64;
                for (h, s) in rhs[..k].iter_mut().zip(&moments.sums[g]) {
                    *h -= s * *mean;
                }
            }
        }
        let beta = chol.solve(rhs)?;
        for (p, &i) in self.rows.iter().enumerate() {
            let g = self.day.sector[i];
            let count = self.counts[g];
            if count == 0 || !x[i].is_finite() {
                r.push(f64::NAN);
            } else if p < self.n && count == 1 {
                r.push(0.);
            } else {
                let fitted = (0..k)
                    .map(|j| (self.day.styles[i][j] - centers[g][j]) * beta[j])
                    .sum::<f64>();
                let value = x[i] - means[g] - fitted;
                if p >= self.n && !(value as f32).is_finite() {
                    return None;
                }
                r.push(value);
            }
        }
        Some(())
    }

    fn check<const K: usize>(
        &self,
        x: &[f64],
        r: &mut [f64],
        norms: &Style,
    ) -> Result<(bool, f64, f64), String> {
        let mut xx = 0.;
        let mut groups = vec![[0.; 2]; self.counts.len()];
        let mut styles = [[0.; 2]; 10];
        let mut squared = [0.; 2];
        for (&i, &value) in self.rows.iter().zip(r.iter()).take(self.n) {
            xx += x[i] * x[i];
            let pair = [value, f64::from(value as f32)];
            let group = &mut groups[self.day.sector[i]];
            for t in 0..2 {
                squared[t] += pair[t] * pair[t];
                group[t] += pair[t];
            }
            for (s, v) in styles[..K].iter_mut().zip(&self.day.styles[i]) {
                s[0] += v * pair[0];
                s[1] += v * pair[1];
            }
        }
        if !xx.is_finite() || !squared[0].is_finite() {
            return Err("non-finite feature or residual norm".into());
        }
        if !squared[1].is_finite() {
            let row = r[..self.n]
                .iter()
                .position(|&v| !(v as f32).is_finite())
                .expect("a finite f32 vector cannot overflow the f64 sum of squares");
            return Err(format!("non-finite f32 residual at row {}", self.rows[row]));
        }
        if squared[0].sqrt() <= EPS * xx.sqrt() {
            r[..self.n].fill(0.);
            return Ok((true, 0., 0.));
        }
        let mut errors = [0.0_f64; 2];
        let directions = groups
            .iter()
            .zip(self.counts)
            .map(|(s, &count)| (s, (count as f64).sqrt()))
            .chain(styles[..K].iter().zip(norms.iter().copied()));
        for (products, norm) in directions {
            for t in 0..2 {
                if norm > 0. && squared[t] > 0. {
                    let error = products[t].abs() / norm / squared[t].sqrt();
                    if !error.is_finite() || !norm.is_finite() {
                        return Err("non-finite normalized inner product".into());
                    }
                    errors[t] = errors[t].max(error);
                }
            }
        }
        let [err64, err32] = errors;
        if err64 > EPS || err32 > 1e-6 {
            return Err(format!(
                "orthogonality failed (f64={err64:e}, f32={err32:e})"
            ));
        }
        Ok((false, err64, err32))
    }
}
