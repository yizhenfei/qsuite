//! Pivoted modified Gram-Schmidt with reorthogonalization. Carry the same
//! column operations through the outside rows to evaluate Q there without
//! recovering potentially ill-conditioned regression coefficients.
use super::{EPS, Sample};
use crate::linalg::dot;

pub(super) struct Qr {
    basis: Vec<Vec<f64>>,
    estimable: Vec<bool>,
}

impl Sample<'_> {
    // Subtract a sector anchor before summing so constant columns, including
    // non-binary decimals, vanish exactly. Only fitting rows determine shifts.
    fn center(&self, values: &mut [f64]) {
        let mut origins = vec![0.; self.counts.len()];
        let mut sums = vec![0.; self.counts.len()];
        for (&i, &v) in self.rows[..self.n].iter().zip(values.iter()) {
            origins[self.day.sector[i]] = v;
        }
        for (&i, &v) in self.rows[..self.n].iter().zip(values.iter()) {
            let g = self.day.sector[i];
            sums[g] += v - origins[g];
        }
        for (&i, v) in self.rows.iter().zip(values) {
            let g = self.day.sector[i];
            if self.counts[g] > 0 {
                *v = (*v - origins[g]) - sums[g] / self.counts[g] as f64;
            }
        }
    }
}

fn remove(q: &[f64], values: &mut [f64], n: usize) {
    let coefficient = dot(&q[..n], &values[..n]);
    for (v, &a) in values.iter_mut().zip(q) {
        *v -= coefficient * a;
    }
}

impl Qr {
    pub(super) fn new(sample: &Sample<'_>) -> Result<Self, &'static str> {
        let n = sample.n;
        let mut remaining = Vec::with_capacity(sample.day.k);
        let mut scales = vec![0.0_f64; sample.rows.len() - n];
        for j in 0..sample.day.k {
            let mut col: Vec<_> = sample
                .rows
                .iter()
                .map(|&i| sample.day.styles[i][j])
                .collect();
            sample.center(&mut col);
            for (scale, value) in scales.iter_mut().zip(&col[n..]) {
                *scale = scale.max(value.abs());
            }
            remaining.push(col);
        }

        let mut basis: Vec<Vec<f64>> = Vec::new();
        let mut first = 0.;
        while !remaining.is_empty() {
            // Stable removal preserves canonical order for exact ties.
            let mut pivot = 0;
            let mut norm = 0.;
            for (j, col) in remaining.iter().enumerate() {
                let length = dot(&col[..n], &col[..n]).sqrt();
                if !length.is_finite() {
                    return Err("non-finite QR pivot");
                }
                if length > norm {
                    norm = length;
                    pivot = j;
                }
            }
            if basis.is_empty() {
                first = norm;
            }
            if norm <= first * EPS {
                break;
            }
            let mut q = remaining.remove(pivot);
            // Small pivots amplify roundoff from every previous direction.
            // Reorthogonalize against the entire basis before normalizing.
            if !basis.is_empty() {
                sample.center(&mut q);
                for previous in &basis {
                    remove(previous, &mut q, n);
                }
                norm = dot(&q[..n], &q[..n]).sqrt();
                if !norm.is_finite() {
                    return Err("non-finite QR pivot");
                }
                if norm <= first * EPS {
                    remaining.insert(pivot, q);
                    continue;
                }
            }
            for v in &mut q {
                *v /= norm;
            }
            for col in &mut remaining {
                remove(&q, col, n);
            }
            basis.push(q);
        }

        // Every rejected column encodes a linear dependence. A new row must
        // satisfy all of them for its fitted value to be unique.
        let estimable = scales
            .iter()
            .enumerate()
            .map(|(p, &scale)| {
                remaining
                    .iter()
                    .all(|v| v[n + p].abs() <= EPS * first.max(scale))
            })
            .collect();
        Ok(Self { basis, estimable })
    }

    pub(super) fn rank(&self) -> usize {
        self.basis.len()
    }

    pub(super) fn solve(
        &self,
        sample: &Sample<'_>,
        x: &[f64],
        r: &mut Vec<f64>,
    ) -> Result<(), String> {
        r.clear();
        r.extend(sample.rows.iter().map(|&i| x[i]));
        // A second projection removes roundoff even when the residual is tiny
        // relative to the input, without changing the chosen numerical rank.
        for _ in 0..2 {
            sample.center(r);
            for q in &self.basis {
                remove(q, r, sample.n);
            }
        }
        for (p, value) in r[sample.n..].iter_mut().enumerate() {
            let i = sample.rows[sample.n + p];
            if !x[i].is_finite() || sample.counts[sample.day.sector[i]] == 0 || !self.estimable[p] {
                *value = f64::NAN;
            } else if !(*value as f32).is_finite() {
                return Err(format!("non-finite extrapolated residual at row {i}"));
            }
        }
        Ok(())
    }
}
