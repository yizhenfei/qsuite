//! Single-day CNE5 exposures. All fits use the estimation universe, in input order.
#![expect(
    clippy::float_arithmetic,
    reason = "CNE5 cross-sectional statistics use f64 before FLOAT32 storage"
)]

use std::collections::BTreeMap;

use qsuite_core::cne5::{Cne5ExposureRow, Cne5Style, STYLE_NAMES};

const EPS: f64 = 1e-12;
const CHECK_TOLERANCE: f64 = 1e-10;

// First raw descriptor and consecutive loadings. Nlsize is derived from Size.
const COMPOSITES: [(Cne5Style, usize, &[f64]); 9] = [
    (Cne5Style::Size, 0, &[1.0]),
    (Cne5Style::Beta, 1, &[1.0]),
    (Cne5Style::Momentum, 2, &[1.0]),
    (Cne5Style::Resvol, 3, &[0.74, 0.16, 0.10]),
    (Cne5Style::Bp, 6, &[1.0]),
    (Cne5Style::Liquidity, 7, &[0.35, 0.35, 0.30]),
    (Cne5Style::Ey, 10, &[0.65, 0.35]),
    (Cne5Style::Growth, 12, &[0.34, 0.66]),
    (Cne5Style::Leverage, 14, &[0.38, 0.35, 0.27]),
];

pub(super) fn apply(
    exposures: &mut [Cne5ExposureRow],
    circ_caps: &[f64],
    descriptors: &[[f64; 17]],
) -> Result<(usize, f64), String> {
    let n = exposures.len();
    if n != circ_caps.len() || n != descriptors.len() {
        return Err("CNE5 cross-section length mismatch".into());
    }
    let mut pool = Pool::new(exposures, circ_caps)?;
    pool.set_weights(exposures);
    if pool.members.len() < 2 {
        for row in exposures {
            row.styles.fill(0.0);
        }
        return Ok((0, 0.0));
    }

    let mut styles: [Vec<f64>; STYLE_NAMES.len()] = std::array::from_fn(|_| vec![0.0; n]);
    let mut raw = Vec::with_capacity(n);
    for (style, first, loadings) in COMPOSITES {
        let values = &mut styles[style as usize];
        for (offset, &loading) in loadings.iter().enumerate() {
            raw.clear();
            raw.extend(descriptors.iter().map(|row| row[first + offset]));
            pool.winsorize_and_fill(&mut raw);
            pool.normalize(&mut raw, style)?;
            for (value, &x) in values.iter_mut().zip(&raw) {
                *value += loading * x;
            }
        }
        pool.winsorize_and_fill(values);
        pool.normalize(values, style)?;
    }

    let [size, beta, _, resvol, nlsize, _, liquidity, ..] = &mut styles;
    for (y, &x) in nlsize.iter_mut().zip(size.iter()) {
        *y = x * x * x;
    }
    pool.remove_projection(nlsize, size);
    pool.winsorize_and_fill(nlsize);
    pool.normalize(nlsize, Cne5Style::Nlsize)?;

    // Weighted Gram-Schmidt keeps the size projection when beta is collinear.
    raw.clone_from(beta);
    pool.remove_projection(&mut raw, size);
    pool.remove_projection(resvol, size);
    pool.remove_projection(resvol, &raw);
    pool.normalize(resvol, Cne5Style::Resvol)?;
    pool.remove_projection(liquidity, size);
    pool.normalize(liquidity, Cne5Style::Liquidity)?;

    let mut clipped = 0;
    let mut max_error = 0.0_f64;
    for (index, values) in styles.iter().enumerate() {
        pool.check(values, STYLE_NAMES[index])?;
        for (row, &value) in exposures.iter_mut().zip(values) {
            if !value.is_finite() {
                return Err(format!("non-finite CNE5 {} exposure", STYLE_NAMES[index]));
            }
            let bounded = value.clamp(-5.0, 5.0);
            clipped += usize::from(value.abs() > 5.0);
            let stored = bounded as f32;
            max_error = max_error.max((bounded - f64::from(stored)).abs());
            row.styles[index] = stored;
        }
    }
    Ok((clipped, max_error))
}

struct Pool<'a> {
    members: Vec<usize>,
    caps: &'a [f64],
    total_cap: f64,
    sector: Vec<usize>,
    sector_stats: Vec<(f64, usize)>,
    scratch: Vec<f64>,
}

impl<'a> Pool<'a> {
    fn new(rows: &[Cne5ExposureRow], caps: &'a [f64]) -> Result<Self, String> {
        let mut members = Vec::with_capacity(rows.len());
        let mut total_cap = 0.0;
        let mut sector = Vec::with_capacity(rows.len());
        let mut ids = BTreeMap::new();
        for (i, row) in rows.iter().enumerate() {
            if row.in_est_universe {
                if !caps[i].is_finite() || caps[i] <= 0.0 {
                    return Err(format!("invalid CNE5 estimation cap at row {i}"));
                }
                members.push(i);
                total_cap += caps[i];
            }
            let next = ids.len();
            sector.push(*ids.entry(row.sector_code).or_insert(next));
        }
        if !total_cap.is_finite() {
            return Err("CNE5 estimation cap sum overflow".into());
        }
        Ok(Self {
            scratch: Vec::with_capacity(members.len()),
            members,
            caps,
            total_cap,
            sector,
            sector_stats: vec![(0.0, 0); ids.len()],
        })
    }

    fn set_weights(&mut self, rows: &mut [Cne5ExposureRow]) {
        for row in rows.iter_mut() {
            row.est_weight = 0.0;
        }
        if self.members.is_empty() {
            return;
        }
        self.scratch.clear();
        for &i in &self.members {
            let root = self.caps[i].sqrt();
            rows[i].est_weight = root;
            self.scratch.push(root);
        }
        let limit = percentile(&mut self.scratch, 99);
        let mut sum = 0.0;
        for &i in &self.members {
            rows[i].est_weight = rows[i].est_weight.min(limit);
            sum += rows[i].est_weight;
        }
        for &i in &self.members {
            rows[i].est_weight /= sum;
        }
    }

    fn winsorize_and_fill(&mut self, values: &mut [f64]) {
        let valid = || {
            self.members
                .iter()
                .map(|&i| values[i])
                .filter(|x| x.is_finite())
        };
        self.scratch.clear();
        self.scratch.extend(valid());
        if self.scratch.is_empty() {
            values.fill(0.0);
            return;
        }
        let median = percentile(&mut self.scratch, 50);
        for x in &mut self.scratch {
            *x = (*x - median).abs();
        }
        let mad = percentile(&mut self.scratch, 50);
        let (lo, hi) = if mad > EPS {
            (median - 5.0 * mad, median + 5.0 * mad)
        } else {
            self.scratch.clear();
            self.scratch.extend(valid());
            (
                percentile(&mut self.scratch, 1),
                percentile(&mut self.scratch, 99),
            )
        };

        let mut missing = false;
        for x in values.iter_mut() {
            if x.is_finite() {
                *x = x.clamp(lo, hi);
            } else {
                missing = true;
            }
        }
        if missing {
            self.sector_stats.fill((0.0, 0));
            for &i in &self.members {
                if values[i].is_finite() {
                    let (sum, count) = &mut self.sector_stats[self.sector[i]];
                    *sum += values[i];
                    *count += 1;
                }
            }
            for (x, &sector) in values.iter_mut().zip(&self.sector) {
                if !x.is_finite() {
                    let (sum, count) = self.sector_stats[sector];
                    *x = if count > 0 { sum / count as f64 } else { 0.0 };
                }
            }
        }
    }

    // Subtract an origin first to retain variation in nearly constant columns.
    // Sample variance is about the arithmetic mean, independent of the cap center.
    fn moments(&self, values: &[f64], origin: f64) -> (f64, f64) {
        let mut weighted = 0.0;
        let mut sum = 0.0;
        for &i in &self.members {
            let delta = values[i] - origin;
            weighted += self.caps[i] * delta;
            sum += delta;
        }
        let n = self.members.len() as f64;
        let mean = sum / n;
        let mut squares = 0.0;
        for &i in &self.members {
            squares += (values[i] - origin - mean).powi(2);
        }
        (weighted / self.total_cap, (squares / (n - 1.0)).sqrt())
    }

    fn normalize(&self, values: &mut [f64], style: Cne5Style) -> Result<(), String> {
        let origin = values[self.members[0]];
        let (center, std) = self.moments(values, origin);
        // An overflowing variance would otherwise give a zero reciprocal and
        // silently turn a nonconstant column into a degenerate style.
        if !center.is_finite() || !std.is_finite() {
            return Err(format!(
                "non-finite CNE5 {} moments",
                STYLE_NAMES[style as usize]
            ));
        }
        if std <= EPS {
            values.fill(0.0);
            return Ok(());
        }
        let scale = std.recip();
        for x in values {
            *x = (*x - origin - center) * scale;
        }
        Ok(())
    }

    fn remove_projection(&self, y: &mut [f64], x: &[f64]) {
        let mut x_mean = 0.0;
        let mut y_mean = 0.0;
        for &i in &self.members {
            x_mean += self.caps[i] * x[i];
            y_mean += self.caps[i] * y[i];
        }
        x_mean /= self.total_cap;
        y_mean /= self.total_cap;
        let mut norm = 0.0;
        let mut cross = 0.0;
        for &i in &self.members {
            let dx = x[i] - x_mean;
            let weighted = self.caps[i] * dx;
            norm += weighted * dx;
            cross += weighted * (y[i] - y_mean);
        }
        let slope = if norm > EPS * EPS * self.total_cap {
            cross / norm
        } else {
            0.0
        };
        for (target, &predictor) in y.iter_mut().zip(x) {
            *target = *target - y_mean - slope * (predictor - x_mean);
        }
    }

    fn check(&self, values: &[f64], name: &str) -> Result<(), String> {
        let (mean, std) = self.moments(values, 0.0);
        if !mean.is_finite()
            || !std.is_finite()
            || mean.abs() > CHECK_TOLERANCE
            || (std > EPS && (std - 1.0).abs() > CHECK_TOLERANCE)
        {
            return Err(format!(
                "CNE5 {name} normalization failed: mean={mean}, std={std}"
            ));
        }
        Ok(())
    }
}

// Linear interpolation at (n - 1) * p / 100, selecting only the needed ranks.
fn percentile(values: &mut [f64], p: usize) -> f64 {
    let position = (values.len() - 1) * p;
    let rank = position / 100;
    let remainder = position % 100;
    if remainder == 0 {
        return *values.select_nth_unstable_by(rank, f64::total_cmp).1;
    }
    let (lo, hi) = if p <= 50 {
        let (left, hi, _) = values.select_nth_unstable_by(rank + 1, f64::total_cmp);
        (left.iter().copied().fold(f64::NEG_INFINITY, f64::max), *hi)
    } else {
        let (_, lo, right) = values.select_nth_unstable_by(rank, f64::total_cmp);
        (*lo, right.iter().copied().fold(f64::INFINITY, f64::min))
    };
    if remainder == 50 {
        lo.midpoint(hi)
    } else {
        lo + (hi - lo) * (remainder as f64 / 100.0)
    }
}

#[cfg(test)]
mod tests;
