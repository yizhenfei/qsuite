//! Cross-sectional CNE5 signal diagnostics on one aligned observation day.
#![expect(
    clippy::float_arithmetic,
    reason = "dimensionless signal regressions and return statistics use double precision"
)]

use std::collections::BTreeMap;

const EPS: f64 = 1e-12;
const RIDGE: f64 = 1e-10;
const MIN_GROUP: usize = 3;
type Style = [f64; 10];

#[derive(Debug)]
pub struct Fit {
    pub gamma: [f64; 10],
    /// Effective sector intercepts in code order. Zero denotes the pooled bucket
    /// or the common intercept when that bucket is too small.
    pub industry: Vec<(u32, f64)>,
    /// In input order, in units of the winsorized signal's sample deviation.
    pub residual: Vec<f64>,
    pub r2_total: f64,
    pub r2_style: f64,
    /// Either regression needed diagonal damping.
    pub ridge: bool,
}

fn median(values: &mut [f64]) -> f64 {
    let n = values.len();
    let (left, mid, _) = values.select_nth_unstable_by(n / 2, f64::total_cmp);
    if n.is_multiple_of(2) {
        mid.midpoint(left.iter().copied().fold(f64::NEG_INFINITY, f64::max))
    } else {
        *mid
    }
}

fn quantile(sorted: &[f64], p: f64) -> f64 {
    let pos = p * (sorted.len() - 1) as f64;
    let lo = sorted[pos.floor() as usize];
    let hi = sorted[pos.ceil() as usize];
    // Preserve tied endpoints exactly, even for large constant signals.
    if lo.is_sign_negative() == hi.is_sign_negative() {
        lo + (hi - lo) * pos.fract()
    } else {
        lo * (1.0 - pos.fract()) + hi * pos.fract()
    }
}

fn winsorize(signal: &[f64]) -> Vec<f64> {
    let mut scratch = signal.to_vec();
    let center = median(&mut scratch);
    for x in &mut scratch {
        *x = (*x - center).abs();
    }
    let mad = median(&mut scratch);
    let (lo, hi) = if mad > EPS {
        (center - 5.0 * mad, center + 5.0 * mad)
    } else {
        scratch.copy_from_slice(signal);
        scratch.sort_unstable_by(f64::total_cmp);
        (quantile(&scratch, 0.01), quantile(&scratch, 0.99))
    };
    for (x, &raw) in scratch.iter_mut().zip(signal) {
        *x = raw.clamp(lo, hi);
    }
    scratch
}

// Center before scaling to preserve small spreads on top of a large offset.
fn standardize(values: &mut [f64]) -> Option<()> {
    if values.len() < 2 {
        return None;
    }
    let min = values.iter().copied().fold(f64::INFINITY, f64::min);
    let max = values.iter().copied().fold(f64::NEG_INFINITY, f64::max);
    let origin = min.midpoint(max);
    let scale = (max - origin).max(origin - min);
    if scale <= 0.0 {
        return None;
    }
    for x in &mut *values {
        *x = (*x - origin) / scale;
    }
    let n = values.len() as f64;
    let mean = values.iter().sum::<f64>() / n;
    let std = (values.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / (n - 1.0)).sqrt();
    if !std.is_finite() || std * scale <= EPS {
        return None;
    }
    for x in values {
        *x = (*x - mean) / std;
    }
    Some(())
}

fn effective_sectors(sectors: &[u32]) -> Vec<u32> {
    let mut counts = BTreeMap::new();
    for &code in sectors {
        *counts.entry(code).or_insert(0usize) += 1;
    }
    let mut groups: Vec<_> = sectors
        .iter()
        .map(|&code| if counts[&code] < MIN_GROUP { 0 } else { code })
        .collect();
    let pooled = groups.iter().filter(|&&code| code == 0).count();
    if (1..MIN_GROUP).contains(&pooled) {
        groups.fill(0);
    }
    groups
}

fn dot(x: &[f64], y: &[f64]) -> f64 {
    x.iter().zip(y).map(|(a, b)| a * b).sum()
}

#[derive(Default)]
struct Center {
    x: Style,
    y: f64,
    count: usize,
}

impl Center {
    fn add(&mut self, x: &Style, y: f64) {
        self.count += 1;
        self.y += y;
        for (sum, value) in self.x.iter_mut().zip(x) {
            *sum += value;
        }
    }

    fn normalize(&mut self) {
        self.y /= self.count as f64;
        for x in &mut self.x {
            *x /= self.count as f64;
        }
    }

    fn intercept(&self, gamma: &Style) -> f64 {
        self.y - dot(&self.x, gamma)
    }
}

#[derive(Default)]
struct NormalEquations {
    gram: [Style; 10],
    rhs: Style,
}

impl NormalEquations {
    fn add(&mut self, x: &Style, y: f64, center: &Center, count: usize) {
        let dx: Style = std::array::from_fn(|j| x[j] - center.x[j]);
        let dy = y - center.y;
        for (i, &xi) in dx.iter().enumerate() {
            let xi = xi * count as f64;
            self.rhs[i] += xi * dy;
            for (entry, xj) in self.gram[i][..=i].iter_mut().zip(&dx) {
                *entry += xi * xj;
            }
        }
    }

    fn solve(&self) -> Option<(Style, bool)> {
        self.cholesky(0.0)
            .map(|beta| (beta, false))
            .or_else(|| self.cholesky(RIDGE).map(|beta| (beta, true)))
    }

    fn cholesky(&self, damping: f64) -> Option<Style> {
        let mut l = [[0.0; 10]; 10];
        let mut beta = self.rhs;
        for i in 0..10 {
            for j in 0..i {
                l[i][j] = (self.gram[i][j] - dot(&l[i][..j], &l[j][..j])) / l[j][j];
            }
            let diagonal = self.gram[i][i];
            let pivot = diagonal - dot(&l[i][..i], &l[i][..i]) + damping;
            // A repeated column can leave a small positive pivot by roundoff.
            let tolerance = if damping > 0.0 {
                EPS
            } else {
                EPS.max(32.0 * f64::EPSILON * diagonal)
            };
            if !pivot.is_finite() || pivot <= tolerance {
                return None;
            }
            l[i][i] = pivot.sqrt();
            beta[i] = (beta[i] - dot(&l[i][..i], &beta[..i])) / l[i][i];
        }
        for i in (0..10).rev() {
            let tail = (i + 1..10).map(|j| l[j][i] * beta[j]).sum::<f64>();
            beta[i] = (beta[i] - tail) / l[i][i];
        }
        beta.iter().all(|v| v.is_finite()).then_some(beta)
    }
}

/// Fit a prefiltered cross section. All rows must be finite and aligned so
/// callers can reuse the same stock indices for residuals and forward returns.
pub fn fit(signal: &[f64], style: &[[f64; 10]], sectors: &[u32]) -> Option<Fit> {
    if signal.len() < 100
        || signal.len() != style.len()
        || signal.len() != sectors.len()
        || !signal
            .iter()
            .chain(style.iter().flatten())
            .all(|x| x.is_finite())
    {
        return None;
    }
    let mut y = winsorize(signal);
    standardize(&mut y)?;
    let groups = effective_sectors(sectors);
    let mut centers = BTreeMap::<u32, Center>::new();
    let mut market = Center::default();
    let rows = style.iter().zip(&y).zip(&groups);
    for ((x, &s), &code) in rows.clone() {
        centers.entry(code).or_default().add(x, s);
        market.add(x, s);
    }
    for center in centers.values_mut() {
        center.normalize();
    }
    market.normalize();

    // FWL projects out the sector dummies.
    let mut equations = NormalEquations::default();
    for ((x, &s), code) in rows.clone() {
        equations.add(x, s, &centers[code], 1);
    }
    let (gamma, ridge) = equations.solve()?;

    // Global centered cross-products = within + between. Add one weighted
    // row per sector to the undamped system for the intercept-only controls.
    for center in centers.values() {
        equations.add(&center.x, center.y, &market, center.count);
    }
    let (beta, style_ridge) = equations.solve()?;
    let intercept = market.intercept(&beta);
    let mut residual = Vec::with_capacity(y.len());
    let mut style_sse = 0.0;
    for ((x, &s), code) in rows {
        let center = &centers[code];
        let dx: Style = std::array::from_fn(|j| x[j] - center.x[j]);
        residual.push(s - center.y - dot(&dx, &gamma));
        style_sse += (s - intercept - dot(x, &beta)).powi(2);
    }
    let total = dot(&y, &y);
    let r2_total = 1.0 - dot(&residual, &residual) / total;
    let r2_style = 1.0 - style_sse / total;
    if !r2_total.is_finite() || !r2_style.is_finite() {
        return None;
    }
    Some(Fit {
        gamma,
        industry: centers
            .into_iter()
            .map(|(code, c)| (code, c.intercept(&gamma)))
            .collect(),
        residual,
        r2_total,
        r2_style,
        ridge: ridge || style_ridge,
    })
}

/// Daily Fama–MacBeth slope with an intercept. Standardize equally on the
/// eligible intersection, then use estimation weights only for the regression.
pub fn fm_return(alpha: &[f64], weights: &[f64], specific: &[Option<f64>]) -> Option<f64> {
    if alpha.len() != weights.len() || alpha.len() != specific.len() {
        return None;
    }
    let rows = alpha
        .iter()
        .zip(weights)
        .zip(specific)
        .filter_map(|((&a, &w), &r)| {
            let r = r?;
            (a.is_finite() && w.is_finite() && w > 0.0 && r.is_finite()).then_some((a, w, r))
        });
    let mut z: Vec<_> = rows.clone().map(|(a, _, _)| a).collect();
    standardize(&mut z)?;
    let pairs = z.iter().zip(rows);
    let (mut weight, mut x_mean, mut y_mean) = (0.0, 0.0, 0.0);
    for (&x, (_, w, r)) in pairs.clone() {
        weight += w;
        x_mean += w * x;
        y_mean += w * r;
    }
    x_mean /= weight;
    y_mean /= weight;
    let (mut xx, mut xy) = (0.0, 0.0);
    for (&x, (_, w, r)) in pairs {
        xx += w * (x - x_mean).powi(2);
        xy += w * (x - x_mean) * (r - y_mean);
    }
    if !xx.is_finite() || xx <= EPS * weight {
        return None;
    }
    let slope = xy / xx;
    slope.is_finite().then_some(slope)
}

/// Newey–West t statistic for a mean, using Bartlett weights and the same
/// sample size denominator for every autocovariance.
pub fn nw_tstat(values: &[f64], lag: usize) -> Option<f64> {
    let n = values.len();
    if n < 2 || lag >= n || !values.iter().all(|v| v.is_finite()) {
        return None;
    }
    let offset = values[0];
    let mean = values.iter().map(|v| v - offset).sum::<f64>() / n as f64;
    let centered: Vec<_> = values.iter().map(|v| v - offset - mean).collect();
    let mut variance_sum = dot(&centered, &centered);
    for k in 1..=lag {
        let weight = 1.0 - k as f64 / (lag + 1) as f64;
        variance_sum += 2.0 * weight * dot(&centered[k..], &centered[..n - k]);
    }
    if !variance_sum.is_finite() || variance_sum <= 0.0 {
        return None;
    }
    let t = (offset + mean) * n as f64 / variance_sum.sqrt();
    t.is_finite().then_some(t)
}

#[cfg(test)]
#[path = "signal/tests.rs"]
mod tests;
