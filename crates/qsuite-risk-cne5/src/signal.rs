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
    count: usize,
}

impl Center {
    fn add(&mut self, x: &Style) {
        self.count += 1;
        for (sum, value) in self.x.iter_mut().zip(x) {
            *sum += value;
        }
    }

    fn normalize(&mut self) {
        for x in &mut self.x {
            *x /= self.count as f64;
        }
    }

    fn centered(&self, x: &Style) -> Style {
        std::array::from_fn(|j| x[j] - self.x[j])
    }
}

#[derive(Default)]
struct Gram([Style; 10]);

struct Cholesky {
    l: [Style; 10],
    ridge: bool,
}

impl Gram {
    fn add(&mut self, dx: &Style, count: usize) {
        for (i, &xi) in dx.iter().enumerate() {
            let xi = xi * count as f64;
            for (entry, xj) in self.0[i][..=i].iter_mut().zip(dx) {
                *entry += xi * xj;
            }
        }
    }

    fn decompose(&self) -> Option<Cholesky> {
        self.cholesky(0.0).or_else(|| self.cholesky(RIDGE))
    }

    fn cholesky(&self, damping: f64) -> Option<Cholesky> {
        let mut l = [[0.0; 10]; 10];
        for i in 0..10 {
            for j in 0..i {
                l[i][j] = (self.0[i][j] - dot(&l[i][..j], &l[j][..j])) / l[j][j];
            }
            let diagonal = self.0[i][i];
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
        }
        Some(Cholesky {
            l,
            ridge: damping > 0.0,
        })
    }
}

impl Cholesky {
    fn solve(&self, mut beta: Style) -> Option<Style> {
        let l = &self.l;
        for i in 0..10 {
            beta[i] = (beta[i] - dot(&l[i][..i], &beta[..i])) / l[i][i];
        }
        for i in (0..10).rev() {
            let tail = (i + 1..10).map(|j| l[j][i] * beta[j]).sum::<f64>();
            beta[i] = (beta[i] - tail) / l[i][i];
        }
        beta.iter().all(|v| v.is_finite()).then_some(beta)
    }
}

/// Reusable FWL and intercept-only designs for exactly one aligned stock sample.
/// Factor-specific missing observations require separate projections.
pub struct Projection<'a> {
    style: &'a [Style],
    centered: Vec<Style>,
    groups: Vec<usize>,
    centers: Vec<(u32, Center)>,
    market: Center,
    within: Cholesky,
    overall: Cholesky,
}

impl<'a> Projection<'a> {
    pub fn new(style: &'a [Style], sectors: &[u32]) -> Option<Self> {
        if style.len() < 100
            || style.len() != sectors.len()
            || !style.iter().flatten().all(|x| x.is_finite())
        {
            return None;
        }
        let codes = effective_sectors(sectors);
        let mut centers = BTreeMap::<u32, Center>::new();
        let mut market = Center::default();
        for (x, &code) in style.iter().zip(&codes) {
            centers.entry(code).or_default().add(x);
            market.add(x);
        }
        for center in centers.values_mut() {
            center.normalize();
        }
        market.normalize();
        let indices: BTreeMap<_, _> = centers
            .keys()
            .enumerate()
            .map(|(i, &code)| (code, i))
            .collect();
        let groups: Vec<_> = codes.iter().map(|code| indices[code]).collect();
        let centers: Vec<_> = centers.into_iter().collect();
        let mut gram = Gram::default();
        let centered = style
            .iter()
            .zip(&groups)
            .map(|(x, &group)| {
                let dx = centers[group].1.centered(x);
                gram.add(&dx, 1);
                dx
            })
            .collect();
        let within = gram.decompose()?;

        // Global centered cross-products = within + between. Use the undamped
        // Gram matrix and visit sectors in code order for both systems.
        for (_, center) in &centers {
            gram.add(&market.centered(&center.x), center.count);
        }
        let overall = gram.decompose()?;
        Some(Self {
            style,
            centered,
            groups,
            centers,
            market,
            within,
            overall,
        })
    }

    pub fn fit(&self, signal: &[f64]) -> Option<Fit> {
        if signal.len() != self.style.len() || !signal.iter().all(|x| x.is_finite()) {
            return None;
        }
        let mut y = winsorize(signal);
        standardize(&mut y)?;
        let mut means = vec![0.; self.centers.len()];
        let mut market = 0.;
        for (&s, &group) in y.iter().zip(&self.groups) {
            means[group] += s;
            market += s;
        }
        market /= self.market.count as f64;
        for (mean, (_, center)) in means.iter_mut().zip(&self.centers) {
            *mean /= center.count as f64;
        }

        let mut rhs = [0.; 10];
        for ((dx, &s), &group) in self.centered.iter().zip(&y).zip(&self.groups) {
            let dy = s - means[group];
            for (r, xi) in rhs.iter_mut().zip(dx) {
                *r += xi * dy;
            }
        }
        let gamma = self.within.solve(rhs)?;
        for (&mean, (_, center)) in means.iter().zip(&self.centers) {
            let dx = self.market.centered(&center.x);
            for (r, xi) in rhs.iter_mut().zip(dx) {
                *r += xi * center.count as f64 * (mean - market);
            }
        }
        let beta = self.overall.solve(rhs)?;
        let intercept = market - dot(&self.market.x, &beta);
        let mut residual = Vec::with_capacity(y.len());
        let mut style_sse = 0.0;
        for (i, &s) in y.iter().enumerate() {
            residual.push(s - means[self.groups[i]] - dot(&self.centered[i], &gamma));
            style_sse += (s - intercept - dot(&self.style[i], &beta)).powi(2);
        }
        let total = dot(&y, &y);
        let r2_total = 1.0 - dot(&residual, &residual) / total;
        let r2_style = 1.0 - style_sse / total;
        if !r2_total.is_finite() || !r2_style.is_finite() {
            return None;
        }
        Some(Fit {
            gamma,
            industry: self
                .centers
                .iter()
                .zip(means)
                .map(|((code, c), mean)| (*code, mean - dot(&c.x, &gamma)))
                .collect(),
            residual,
            r2_total,
            r2_style,
            ridge: self.within.ridge || self.overall.ridge,
        })
    }
}

/// Fit a prefiltered cross section. All rows must be finite and aligned so
/// callers can reuse the same stock indices for residuals and forward returns.
pub fn fit(signal: &[f64], style: &[[f64; 10]], sectors: &[u32]) -> Option<Fit> {
    Projection::new(style, sectors)?.fit(signal)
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
