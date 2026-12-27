#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]

use crate::CombineError;
use qsuite_factor::{RankSorter, stats};
use qsuite_factor_types::combine::{
    LinearFoldModel, LinearLoss, LinearMethod, LinearTrainParams, LinearValidMetric,
    MissingLegPolicy,
};

const EPS: f64 = 1e-12;
const ZERO_WEIGHT_EPS: f64 = 1e-12;
const HUBER_MAX_OUTER_ITER: usize = 50;

pub(crate) struct LinearDataset<'a> {
    pub x: &'a [f32],
    pub y: &'a [f32],
    pub base_weights: Option<&'a [f32]>,
    /// Number of valid rows in each calendar day/bar slot (including 0-count days).
    /// Used for time-decay lags (training) and cross-sectional RankIC (validation).
    pub day_counts: Option<&'a [usize]>,
}

pub(crate) struct LinearFitResult {
    pub model: LinearFoldModel,
    pub iterations_run: usize,
    pub best_valid_metric: Option<f64>,
    pub active_features: usize,
}

#[derive(Clone, Copy)]
struct ActiveCol {
    orig_col: usize,
    mean: f64,
    inv_scale: f64,
}

struct PreparedTrain {
    n_rows: usize,
    n_features: usize,
    active_cols: Vec<ActiveCol>,
    feature_means: Vec<f64>,
    feature_scales: Vec<f64>,
    /// Row-major standardized/centered matrix of shape `[n_rows, p]` where `p = active_cols.len()`.
    /// Non-finite inputs are mapped to `0.0`.
    z: Vec<f64>,
    y: Vec<f64>,
    /// Normalized sample weights `a_i`, summing to 1.0.
    a: Vec<f64>,
}

struct GramSystem {
    p: usize,
    /// Row-major symmetric matrix `G = sum_i m_i (z_i - x_bar)(z_i - x_bar)^T`.
    g: Vec<f64>,
    /// Vector `c = sum_i m_i (z_i - x_bar)(y_i - y_bar)`.
    c: Vec<f64>,
    x_bar: Vec<f64>,
    y_bar: f64,
}

fn normalized_weights(
    n_rows: usize,
    base_weights: Option<&[f32]>,
    day_counts: Option<&[usize]>,
    time_decay_halflife: Option<f64>,
) -> Result<Vec<f64>, CombineError> {
    if n_rows == 0 {
        return Err(CombineError::Data("linear training set is empty".into()));
    }
    let mut raw = Vec::with_capacity(n_rows);
    if let Some(bw) = base_weights {
        if bw.len() != n_rows {
            return Err(CombineError::Data(
                "linear base_weights length mismatch".into(),
            ));
        }
        for &w in bw {
            let wf = f64::from(w);
            if !wf.is_finite() || wf < 0.0 {
                return Err(CombineError::Data(
                    "linear sample weight must be finite and nonnegative".into(),
                ));
            }
            raw.push(wf);
        }
    } else {
        raw.resize(n_rows, 1.0);
    }

    if let Some(h) = time_decay_halflife {
        if let Some(counts) = day_counts {
            let total: usize = counts.iter().sum();
            if total != n_rows {
                return Err(CombineError::Data(
                    "linear time_decay day_counts sum mismatch".into(),
                ));
            }
            let num_days = counts.len();
            let mut offset = 0usize;
            for (day_idx, &count) in counts.iter().enumerate() {
                if count == 0 {
                    continue;
                }
                let lag = (num_days - 1 - day_idx) as f64;
                let decay = 2.0_f64.powf(-lag / h);
                for w in &mut raw[offset..offset + count] {
                    *w *= decay;
                }
                offset += count;
            }
        } else {
            // Fallback for time-series windows where each row represents a sequential step.
            for (i, w) in raw.iter_mut().enumerate() {
                let lag = (n_rows - 1 - i) as f64;
                *w *= 2.0_f64.powf(-lag / h);
            }
        }
    }

    let sum_w: f64 = raw.iter().sum();
    if !sum_w.is_finite() || sum_w <= 0.0 {
        return Err(CombineError::Data(
            "linear sample weights sum must be positive".into(),
        ));
    }
    for w in &mut raw {
        *w /= sum_w;
    }
    Ok(raw)
}

fn prepare_train(
    data: &LinearDataset<'_>,
    n_features: usize,
    params: &LinearTrainParams,
) -> Result<PreparedTrain, CombineError> {
    let n_rows = data.y.len();
    if n_features < 2 {
        return Err(CombineError::InvalidConfig(
            "linear combine requires at least 2 input features".into(),
        ));
    }
    if data.x.len() != n_rows * n_features {
        return Err(CombineError::Data(
            "linear feature matrix shape mismatch".into(),
        ));
    }
    let a = normalized_weights(
        n_rows,
        data.base_weights,
        data.day_counts,
        params.time_decay_halflife,
    )?;
    let mut y = Vec::with_capacity(n_rows);
    for &yi in data.y {
        let yf = f64::from(yi);
        if !yf.is_finite() {
            return Err(CombineError::Data(
                "linear training label must be finite".into(),
            ));
        }
        y.push(yf);
    }

    let mut feature_means = vec![0.0; n_features];
    let mut feature_scales = vec![0.0; n_features];
    let mut active_cols = Vec::with_capacity(n_features);

    for j in 0..n_features {
        let mut w_sum = 0.0;
        let mut wx_sum = 0.0;
        for i in 0..n_rows {
            let xij = f64::from(data.x[i * n_features + j]);
            if xij.is_finite() {
                let wi = a[i];
                w_sum += wi;
                wx_sum += wi * xij;
            }
        }
        if w_sum <= 0.0 {
            continue;
        }
        let mu = wx_sum / w_sum;
        let mut var_sum = 0.0;
        for i in 0..n_rows {
            let xij = f64::from(data.x[i * n_features + j]);
            if xij.is_finite() {
                let d = xij - mu;
                var_sum += a[i] * d * d;
            }
        }
        let sigma = (var_sum / w_sum).max(0.0).sqrt();
        feature_means[j] = mu;
        if sigma <= EPS || !sigma.is_finite() {
            feature_scales[j] = 0.0;
            continue;
        }
        let scale = if params.standardize_features {
            sigma
        } else {
            1.0
        };
        feature_scales[j] = scale;
        active_cols.push(ActiveCol {
            orig_col: j,
            mean: mu,
            inv_scale: 1.0 / scale,
        });
    }

    let p = active_cols.len();
    let mut z = vec![0.0; n_rows * p];
    for i in 0..n_rows {
        let src_row = &data.x[i * n_features..(i + 1) * n_features];
        let dst_row = &mut z[i * p..(i + 1) * p];
        for (c, col) in active_cols.iter().enumerate() {
            let v = f64::from(src_row[col.orig_col]);
            if v.is_finite() {
                dst_row[c] = (v - col.mean) * col.inv_scale;
            }
        }
    }

    Ok(PreparedTrain {
        n_rows,
        n_features,
        active_cols,
        feature_means,
        feature_scales,
        z,
        y,
        a,
    })
}

fn build_gram(train: &PreparedTrain, m: &[f64], fit_intercept: bool) -> GramSystem {
    let p = train.active_cols.len();
    let n = train.n_rows;
    let mut x_bar = vec![0.0; p];
    let mut y_bar = 0.0;
    if fit_intercept {
        let mut s = 0.0;
        for i in 0..n {
            let mi = m[i];
            if mi == 0.0 {
                continue;
            }
            s += mi;
            y_bar += mi * train.y[i];
            let row = &train.z[i * p..(i + 1) * p];
            for c in 0..p {
                x_bar[c] += mi * row[c];
            }
        }
        if s > 0.0 {
            let inv_s = 1.0 / s;
            y_bar *= inv_s;
            for v in &mut x_bar {
                *v *= inv_s;
            }
        }
    }

    let mut g = vec![0.0; p * p];
    let mut c_vec = vec![0.0; p];
    let mut centered = vec![0.0; p];
    for i in 0..n {
        let mi = m[i];
        if mi == 0.0 {
            continue;
        }
        let row = &train.z[i * p..(i + 1) * p];
        for j in 0..p {
            centered[j] = row[j] - x_bar[j];
        }
        let yc = train.y[i] - y_bar;
        for j in 0..p {
            let mcj = mi * centered[j];
            c_vec[j] += mcj * yc;
            let g_row = &mut g[j * p..(j + 1) * p];
            for k in j..p {
                g_row[k] += mcj * centered[k];
            }
        }
    }
    for j in 0..p {
        for k in (j + 1)..p {
            g[k * p + j] = g[j * p + k];
        }
    }

    GramSystem {
        p,
        g,
        c: c_vec,
        x_bar,
        y_bar,
    }
}

fn solve_cholesky(gram: &GramSystem, alpha: f64) -> Result<Vec<f64>, CombineError> {
    let p = gram.p;
    if p == 0 {
        return Ok(Vec::new());
    }
    // Lower triangular Cholesky factor L of (G + alpha * I).
    let mut l = vec![0.0; p * p];
    for i in 0..p {
        for j in 0..=i {
            let mut sum = gram.g[i * p + j];
            if i == j {
                sum += alpha;
            }
            for k in 0..j {
                sum -= l[i * p + k] * l[j * p + k];
            }
            if i == j {
                if sum <= 0.0 || !sum.is_finite() {
                    return Err(CombineError::Data(
                        "linear Ridge Cholesky failed: matrix is not positive definite".into(),
                    ));
                }
                l[i * p + j] = sum.sqrt();
            } else {
                l[i * p + j] = sum / l[j * p + j];
            }
        }
    }

    // Forward substitution: L * u = c
    let mut u = vec![0.0; p];
    for i in 0..p {
        let mut sum = gram.c[i];
        for k in 0..i {
            sum -= l[i * p + k] * u[k];
        }
        u[i] = sum / l[i * p + i];
    }

    // Back substitution: L^T * beta = u
    let mut beta = vec![0.0; p];
    for i in (0..p).rev() {
        let mut sum = u[i];
        for k in (i + 1)..p {
            sum -= l[k * p + i] * beta[k];
        }
        beta[i] = sum / l[i * p + i];
        if !beta[i].is_finite() {
            return Err(CombineError::Data(
                "linear Ridge Cholesky produced non-finite coefficient".into(),
            ));
        }
    }
    Ok(beta)
}

#[inline]
fn soft_threshold(z: f64, lambda: f64) -> f64 {
    if z > lambda {
        z - lambda
    } else if z < -lambda {
        z + lambda
    } else {
        0.0
    }
}

fn solve_coordinate_descent(
    gram: &GramSystem,
    alpha: f64,
    l1_ratio: f64,
    non_negative: bool,
    max_iter: usize,
    tol: f64,
    warm_start: Option<&[f64]>,
) -> (Vec<f64>, usize) {
    let p = gram.p;
    if p == 0 {
        return (Vec::new(), 0);
    }
    let l1 = alpha * l1_ratio;
    let l2 = alpha * (1.0 - l1_ratio);
    let mut beta = match warm_start {
        Some(init) if init.len() == p => init.to_vec(),
        _ => vec![0.0; p],
    };
    if non_negative {
        for b in &mut beta {
            if *b < 0.0 {
                *b = 0.0;
            }
        }
    }

    // Maintain g_beta[j] = sum_k G[j, k] * beta[k] for O(p) updates per coordinate.
    let mut g_beta = vec![0.0; p];
    for j in 0..p {
        let mut s = 0.0;
        let row = &gram.g[j * p..(j + 1) * p];
        for k in 0..p {
            if beta[k] != 0.0 {
                s += row[k] * beta[k];
            }
        }
        g_beta[j] = s;
    }

    let update_coord = |j: usize, beta: &mut [f64], g_beta: &mut [f64]| -> f64 {
        let old = beta[j];
        let denom = gram.g[j * p + j] + l2;
        let new_val = if denom <= 0.0 {
            0.0
        } else {
            let r_j = gram.c[j] - g_beta[j] + gram.g[j * p + j] * old;
            let mut v = soft_threshold(r_j, l1) / denom;
            if non_negative && v < 0.0 {
                v = 0.0;
            }
            v
        };
        let diff = new_val - old;
        if diff != 0.0 {
            beta[j] = new_val;
            let col = &gram.g[j * p..(j + 1) * p];
            for k in 0..p {
                g_beta[k] += col[k] * diff;
            }
        }
        diff.abs()
    };

    let mut active = vec![false; p];
    let mut iters = 0usize;
    let mut full_sweep = true;

    while iters < max_iter {
        iters += 1;
        let mut max_diff = 0.0_f64;
        let mut entered_active = false;
        for j in 0..p {
            if !full_sweep && !active[j] {
                continue;
            }
            let was_zero = beta[j] == 0.0;
            let diff = update_coord(j, &mut beta, &mut g_beta);
            if diff > max_diff {
                max_diff = diff;
            }
            if beta[j] != 0.0 {
                if !active[j] {
                    active[j] = true;
                    entered_active = true;
                }
            } else if !was_zero {
                active[j] = false;
            }
        }

        if full_sweep {
            if max_diff <= tol {
                break;
            }
            full_sweep = false;
        } else if max_diff <= tol && !entered_active {
            // Verify full KKT scan before declaring convergence.
            full_sweep = true;
        }
    }

    (beta, iters)
}

fn solve_inner(
    gram: &GramSystem,
    alpha: f64,
    params: &LinearTrainParams,
    warm_start: Option<&[f64]>,
) -> Result<(Vec<f64>, f64, usize), CombineError> {
    let non_negative = params.resolved_non_negative();
    let (beta, iters) = if params.l1_ratio == 0.0 && !non_negative {
        (solve_cholesky(gram, alpha)?, 1)
    } else {
        solve_coordinate_descent(
            gram,
            alpha,
            params.l1_ratio,
            non_negative,
            params.max_iter,
            params.tol,
            warm_start,
        )
    };
    let intercept = if params.fit_intercept {
        let dot: f64 = gram.x_bar.iter().zip(&beta).map(|(x, b)| x * b).sum();
        gram.y_bar - dot
    } else {
        0.0
    };
    Ok((beta, intercept, iters))
}

fn median_sorted(sorted: &[f64]) -> f64 {
    let n = sorted.len();
    if n == 0 {
        return 0.0;
    }
    let mid = n / 2;
    if n % 2 == 1 {
        sorted[mid]
    } else {
        (sorted[mid - 1] + sorted[mid]) * 0.5
    }
}

fn huber_effective_delta(train: &PreparedTrain, mult: f64) -> f64 {
    let mut sorted = train.y.clone();
    sorted.sort_unstable_by(f64::total_cmp);
    let med = median_sorted(&sorted);
    let mut devs: Vec<f64> = sorted.iter().map(|&v| (v - med).abs()).collect();
    devs.sort_unstable_by(f64::total_cmp);
    let mad = median_sorted(&devs);
    let mut scale = 1.4826 * mad;
    if !scale.is_finite() || scale <= EPS {
        let mean: f64 = train.a.iter().zip(&train.y).map(|(a, y)| a * y).sum();
        let var: f64 = train
            .a
            .iter()
            .zip(&train.y)
            .map(|(a, y)| {
                let d = y - mean;
                a * d * d
            })
            .sum();
        scale = var.max(0.0).sqrt();
    }
    if !scale.is_finite() || scale <= EPS {
        scale = 1.0;
    }
    mult * scale
}

fn solve_huber_mm_irls(
    train: &PreparedTrain,
    base_gram: &GramSystem,
    alpha: f64,
    delta_eff: f64,
    params: &LinearTrainParams,
    warm_start: Option<(&[f64], f64)>,
) -> Result<(Vec<f64>, f64, usize), CombineError> {
    let p = train.active_cols.len();
    if p == 0 {
        let b = if params.fit_intercept {
            base_gram.y_bar
        } else {
            0.0
        };
        return Ok((Vec::new(), b, 1));
    }

    let (mut beta, mut intercept, mut total_iters) = match warm_start {
        Some((b_init, c_init)) if b_init.len() == p => (b_init.to_vec(), c_init, 0usize),
        _ => solve_inner(base_gram, alpha, params, None)?,
    };

    let max_outer = params.max_iter.clamp(1, HUBER_MAX_OUTER_ITER);
    let mut m = vec![0.0; train.n_rows];

    for _ in 0..max_outer {
        // Compute Huber MM weights u_i = min(1, delta_eff / |r_i|).
        // CRITICAL: Never renormalize m_i = a_i * u_i to sum to 1, otherwise
        // the effective penalty alpha drifts by 1 / sum(m_i).
        for i in 0..train.n_rows {
            let row = &train.z[i * p..(i + 1) * p];
            let pred = intercept + row.iter().zip(&beta).map(|(x, b)| x * b).sum::<f64>();
            let abs_r = (train.y[i] - pred).abs();
            let u = if abs_r <= delta_eff || abs_r == 0.0 {
                1.0
            } else {
                delta_eff / abs_r
            };
            m[i] = train.a[i] * u;
        }
        let gram = build_gram(train, &m, params.fit_intercept);
        let (next_beta, next_intercept, inner_iters) =
            solve_inner(&gram, alpha, params, Some(&beta))?;
        total_iters += inner_iters;

        let mut max_diff = (next_intercept - intercept).abs();
        for (nb, ob) in next_beta.iter().zip(&beta) {
            let d = (nb - ob).abs();
            if d > max_diff {
                max_diff = d;
            }
        }
        beta = next_beta;
        intercept = next_intercept;
        if max_diff <= params.tol {
            break;
        }
    }

    Ok((beta, intercept, total_iters.max(1)))
}

fn expand_model(
    train: &PreparedTrain,
    beta: &[f64],
    intercept: f64,
    selected_alpha: f64,
    min_valid_feature_ratio: f64,
) -> (LinearFoldModel, usize) {
    let mut weights = vec![0.0; train.n_features];
    let mut active_features = 0usize;
    for (c, col) in train.active_cols.iter().enumerate() {
        let w = beta[c];
        weights[col.orig_col] = w;
        if w.abs() > ZERO_WEIGHT_EPS {
            active_features += 1;
        }
    }
    let model = LinearFoldModel {
        intercept,
        weights,
        feature_means: train.feature_means.clone(),
        feature_scales: train.feature_scales.clone(),
        selected_alpha,
        min_valid_feature_ratio,
        missing_policy: MissingLegPolicy::ZeroFill,
    };
    (model, active_features)
}

pub fn predict_linear_row(model: &LinearFoldModel, features: &[f32]) -> f64 {
    let f = model.weights.len();
    if features.len() != f {
        return f64::NAN;
    }
    let mut active_cols = 0usize;
    let mut valid_cols = 0usize;
    match model.missing_policy {
        MissingLegPolicy::ZeroFill => {
            // Preserve exact left-to-right accumulation starting from `model.intercept`
            // so legacy V3 linear models remain 0-ULP bit-exact.
            let mut score = model.intercept;
            for j in 0..f {
                let scale = model.feature_scales[j];
                if scale <= 0.0 {
                    continue;
                }
                active_cols += 1;
                let raw = f64::from(features[j]);
                if raw.is_finite() {
                    valid_cols += 1;
                    score += (raw - model.feature_means[j]) / scale * model.weights[j];
                }
            }
            if active_cols == 0 || valid_cols == 0 {
                return f64::NAN;
            }
            if (valid_cols as f64 / active_cols as f64) < model.min_valid_feature_ratio {
                return f64::NAN;
            }
            score
        }
        MissingLegPolicy::Renormalize => {
            let mut weighted_sum = 0.0_f64;
            let mut valid_weight_sum = 0.0_f64;
            for j in 0..f {
                let scale = model.feature_scales[j];
                if scale <= 0.0 {
                    continue;
                }
                active_cols += 1;
                let raw = f64::from(features[j]);
                if raw.is_finite() {
                    valid_cols += 1;
                    let w = model.weights[j];
                    weighted_sum += (raw - model.feature_means[j]) / scale * w;
                    valid_weight_sum += w.abs();
                }
            }
            if active_cols == 0 || valid_cols == 0 {
                return f64::NAN;
            }
            if (valid_cols as f64 / active_cols as f64) < model.min_valid_feature_ratio {
                return f64::NAN;
            }
            if valid_weight_sum <= 0.0 || !valid_weight_sum.is_finite() {
                return f64::NAN;
            }
            model.intercept + weighted_sum / valid_weight_sum
        }
    }
}

pub fn predict_linear_row_f64(model: &LinearFoldModel, features: &[f64]) -> f64 {
    let f = model.weights.len();
    if features.len() != f {
        return f64::NAN;
    }
    let mut active_cols = 0usize;
    let mut valid_cols = 0usize;
    match model.missing_policy {
        MissingLegPolicy::ZeroFill => {
            let mut score = model.intercept;
            for j in 0..f {
                let scale = model.feature_scales[j];
                if scale <= 0.0 {
                    continue;
                }
                active_cols += 1;
                let raw = features[j];
                if raw.is_finite() {
                    valid_cols += 1;
                    score += (raw - model.feature_means[j]) / scale * model.weights[j];
                }
            }
            if active_cols == 0 || valid_cols == 0 {
                return f64::NAN;
            }
            if (valid_cols as f64 / active_cols as f64) < model.min_valid_feature_ratio {
                return f64::NAN;
            }
            score
        }
        MissingLegPolicy::Renormalize => {
            let mut weighted_sum = 0.0_f64;
            let mut valid_weight_sum = 0.0_f64;
            for j in 0..f {
                let scale = model.feature_scales[j];
                if scale <= 0.0 {
                    continue;
                }
                active_cols += 1;
                let raw = features[j];
                if raw.is_finite() {
                    valid_cols += 1;
                    let w = model.weights[j];
                    weighted_sum += (raw - model.feature_means[j]) / scale * w;
                    valid_weight_sum += w.abs();
                }
            }
            if active_cols == 0 || valid_cols == 0 {
                return f64::NAN;
            }
            if (valid_cols as f64 / active_cols as f64) < model.min_valid_feature_ratio {
                return f64::NAN;
            }
            if valid_weight_sum <= 0.0 || !valid_weight_sum.is_finite() {
                return f64::NAN;
            }
            model.intercept + weighted_sum / valid_weight_sum
        }
    }
}

pub fn predict_linear_matrix(
    model: &LinearFoldModel,
    matrix: &[f32],
    rows: usize,
    cols: usize,
) -> Vec<f64> {
    let mut out = Vec::with_capacity(rows);
    for r in 0..rows {
        let row = &matrix[r * cols..(r + 1) * cols];
        out.push(predict_linear_row(model, row));
    }
    out
}

fn rank_and_stats(
    values: &[f64],
    sorter: &mut RankSorter,
    order: &mut Vec<usize>,
    ranks: &mut Vec<f64>,
) -> Option<(f64, f64)> {
    let n = values.len();
    if n < 2 {
        return None;
    }
    ranks.clear();
    ranks.resize(n, 0.0);
    stats::rank_values_with_sorter(sorter, values, order, |pos, r| ranks[pos] = r);
    let mean = ranks.iter().sum::<f64>() / n as f64;
    let var = ranks
        .iter()
        .map(|&r| {
            let d = r - mean;
            d * d
        })
        .sum::<f64>();
    (var > EPS && var.is_finite()).then_some((mean, var))
}

fn pearson_on_ranks(
    rank_a: &[f64],
    mean_a: f64,
    var_a: f64,
    rank_b: &[f64],
    mean_b: f64,
    var_b: f64,
) -> Option<f64> {
    let num: f64 = rank_a
        .iter()
        .zip(rank_b)
        .map(|(&a, &b)| (a - mean_a) * (b - mean_b))
        .sum();
    let denom = (var_a * var_b).sqrt();
    if denom <= EPS || !denom.is_finite() {
        return None;
    }
    let corr = num / denom;
    corr.is_finite().then_some(corr)
}

fn spearman_corr(
    preds: &[f64],
    labels: &[f64],
    sorter: &mut RankSorter,
    order_a: &mut Vec<usize>,
    order_b: &mut Vec<usize>,
    rank_a: &mut Vec<f64>,
    rank_b: &mut Vec<f64>,
) -> Option<f64> {
    let n = preds.len();
    if n < 2 || labels.len() != n {
        return None;
    }
    let (mean_a, var_a) = rank_and_stats(preds, sorter, order_a, rank_a)?;
    let (mean_b, var_b) = rank_and_stats(labels, sorter, order_b, rank_b)?;
    pearson_on_ranks(rank_a, mean_a, var_a, rank_b, mean_b, var_b)
}

fn eval_valid_loss(
    model: &LinearFoldModel,
    valid: &LinearDataset<'_>,
    n_features: usize,
    loss_kind: LinearLoss,
    delta_eff: f64,
) -> Option<f64> {
    let n = valid.y.len();
    if n == 0 {
        return None;
    }
    let mut sum_w = 0.0;
    let mut sum_l = 0.0;
    for i in 0..n {
        let y = f64::from(valid.y[i]);
        if !y.is_finite() {
            continue;
        }
        let row = &valid.x[i * n_features..(i + 1) * n_features];
        let pred = predict_linear_row(model, row);
        if !pred.is_finite() {
            continue;
        }
        let w = valid
            .base_weights
            .map_or(1.0, |bw| f64::from(bw[i]).max(0.0));
        if w <= 0.0 {
            continue;
        }
        let r = y - pred;
        let l = match loss_kind {
            LinearLoss::Squared => 0.5 * r * r,
            LinearLoss::Huber => {
                let ar = r.abs();
                if ar <= delta_eff {
                    0.5 * r * r
                } else {
                    delta_eff * (ar - 0.5 * delta_eff)
                }
            }
        };
        sum_w += w;
        sum_l += w * l;
    }
    (sum_w > 0.0).then_some(sum_l / sum_w)
}

fn eval_valid_rank_ic(
    model: &LinearFoldModel,
    valid: &LinearDataset<'_>,
    n_features: usize,
) -> Option<f64> {
    let n = valid.y.len();
    if n < 2 {
        return None;
    }
    let mut sorter = RankSorter::default();
    let mut order_a = Vec::new();
    let mut order_b = Vec::new();
    let mut rank_a = Vec::new();
    let mut rank_b = Vec::new();
    let mut preds_buf = Vec::new();
    let mut labels_buf = Vec::new();

    if let Some(day_counts) = valid.day_counts {
        let mut offset = 0usize;
        let mut sum_ic = 0.0;
        let mut valid_days = 0usize;
        for &count in day_counts {
            if count < 2 {
                offset += count;
                continue;
            }
            preds_buf.clear();
            labels_buf.clear();
            for i in offset..offset + count {
                let y = f64::from(valid.y[i]);
                if !y.is_finite() {
                    continue;
                }
                let pred =
                    predict_linear_row(model, &valid.x[i * n_features..(i + 1) * n_features]);
                if pred.is_finite() {
                    preds_buf.push(pred);
                    labels_buf.push(y);
                }
            }
            offset += count;
            if let Some(ic) = spearman_corr(
                &preds_buf,
                &labels_buf,
                &mut sorter,
                &mut order_a,
                &mut order_b,
                &mut rank_a,
                &mut rank_b,
            ) {
                sum_ic += ic;
                valid_days += 1;
            }
        }
        (valid_days > 0).then_some(sum_ic / valid_days as f64)
    } else {
        preds_buf.clear();
        labels_buf.clear();
        for i in 0..n {
            let y = f64::from(valid.y[i]);
            if !y.is_finite() {
                continue;
            }
            let pred = predict_linear_row(model, &valid.x[i * n_features..(i + 1) * n_features]);
            if pred.is_finite() {
                preds_buf.push(pred);
                labels_buf.push(y);
            }
        }
        spearman_corr(
            &preds_buf,
            &labels_buf,
            &mut sorter,
            &mut order_a,
            &mut order_b,
            &mut rank_a,
            &mut rank_b,
        )
    }
}

fn make_equal_weight_model(n_features: usize, min_valid_feature_ratio: f64) -> LinearFitResult {
    let w = 1.0 / n_features as f64;
    let model = LinearFoldModel {
        intercept: 0.0,
        weights: vec![w; n_features],
        feature_means: vec![0.0; n_features],
        feature_scales: vec![1.0; n_features],
        selected_alpha: 0.0,
        min_valid_feature_ratio,
        missing_policy: MissingLegPolicy::ZeroFill,
    };
    LinearFitResult {
        model,
        iterations_run: 1,
        best_valid_metric: None,
        active_features: n_features,
    }
}

pub(crate) fn make_fixed_weight_model(
    weights: Vec<f64>,
    min_valid_feature_ratio: f64,
    missing_policy: MissingLegPolicy,
) -> Result<LinearFitResult, CombineError> {
    let n_features = weights.len();
    if n_features < 2 {
        return Err(CombineError::InvalidConfig(
            "fixed_weights requires at least 2 input features".into(),
        ));
    }
    let sum: f64 = weights.iter().sum();
    if !sum.is_finite() || sum <= 0.0 || weights.iter().any(|&w| !w.is_finite() || w <= 0.0) {
        return Err(CombineError::InvalidConfig(
            "fixed_weights requires finite positive weights".into(),
        ));
    }
    let normalized: Vec<f64> = weights.into_iter().map(|w| w / sum).collect();
    let model = LinearFoldModel {
        intercept: 0.0,
        weights: normalized,
        feature_means: vec![0.0; n_features],
        feature_scales: vec![1.0; n_features],
        selected_alpha: 0.0,
        min_valid_feature_ratio,
        missing_policy,
    };
    Ok(LinearFitResult {
        model,
        iterations_run: 1,
        best_valid_metric: None,
        active_features: n_features,
    })
}

fn fit_ic_ir_linear(
    train_data: &LinearDataset<'_>,
    valid_data: Option<&LinearDataset<'_>>,
    n_features: usize,
    params: &LinearTrainParams,
    stopped: &(impl Fn() -> bool + Sync + ?Sized),
) -> Result<LinearFitResult, CombineError> {
    if stopped() {
        return Err(CombineError::Cancelled);
    }
    if n_features < 2 {
        return Err(CombineError::InvalidConfig(
            "ic_ir_linear requires at least 2 input features".into(),
        ));
    }
    let n_rows = train_data.y.len();
    if n_rows == 0 || train_data.x.len() != n_rows * n_features {
        return Err(CombineError::Data(
            "ic_ir_linear training matrix shape mismatch or empty".into(),
        ));
    }
    let day_counts = train_data
        .day_counts
        .ok_or_else(|| CombineError::Data("ic_ir_linear requires per-day sample counts".into()))?;
    if day_counts.iter().sum::<usize>() != n_rows {
        return Err(CombineError::Data(
            "ic_ir_linear day_counts sum mismatch".into(),
        ));
    }

    let num_days = day_counts.len();
    let mut daily_ics: Vec<Vec<(usize, f64)>> = vec![Vec::new(); n_features];
    let mut sorter = RankSorter::default();
    let mut order_a = Vec::new();
    let mut order_b = Vec::new();
    let mut rank_a = Vec::new();
    let mut rank_b = Vec::new();
    let mut x_day = Vec::new();
    let mut y_day = Vec::new();
    let mut x_pair = Vec::new();
    let mut y_pair = Vec::new();
    let mut finite_y_rows = Vec::new();

    let mut offset = 0usize;
    for (day_idx, &count) in day_counts.iter().enumerate() {
        if count < 2 {
            offset += count;
            continue;
        }
        if stopped() {
            return Err(CombineError::Cancelled);
        }
        y_day.clear();
        finite_y_rows.clear();
        let mut all_y_finite = true;
        for r in 0..count {
            let yv = f64::from(train_data.y[offset + r]);
            if yv.is_finite() {
                y_day.push(yv);
                finite_y_rows.push(r);
            } else {
                all_y_finite = false;
            }
        }
        // Precompute y ranks once per day outside the feature loop.
        let Some((y_mean, y_var)) = rank_and_stats(&y_day, &mut sorter, &mut order_b, &mut rank_b)
        else {
            offset += count;
            continue;
        };
        for (j, slot) in daily_ics.iter_mut().enumerate() {
            x_day.clear();
            x_day.reserve(y_day.len());
            let mut all_x_finite = true;
            if all_y_finite {
                for r in 0..count {
                    let raw = f64::from(train_data.x[(offset + r) * n_features + j]);
                    all_x_finite &= raw.is_finite();
                    x_day.push(raw);
                }
            } else {
                for &r in &finite_y_rows {
                    let raw = f64::from(train_data.x[(offset + r) * n_features + j]);
                    all_x_finite &= raw.is_finite();
                    x_day.push(raw);
                }
            }
            let ic = if all_x_finite {
                rank_and_stats(&x_day, &mut sorter, &mut order_a, &mut rank_a).and_then(
                    |(x_mean, x_var)| {
                        pearson_on_ranks(&rank_a, x_mean, x_var, &rank_b, y_mean, y_var)
                    },
                )
            } else {
                x_pair.clear();
                y_pair.clear();
                for (&xv, &yv) in x_day.iter().zip(y_day.iter()) {
                    if xv.is_finite() {
                        x_pair.push(xv);
                        y_pair.push(yv);
                    }
                }
                spearman_corr(
                    &x_pair,
                    &y_pair,
                    &mut sorter,
                    &mut order_a,
                    &mut order_b,
                    &mut rank_a,
                    &mut rank_b,
                )
            };
            if let Some(ic) = ic
                && ic.is_finite()
            {
                slot.push((day_idx, ic));
            }
        }
        offset += count;
    }

    let non_negative = params.resolved_non_negative();
    let mut raw_scores = vec![0.0_f64; n_features];
    for (j, series) in daily_ics.iter().enumerate() {
        if series.len() < 2 {
            continue;
        }
        let icir = if let Some(h) = params.time_decay_halflife {
            let mut sum_w = 0.0;
            let mut sum_w2 = 0.0;
            let mut sum_wx = 0.0;
            for &(day_idx, ic) in series {
                let lag = (num_days - 1 - day_idx) as f64;
                let w = 2.0_f64.powf(-lag / h);
                sum_w += w;
                sum_w2 += w * w;
                sum_wx += w * ic;
            }
            if sum_w <= EPS {
                0.0
            } else {
                let mean = sum_wx / sum_w;
                let denom_eff = sum_w - sum_w2 / sum_w;
                if denom_eff <= EPS {
                    0.0
                } else {
                    let mut var_num = 0.0;
                    for &(day_idx, ic) in series {
                        let lag = (num_days - 1 - day_idx) as f64;
                        let w = 2.0_f64.powf(-lag / h);
                        let d = ic - mean;
                        var_num += w * d * d;
                    }
                    let std = (var_num / denom_eff).sqrt();
                    if std <= EPS || !std.is_finite() {
                        0.0
                    } else {
                        mean / std
                    }
                }
            }
        } else {
            let m = series.len() as f64;
            let mean = series.iter().map(|&(_, ic)| ic).sum::<f64>() / m;
            let var = series
                .iter()
                .map(|&(_, ic)| {
                    let d = ic - mean;
                    d * d
                })
                .sum::<f64>()
                / (m - 1.0);
            let std = var.sqrt();
            if std <= EPS || !std.is_finite() {
                0.0
            } else {
                mean / std
            }
        };
        if icir.is_finite() {
            raw_scores[j] = if non_negative { icir.max(0.0) } else { icir };
        }
    }

    let l1: f64 = raw_scores.iter().map(|v| v.abs()).sum();
    let eq = 1.0 / n_features as f64;
    let shrinkage = params.resolved_shrinkage();
    let mut weights = Vec::with_capacity(n_features);
    for &r in &raw_scores {
        let w_icir = if l1 <= EPS { eq } else { r / l1 };
        weights.push((1.0 - shrinkage) * w_icir + shrinkage * eq);
    }
    let active_features = weights.iter().filter(|w| w.abs() > ZERO_WEIGHT_EPS).count();
    let model = LinearFoldModel {
        intercept: 0.0,
        weights,
        feature_means: vec![0.0; n_features],
        feature_scales: vec![1.0; n_features],
        selected_alpha: 0.0,
        min_valid_feature_ratio: params.min_valid_feature_ratio,
        missing_policy: MissingLegPolicy::ZeroFill,
    };
    let best_valid_metric = valid_data
        .and_then(|valid| eval_valid_rank_ic(&model, valid, n_features))
        .map(|ic| -ic);
    Ok(LinearFitResult {
        model,
        iterations_run: 1,
        best_valid_metric,
        active_features,
    })
}

pub(crate) fn fit_linear_fold(
    train_data: &LinearDataset<'_>,
    valid_data: Option<&LinearDataset<'_>>,
    n_features: usize,
    params: &LinearTrainParams,
    stopped: &(impl Fn() -> bool + Sync + ?Sized),
) -> Result<LinearFitResult, CombineError> {
    fit_linear_fold_with_weights(train_data, valid_data, n_features, params, None, stopped)
}

pub(crate) fn fit_linear_fold_with_weights(
    train_data: &LinearDataset<'_>,
    valid_data: Option<&LinearDataset<'_>>,
    n_features: usize,
    params: &LinearTrainParams,
    fixed_weights: Option<&[f64]>,
    stopped: &(impl Fn() -> bool + Sync + ?Sized),
) -> Result<LinearFitResult, CombineError> {
    if stopped() {
        return Err(CombineError::Cancelled);
    }
    match params.method {
        LinearMethod::EqualRank | LinearMethod::WinsorZscore => {
            if n_features < 2 {
                return Err(CombineError::InvalidConfig(
                    "linear combine requires at least 2 input features".into(),
                ));
            }
            return Ok(make_equal_weight_model(
                n_features,
                params.min_valid_feature_ratio,
            ));
        }
        LinearMethod::FixedWeights => {
            let weights = fixed_weights.ok_or_else(|| {
                CombineError::InvalidConfig("fixed_weights requires resolved leg weights".into())
            })?;
            if weights.len() != n_features {
                return Err(CombineError::InvalidConfig(format!(
                    "fixed_weights length ({}) must equal feature count ({n_features})",
                    weights.len()
                )));
            }
            return make_fixed_weight_model(
                weights.to_vec(),
                params.min_valid_feature_ratio,
                params.missing_policy,
            );
        }
        LinearMethod::IcIrLinear => {
            return fit_ic_ir_linear(train_data, valid_data, n_features, params, stopped);
        }
        LinearMethod::Regularized => {}
    }
    let train = prepare_train(train_data, n_features, params)?;
    let base_gram = build_gram(&train, &train.a, params.fit_intercept);
    let delta_eff = if params.loss == LinearLoss::Huber {
        huber_effective_delta(&train, params.resolved_huber_delta())
    } else {
        1.0
    };

    let grid = params.resolved_alpha_grid(); // sorted descending (strongest -> weakest)
    let mut warm_beta: Option<Vec<f64>> = None;
    let mut warm_intercept: f64 = base_gram.y_bar;
    let mut total_iters = 0usize;

    let mut best_model: Option<LinearFoldModel> = None;
    let mut best_active = 0usize;
    let mut best_valid_metric: Option<f64> = None;
    let mut best_score = f64::NEG_INFINITY;
    let mut fallback_model: Option<(LinearFoldModel, usize)> = None;

    for &alpha in &grid {
        if stopped() {
            return Err(CombineError::Cancelled);
        }
        let (beta, intercept, iters) = match params.loss {
            LinearLoss::Squared => solve_inner(&base_gram, alpha, params, warm_beta.as_deref())?,
            LinearLoss::Huber => solve_huber_mm_irls(
                &train,
                &base_gram,
                alpha,
                delta_eff,
                params,
                warm_beta.as_deref().map(|b| (b, warm_intercept)),
            )?,
        };
        total_iters += iters;
        warm_beta = Some(beta.clone());
        warm_intercept = intercept;

        let (model, active_features) = expand_model(
            &train,
            &beta,
            intercept,
            alpha,
            params.min_valid_feature_ratio,
        );
        if fallback_model.is_none() {
            fallback_model = Some((model.clone(), active_features));
        }

        if let Some(valid) = valid_data {
            let (score, metric_value) = match params.valid_metric {
                LinearValidMetric::RankIc => {
                    if active_features == 0 {
                        (f64::NEG_INFINITY, None)
                    } else {
                        let ic = eval_valid_rank_ic(&model, valid, n_features);
                        match ic {
                            Some(v) => (v, Some(-v)),
                            None => (f64::NEG_INFINITY, None),
                        }
                    }
                }
                LinearValidMetric::Loss => {
                    let loss = eval_valid_loss(&model, valid, n_features, params.loss, delta_eff);
                    match loss {
                        Some(v) => (-v, Some(v)),
                        None => (f64::NEG_INFINITY, None),
                    }
                }
            };
            // Descending alpha loop + strict `>` breaks ties toward larger alpha.
            if grid.len() == 1 || best_model.is_none() || score > best_score {
                best_score = score;
                best_valid_metric = metric_value;
                best_model = Some(model);
                best_active = active_features;
            }
        } else {
            best_model = Some(model);
            best_active = active_features;
            break;
        }
    }

    let (model, active_features) = match best_model {
        Some(m) => (m, best_active),
        None => fallback_model.expect("alpha_grid is non-empty"),
    };

    Ok(LinearFitResult {
        model,
        iterations_run: total_iters.max(1),
        best_valid_metric,
        active_features,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn huber_subgradient(
        x: &[f64],
        y: &[f64],
        a: &[f64],
        beta: &[f64],
        intercept: f64,
        delta: f64,
        alpha: f64,
    ) -> (f64, Vec<f64>) {
        let n = y.len();
        let p = beta.len();
        let mut grad_b = 0.0;
        let mut grad_w = vec![0.0; p];
        for i in 0..n {
            let row = &x[i * p..(i + 1) * p];
            let r = y[i] - (intercept + row.iter().zip(beta).map(|(u, w)| u * w).sum::<f64>());
            let psi = if r.abs() <= delta {
                -r
            } else {
                -delta * r.signum()
            };
            let w_psi = a[i] * psi;
            grad_b += w_psi;
            for j in 0..p {
                grad_w[j] += w_psi * row[j];
            }
        }
        for j in 0..p {
            grad_w[j] += alpha * beta[j];
        }
        (grad_b, grad_w)
    }

    #[test]
    fn ridge_matches_exact_normal_equations() {
        // y = 2.0 + 3.0 * x0 - 1.5 * x1
        let x: Vec<f32> = vec![1.0, 2.0, 2.0, 1.0, 3.0, 4.0, 4.0, 2.0, 5.0, 5.0, 6.0, 3.0];
        let y: Vec<f32> = (0..6)
            .map(|i| 2.0 + 3.0 * x[i * 2] - 1.5 * x[i * 2 + 1])
            .collect();
        let data = LinearDataset {
            x: &x,
            y: &y,
            base_weights: None,
            day_counts: None,
        };
        let params = LinearTrainParams {
            loss: LinearLoss::Squared,
            alpha: 1e-10,
            l1_ratio: 0.0,
            standardize_features: false,
            fit_intercept: true,
            ..Default::default()
        };
        let res = fit_linear_fold(&data, None, 2, &params, &|| false).unwrap();
        let uncentered_intercept = predict_linear_row(&res.model, &[0.0, 0.0]);
        assert!(
            (uncentered_intercept - 2.0).abs() < 1e-5,
            "got {uncentered_intercept}"
        );
        assert!((res.model.weights[0] - 3.0).abs() < 1e-5);
        assert!((res.model.weights[1] + 1.5).abs() < 1e-5);
        assert_eq!(res.active_features, 2);
    }

    #[test]
    fn elastic_net_sparsifies_irrelevant_feature_and_respects_non_negative() {
        let mut x = Vec::new();
        let mut y = Vec::new();
        for i in 0..80 {
            let t = i as f64;
            let x0 = (t * 0.17).sin();
            let x1 = (t * 0.31).cos();
            let x2 = (t * 0.73).sin() * 0.5;
            x.extend_from_slice(&[x0 as f32, x1 as f32, x2 as f32]);
            y.push((1.8 * x0 - 0.9 * x1 + 0.5) as f32);
        }
        let data = LinearDataset {
            x: &x,
            y: &y,
            base_weights: None,
            day_counts: None,
        };
        let params = LinearTrainParams {
            loss: LinearLoss::Squared,
            alpha: 0.2,
            l1_ratio: 1.0,
            standardize_features: true,
            fit_intercept: true,
            ..Default::default()
        };
        let res = fit_linear_fold(&data, None, 3, &params, &|| false).unwrap();
        assert!(res.model.weights[0] > 0.5);
        assert!(res.model.weights[1] < -0.1);
        assert!(res.model.weights[2].abs() < 0.05);

        let nn_params = LinearTrainParams {
            non_negative: Some(true),
            l1_ratio: 0.0,
            alpha: 0.05,
            ..params
        };
        let nn_res = fit_linear_fold(&data, None, 3, &nn_params, &|| false).unwrap();
        for &w in &nn_res.model.weights {
            assert!(w >= 0.0, "expected nonnegative weight, got {w}");
        }
    }

    #[test]
    fn huber_mm_irls_satisfies_unrenormalized_kkt_with_outliers() {
        let mut x = Vec::new();
        let mut y = Vec::new();
        for i in 0..40 {
            let f0 = ((i as f64) * 0.37).sin();
            let f1 = ((i as f64) * 0.61).cos();
            let f2 = ((i as f64) * 1.13).sin();
            x.extend_from_slice(&[f0 as f32, f1 as f32, f2 as f32]);
            let mut yi = 0.5 + 1.2 * f0 - 0.7 * f1 + 0.3 * f2;
            if i % 5 == 0 {
                // Heavy outliers forcing u_i << 1 so sum(a_i * u_i) << 1.
                yi += if i % 10 == 0 { 25.0 } else { -20.0 };
            }
            y.push(yi as f32);
        }
        let data = LinearDataset {
            x: &x,
            y: &y,
            base_weights: None,
            day_counts: None,
        };
        let params = LinearTrainParams {
            loss: LinearLoss::Huber,
            huber_delta: Some(1.0),
            alpha: 0.3,
            l1_ratio: 0.0,
            standardize_features: true,
            fit_intercept: true,
            tol: 1e-9,
            max_iter: 1000,
            ..Default::default()
        };
        let train = prepare_train(&data, 3, &params).unwrap();
        let delta_eff = huber_effective_delta(&train, 1.0);
        let res = fit_linear_fold(&data, None, 3, &params, &|| false).unwrap();

        let (grad_b, grad_w) = huber_subgradient(
            &train.z,
            &train.y,
            &train.a,
            &res.model.weights,
            res.model.intercept,
            delta_eff,
            0.3,
        );
        assert!(
            grad_b.abs() < 1e-5,
            "Huber KKT intercept residual too large: {grad_b}"
        );
        for (j, g) in grad_w.iter().enumerate() {
            assert!(
                g.abs() < 1e-5,
                "Huber KKT weight[{j}] residual too large: {g}"
            );
        }
    }

    #[test]
    fn handles_zero_variance_missing_values_and_min_valid_feature_ratio() {
        let x: Vec<f32> = vec![
            1.0,
            5.0,
            f32::NAN,
            2.0,
            5.0,
            0.0,
            3.0,
            5.0,
            1.0,
            4.0,
            5.0,
            2.0,
            5.0,
            5.0,
            f32::NAN,
            6.0,
            5.0,
            4.0,
        ];
        let y: Vec<f32> = vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0];
        let data = LinearDataset {
            x: &x,
            y: &y,
            base_weights: None,
            day_counts: None,
        };
        let params = LinearTrainParams {
            alpha: 0.01,
            min_valid_feature_ratio: 0.6,
            ..Default::default()
        };
        let res = fit_linear_fold(&data, None, 3, &params, &|| false).unwrap();
        // Column 1 is constant -> inactive (scale=0, weight=0).
        assert_eq!(res.model.feature_scales[1], 0.0);
        assert_eq!(res.model.weights[1], 0.0);
        // Active cols are {0, 2} => count 2.
        // Only 1 valid active col -> 0.5 < 0.6 => NaN.
        assert!(predict_linear_row(&res.model, &[3.0, 5.0, f32::NAN]).is_nan());
        // All NaN -> NaN.
        assert!(predict_linear_row(&res.model, &[f32::NAN, f32::NAN, f32::NAN]).is_nan());
        // Both active cols finite -> finite prediction.
        assert!(predict_linear_row(&res.model, &[3.0, 5.0, 1.0]).is_finite());
    }

    #[test]
    fn alpha_grid_breaks_all_zero_tie_to_largest_alpha() {
        let x: Vec<f32> = vec![1.0, 0.0, 2.0, 1.0, 3.0, 0.0, 4.0, 1.0];
        let y: Vec<f32> = vec![0.1, 0.2, 0.3, 0.4];
        let train = LinearDataset {
            x: &x,
            y: &y,
            base_weights: None,
            day_counts: Some(&[2, 2]),
        };
        let valid = LinearDataset {
            x: &x,
            y: &y,
            base_weights: None,
            day_counts: Some(&[2, 2]),
        };
        // Very high L1 alpha forces all weights to zero for every candidate.
        let params = LinearTrainParams {
            loss: LinearLoss::Squared,
            alpha: 1.0,
            alpha_grid: Some(vec![100.0, 1000.0, 500.0]),
            valid_metric: LinearValidMetric::RankIc,
            l1_ratio: 1.0,
            ..Default::default()
        };
        let res = fit_linear_fold(&train, Some(&valid), 2, &params, &|| false).unwrap();
        assert_eq!(res.active_features, 0);
        assert_eq!(res.model.selected_alpha, 1000.0);
        assert!(res.best_valid_metric.is_none());
    }

    #[test]
    fn time_decay_favors_recent_regime() {
        // First day has slope +1, second day has slope -1.
        // With short halflife, recent day dominates => negative weight.
        let x: Vec<f32> = vec![
            -2.0, 0.0, -1.0, 0.0, 1.0, 0.0, 2.0, 0.0, // old day
            -2.0, 0.0, -1.0, 0.0, 1.0, 0.0, 2.0, 0.0, // recent day
        ];
        let y: Vec<f32> = vec![
            -2.0, -1.0, 1.0, 2.0, // old: y = +x0
            2.0, 1.0, -1.0, -2.0, // recent: y = -x0
        ];
        let data = LinearDataset {
            x: &x,
            y: &y,
            base_weights: None,
            day_counts: Some(&[4, 4]),
        };
        let params = LinearTrainParams {
            alpha: 0.01,
            time_decay_halflife: Some(0.2),
            ..Default::default()
        };
        let res = fit_linear_fold(&data, None, 2, &params, &|| false).unwrap();
        assert!(
            res.model.weights[0] < -0.5,
            "expected recent negative slope to dominate, got {}",
            res.model.weights[0]
        );
    }

    #[test]
    fn matches_sklearn_and_scipy_reference_within_1e6() {
        let v: serde_json::Value =
            serde_json::from_str(include_str!("../tests/fixtures/sklearn_linear.json")).unwrap();
        let f = v["f"].as_u64().unwrap() as usize;
        let to_f32 = |arr: &serde_json::Value| -> Vec<f32> {
            arr.as_array()
                .unwrap()
                .iter()
                .map(|x| x.as_f64().unwrap() as f32)
                .collect()
        };
        let to_f64 = |arr: &serde_json::Value| -> Vec<f64> {
            arr.as_array()
                .unwrap()
                .iter()
                .map(|x| x.as_f64().unwrap())
                .collect()
        };
        let x = to_f32(&v["x"]);
        let y = to_f32(&v["y"]);
        let y_out = to_f32(&v["y_out"]);
        let w_raw = to_f32(&v["w_raw"]);
        let assert_close = |name: &str, got: &LinearFoldModel, want: &serde_json::Value| {
            let want_b = want["intercept"].as_f64().unwrap();
            let want_w = to_f64(&want["weights"]);
            let db = (got.intercept - want_b).abs();
            assert!(
                db <= 1e-6,
                "{name} intercept diff {db}: got {} want {want_b}",
                got.intercept,
            );
            for (j, (&g, &w)) in got.weights.iter().zip(&want_w).enumerate() {
                let dw = (g - w).abs();
                assert!(dw <= 1e-6, "{name} weight[{j}] diff {dw}: got {g} want {w}");
            }
        };

        // 1. Weighted Ridge
        let res_r = fit_linear_fold(
            &LinearDataset {
                x: &x,
                y: &y,
                base_weights: Some(&w_raw),
                day_counts: None,
            },
            None,
            f,
            &LinearTrainParams {
                loss: LinearLoss::Squared,
                alpha: v["ridge"]["alpha"].as_f64().unwrap(),
                l1_ratio: 0.0,
                tol: 1e-12,
                ..Default::default()
            },
            &|| false,
        )
        .unwrap();
        assert_close("weighted_ridge", &res_r.model, &v["ridge"]);

        // 2. Uniform ElasticNet
        let res_e = fit_linear_fold(
            &LinearDataset {
                x: &x,
                y: &y,
                base_weights: None,
                day_counts: None,
            },
            None,
            f,
            &LinearTrainParams {
                loss: LinearLoss::Squared,
                alpha: v["enet"]["alpha"].as_f64().unwrap(),
                l1_ratio: v["enet"]["l1_ratio"].as_f64().unwrap(),
                max_iter: 20_000,
                tol: 1e-12,
                ..Default::default()
            },
            &|| false,
        )
        .unwrap();
        assert_close("elastic_net", &res_e.model, &v["enet"]);

        // 3. Non-negative ElasticNet
        let res_nn = fit_linear_fold(
            &LinearDataset {
                x: &x,
                y: &y,
                base_weights: None,
                day_counts: None,
            },
            None,
            f,
            &LinearTrainParams {
                loss: LinearLoss::Squared,
                alpha: v["enet_nn"]["alpha"].as_f64().unwrap(),
                l1_ratio: v["enet_nn"]["l1_ratio"].as_f64().unwrap(),
                non_negative: Some(true),
                max_iter: 20_000,
                tol: 1e-12,
                ..Default::default()
            },
            &|| false,
        )
        .unwrap();
        assert_close("elastic_net_nn", &res_nn.model, &v["enet_nn"]);

        // 4. Weighted Huber-Ridge (unrenormalized MM-IRLS)
        let res_h = fit_linear_fold(
            &LinearDataset {
                x: &x,
                y: &y_out,
                base_weights: Some(&w_raw),
                day_counts: None,
            },
            None,
            f,
            &LinearTrainParams {
                loss: LinearLoss::Huber,
                huber_delta: Some(v["huber_ridge"]["delta_mult"].as_f64().unwrap()),
                alpha: v["huber_ridge"]["alpha"].as_f64().unwrap(),
                l1_ratio: 0.0,
                max_iter: 1000,
                tol: 1e-11,
                ..Default::default()
            },
            &|| false,
        )
        .unwrap();
        assert_close("huber_ridge", &res_h.model, &v["huber_ridge"]);
    }

    #[test]
    fn ic_ir_linear_respects_non_negative_shrinkage_fallback_and_decay() {
        // 6 days, 6 assets/day, 2 features:
        // f0 has positive IC that varies across days (ICIR > 0, std > 0),
        // f1 has negative IC that varies across days (ICIR < 0, std > 0).
        let mut x = Vec::new();
        let mut y = Vec::new();
        let mut day_counts = Vec::new();
        for d in 0..6usize {
            let n = 6usize;
            day_counts.push(n);
            for i in 0..n {
                let rank = i as f32;
                let swapped = if d % 2 == 0 && i == 0 {
                    1.0_f32
                } else if d % 2 == 0 && i == 1 {
                    0.0_f32
                } else {
                    rank
                };
                let f0 = swapped;
                let f1 = -swapped;
                x.extend_from_slice(&[f0, f1]);
                y.push(rank);
            }
        }
        let data = LinearDataset {
            x: &x,
            y: &y,
            base_weights: None,
            day_counts: Some(&day_counts),
        };

        // Default non_negative (None -> true) with shrinkage = 0.0 -> [1.0, 0.0].
        let p_default = LinearTrainParams {
            method: LinearMethod::IcIrLinear,
            non_negative: None,
            shrinkage: Some(0.0),
            ..Default::default()
        };
        let r0 = fit_linear_fold(&data, None, 2, &p_default, &|| false).unwrap();
        assert!(
            (r0.model.weights[0] - 1.0).abs() < 1e-12,
            "got {:?}",
            r0.model.weights
        );
        assert!(r0.model.weights[1].abs() < 1e-12);

        // shrinkage = 0.5 -> 0.5 * [1, 0] + 0.5 * [0.5, 0.5] = [0.75, 0.25].
        let p_half = LinearTrainParams {
            method: LinearMethod::IcIrLinear,
            non_negative: None,
            shrinkage: Some(0.5),
            ..Default::default()
        };
        let r_half = fit_linear_fold(&data, None, 2, &p_half, &|| false).unwrap();
        assert!((r_half.model.weights[0] - 0.75).abs() < 1e-12);
        assert!((r_half.model.weights[1] - 0.25).abs() < 1e-12);

        // shrinkage = 1.0 -> exact equal weight [0.5, 0.5].
        let p_eq = LinearTrainParams {
            method: LinearMethod::IcIrLinear,
            non_negative: None,
            shrinkage: Some(1.0),
            ..Default::default()
        };
        let r_eq = fit_linear_fold(&data, None, 2, &p_eq, &|| false).unwrap();
        assert!((r_eq.model.weights[0] - 0.5).abs() < 1e-12);
        assert!((r_eq.model.weights[1] - 0.5).abs() < 1e-12);

        // non_negative = Some(false) preserves negative weight with L1 norm 1.
        let p_signed = LinearTrainParams {
            method: LinearMethod::IcIrLinear,
            non_negative: Some(false),
            shrinkage: Some(0.0),
            ..Default::default()
        };
        let r_signed = fit_linear_fold(&data, None, 2, &p_signed, &|| false).unwrap();
        assert!(r_signed.model.weights[0] > 0.0);
        assert!(r_signed.model.weights[1] < 0.0);
        let l1: f64 = r_signed.model.weights.iter().map(|w| w.abs()).sum();
        assert!((l1 - 1.0).abs() < 1e-12);

        // All <= 0 ICIR with non_negative = true smoothly falls back to equal weights.
        let neg_y: Vec<f32> = y.iter().map(|v| -v).collect();
        let mut neg_x = Vec::new();
        for d in 0..6usize {
            for i in 0..6usize {
                let rank = i as f32;
                let swapped = if d % 2 == 0 && i == 0 {
                    1.0_f32
                } else if d % 2 == 0 && i == 1 {
                    0.0_f32
                } else {
                    rank
                };
                neg_x.extend_from_slice(&[swapped, swapped]);
            }
        }
        let neg_data = LinearDataset {
            x: &neg_x,
            y: &neg_y,
            base_weights: None,
            day_counts: Some(&day_counts),
        };
        let r_fb = fit_linear_fold(&neg_data, None, 2, &p_default, &|| false).unwrap();
        assert_eq!(r_fb.active_features, 2);
        assert!((r_fb.model.weights[0] - 0.5).abs() < 1e-12);
        assert!((r_fb.model.weights[1] - 0.5).abs() < 1e-12);

        // time_decay_halflife: older days favor f0, recent days favor f1.
        let mut x_flip = Vec::new();
        let mut y_flip = Vec::new();
        let mut counts_flip = Vec::new();
        for d in 0..8usize {
            counts_flip.push(6usize);
            for i in 0..6usize {
                let rank = i as f32;
                let swapped = if d % 2 == 0 && i == 0 {
                    1.0_f32
                } else if d % 2 == 0 && i == 1 {
                    0.0_f32
                } else {
                    rank
                };
                let (f0, f1) = if d < 4 {
                    (swapped, -swapped)
                } else {
                    (-swapped, swapped)
                };
                x_flip.extend_from_slice(&[f0, f1]);
                y_flip.push(rank);
            }
        }
        let flip_data = LinearDataset {
            x: &x_flip,
            y: &y_flip,
            base_weights: None,
            day_counts: Some(&counts_flip),
        };
        let p_decay = LinearTrainParams {
            method: LinearMethod::IcIrLinear,
            non_negative: Some(true),
            shrinkage: Some(0.0),
            time_decay_halflife: Some(1.0),
            ..Default::default()
        };
        let r_decay = fit_linear_fold(&flip_data, None, 2, &p_decay, &|| false).unwrap();
        assert!(
            r_decay.model.weights[1] > 0.9,
            "expected recent f1 to dominate, got {:?}",
            r_decay.model.weights
        );
    }

    #[test]
    fn ic_ir_linear_uses_pairwise_finite_spearman_and_validates_day_counts() {
        let mut x_nan = Vec::new();
        let mut x_zero = Vec::new();
        let mut y = Vec::new();
        let mut day_counts = Vec::new();
        for d in 0..5usize {
            day_counts.push(6usize);
            for i in 0..6usize {
                let rank = i as f32;
                let f0 = if i == 2 {
                    f32::NAN
                } else if d % 2 == 0 && i == 1 {
                    5.0
                } else if d % 2 == 0 && i == 5 {
                    1.0
                } else {
                    rank + (d % 2) as f32 * 0.2
                };
                let f0z = if i == 2 { 0.0 } else { f0 };
                let f1 = if i == 3 {
                    f32::INFINITY
                } else if d % 2 == 1 && i == 0 {
                    -5.0
                } else if d % 2 == 1 && i == 5 {
                    0.0
                } else {
                    -rank - (d % 3) as f32 * 0.2
                };
                let f1z = if i == 3 { 0.0 } else { f1 };
                x_nan.extend_from_slice(&[f0, f1]);
                x_zero.extend_from_slice(&[f0z, f1z]);
                y.push(rank);
            }
        }
        let params = LinearTrainParams {
            method: LinearMethod::IcIrLinear,
            non_negative: Some(false),
            shrinkage: Some(0.2),
            ..Default::default()
        };
        let r_nan = fit_linear_fold(
            &LinearDataset {
                x: &x_nan,
                y: &y,
                base_weights: None,
                day_counts: Some(&day_counts),
            },
            None,
            2,
            &params,
            &|| false,
        )
        .unwrap();
        let r_zero = fit_linear_fold(
            &LinearDataset {
                x: &x_zero,
                y: &y,
                base_weights: None,
                day_counts: Some(&day_counts),
            },
            None,
            2,
            &params,
            &|| false,
        )
        .unwrap();
        // With missing entries on non-monotonic rows, pairwise finite Spearman differs from 0.0-fill ties
        // and preserves perfect +1 / -1 monotonic ordering on the remaining finite observations.
        assert_ne!(
            r_nan.model.weights[0].to_bits(),
            r_zero.model.weights[0].to_bits()
        );
        assert!(r_nan.model.weights[0] > 0.0);
        assert!(r_nan.model.weights[1] < 0.0);

        // Non-finite label rows are excluded before precomputing y ranks.
        let mut x_fy = x_zero.clone();
        let mut y_fy = y.clone();
        y_fy[0] = f32::NAN;
        x_fy[0] = f32::NAN;
        let r_fy = fit_linear_fold(
            &LinearDataset {
                x: &x_fy,
                y: &y_fy,
                base_weights: None,
                day_counts: Some(&day_counts),
            },
            None,
            2,
            &params,
            &|| false,
        )
        .unwrap();
        assert!(r_fy.model.weights[0].is_finite() && r_fy.model.weights[1].is_finite());

        // All-finite fast path with day-varying IC yields positive f0 and negative f1 weights.
        let r_fast = fit_linear_fold(
            &LinearDataset {
                x: &x_zero,
                y: &y,
                base_weights: None,
                day_counts: Some(&day_counts),
            },
            None,
            2,
            &params,
            &|| false,
        )
        .unwrap();
        assert!(r_fast.model.weights[0] > 0.0 && r_fast.model.weights[1] < 0.0);

        // Missing or mismatched day_counts returns CombineError::Data.
        let missing_dc = fit_linear_fold(
            &LinearDataset {
                x: &x_zero,
                y: &y,
                base_weights: None,
                day_counts: None,
            },
            None,
            2,
            &params,
            &|| false,
        );
        assert!(matches!(missing_dc, Err(CombineError::Data(_))));

        let bad_dc = fit_linear_fold(
            &LinearDataset {
                x: &x_zero,
                y: &y,
                base_weights: None,
                day_counts: Some(&[5, 5]),
            },
            None,
            2,
            &params,
            &|| false,
        );
        assert!(matches!(bad_dc, Err(CombineError::Data(_))));

        let cancelled = fit_linear_fold(
            &LinearDataset {
                x: &x_zero,
                y: &y,
                base_weights: None,
                day_counts: Some(&day_counts),
            },
            None,
            2,
            &params,
            &|| true,
        );
        assert!(matches!(cancelled, Err(CombineError::Cancelled)));

        let too_few = fit_linear_fold(
            &LinearDataset {
                x: &x_zero[..y.len()],
                y: &y,
                base_weights: None,
                day_counts: Some(&day_counts),
            },
            None,
            1,
            &params,
            &|| false,
        );
        assert!(matches!(too_few, Err(CombineError::InvalidConfig(_))));

        let empty_x = fit_linear_fold(
            &LinearDataset {
                x: &[],
                y: &[],
                base_weights: None,
                day_counts: Some(&[]),
            },
            None,
            2,
            &params,
            &|| false,
        );
        assert!(matches!(empty_x, Err(CombineError::Data(_))));

        let eq_too_few = fit_linear_fold(
            &LinearDataset {
                x: &[],
                y: &[],
                base_weights: None,
                day_counts: None,
            },
            None,
            1,
            &LinearTrainParams {
                method: LinearMethod::EqualRank,
                ..Default::default()
            },
            &|| false,
        );
        assert!(matches!(eq_too_few, Err(CombineError::InvalidConfig(_))));

        let with_valid = fit_linear_fold(
            &LinearDataset {
                x: &x_zero,
                y: &y,
                base_weights: None,
                day_counts: Some(&day_counts),
            },
            Some(&LinearDataset {
                x: &x_zero,
                y: &y,
                base_weights: None,
                day_counts: Some(&day_counts),
            }),
            2,
            &params,
            &|| false,
        )
        .unwrap();
        assert!(with_valid.best_valid_metric.is_some());
    }
}
