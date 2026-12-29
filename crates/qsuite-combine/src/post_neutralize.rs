#![expect(
    clippy::float_arithmetic,
    reason = "cross-sectional post-neutralization computes statistical moments and OLS residuals in f64"
)]

use qsuite_factor::{
    BuiltinField, ColumnBuffer, MISSING_GROUP, MarketPanel,
    stats::{STAT_EPSILON, apply_standardize, median_in_place, standardize_moments},
};
use qsuite_factor_types::combine::{
    PostNeutralizeConfig, PostNeutralizeControls, PostNeutralizeStyle,
};
use std::collections::HashMap;

const MIN_VALID_SAMPLES: usize = 30;
const MIN_GROUP_SIZE: usize = 3;
const MAD_K: f64 = 5.0;
const VOL_EPSILON: f64 = 1e-12;
const MERGED_GROUP: u16 = MISSING_GROUP;

fn quantile_sorted(sorted: &[f64], p: f64) -> f64 {
    let n = sorted.len();
    debug_assert!(n > 0);
    if n == 1 {
        return sorted[0];
    }
    let pos = p * (n - 1) as f64;
    let lo = pos.floor() as usize;
    let hi = pos.ceil() as usize;
    let frac = pos - lo as f64;
    sorted[lo] + (sorted[hi] - sorted[lo]) * frac
}

fn winsorize_mad_into(values: &[f64], scratch: &mut Vec<f64>, out: &mut Vec<f64>) -> bool {
    out.clear();
    out.extend_from_slice(values);
    if out.is_empty() {
        return true;
    }
    scratch.clear();
    scratch.extend_from_slice(out);
    let center = median_in_place(scratch);
    for x in scratch.iter_mut() {
        *x = (*x - center).abs();
    }
    let mad = median_in_place(scratch);
    let (lo, hi) = if mad > STAT_EPSILON {
        let width = MAD_K * mad;
        (center - width, center + width)
    } else {
        scratch.clear();
        scratch.extend_from_slice(out);
        scratch.sort_unstable_by(f64::total_cmp);
        let q_lo = quantile_sorted(scratch, 0.01);
        let q_hi = quantile_sorted(scratch, 0.99);
        if q_hi - q_lo <= STAT_EPSILON {
            return true;
        }
        (q_lo, q_hi)
    };
    for x in out.iter_mut() {
        *x = x.clamp(lo, hi);
    }
    false
}

/// Computes strictly causal L-day realized volatility (sample std of simple daily
/// `AdjClose` returns over `[abs_row - lookback + 1 ..= abs_row]`, requiring
/// `AdjClose` on `[abs_row - lookback ..= abs_row]`). Returns `None` if any day
/// in the window has missing/non-positive `AdjClose` or volatility <= `VOL_EPSILON`.
fn realized_vol_at(
    close: &ColumnBuffer<f64>,
    abs_row: usize,
    col: usize,
    lookback: usize,
) -> Option<f64> {
    if abs_row < lookback || lookback < 2 {
        return None;
    }
    let start = abs_row + 1 - lookback;
    let mut mean = 0.0;
    let mut m2 = 0.0;
    for (idx, d) in (start..=abs_row).enumerate() {
        let prev = close.row(d - 1)[col];
        let curr = close.row(d)[col];
        if !prev.is_finite() || prev <= 0.0 || !curr.is_finite() || curr <= 0.0 {
            return None;
        }
        let ret = curr / prev - 1.0;
        if !ret.is_finite() {
            return None;
        }
        let delta = ret - mean;
        mean += delta / (idx + 1) as f64;
        m2 += delta * (ret - mean);
    }
    let std = (m2 / (lookback - 1) as f64).sqrt();
    (std.is_finite() && std > VOL_EPSILON).then_some(std)
}

fn dot(a: &[f64], b: &[f64]) -> f64 {
    a.iter().zip(b).map(|(x, y)| x * y).sum()
}

/// Return the squared length after controlling for sector (or a single intercept).
/// Zero denotes an absent or numerically unidentifiable direction.
fn prepare_direction(
    raw: &[f64],
    groups: &[u16],
    scratch: &mut Vec<f64>,
    sums: &mut HashMap<u16, f64>,
    counts: &mut HashMap<u16, usize>,
    out: &mut Vec<f64>,
) -> f64 {
    if winsorize_mad_into(raw, scratch, out) {
        return 0.0;
    }
    let (scale, mean, std) = standardize_moments(out.iter().copied());
    if scale * std <= STAT_EPSILON {
        return 0.0;
    }
    for x in out.iter_mut() {
        *x = apply_standardize(*x, scale, mean, std);
    }
    let before = dot(out, out);
    if groups.is_empty() {
        let center = out.iter().sum::<f64>() / out.len() as f64;
        for x in out.iter_mut() {
            *x -= center;
        }
    } else {
        sums.clear();
        counts.clear();
        for (&g, &x) in groups.iter().zip(out.iter()) {
            *sums.entry(g).or_default() += x;
            *counts.entry(g).or_default() += 1;
        }
        for (&g, x) in groups.iter().zip(out.iter_mut()) {
            *x -= sums[&g] / counts[&g] as f64;
        }
    }
    let norm = dot(out, out);
    if norm > STAT_EPSILON * before {
        norm
    } else {
        0.0
    }
}

#[derive(Default)]
pub(crate) struct PostNeutralizer {
    valid_cols: Vec<usize>,
    raw_sig: Vec<f64>,
    win_sig: Vec<f64>,
    log_vol: Vec<f64>,
    win_vol: Vec<f64>,
    z_vol: Vec<f64>,
    v_perp: Vec<f64>,
    log_cap: Vec<f64>,
    z_cap: Vec<f64>,
    z_cap_tilde: Vec<f64>,
    raw_groups: Vec<u16>,
    eff_groups: Vec<u16>,
    raw_counts: HashMap<u16, usize>,
    group_v_sum: HashMap<u16, f64>,
    group_c_sum: HashMap<u16, f64>,
    group_n: HashMap<u16, usize>,
    scratch: Vec<f64>,
}

impl PostNeutralizer {
    fn build_effective_groups(&mut self) -> bool {
        let total = self.raw_groups.len();
        self.eff_groups.clear();
        if total < MIN_GROUP_SIZE {
            self.eff_groups.resize(total, 0);
            return true;
        }
        self.raw_counts.clear();
        for &g in &self.raw_groups {
            *self.raw_counts.entry(g).or_default() += 1;
        }
        let mut merged_count = 0usize;
        for &g in &self.raw_groups {
            if self.raw_counts[&g] < MIN_GROUP_SIZE {
                self.eff_groups.push(MERGED_GROUP);
                merged_count += 1;
            } else {
                self.eff_groups.push(g);
            }
        }
        if merged_count > 0 && merged_count < MIN_GROUP_SIZE {
            self.eff_groups.fill(0);
            true
        } else {
            false
        }
    }

    /// Fit on the intersection of the day's finite scores and requested exposures.
    /// Excluded names retain their original scores. Size alone requires no price history.
    pub(crate) fn apply_day(
        &mut self,
        panel: &MarketPanel,
        abs_row: usize,
        cfg: &PostNeutralizeConfig,
        fused_row: &mut [f64],
    ) {
        if abs_row < cfg.warmup_days() || abs_row >= panel.rows() {
            return;
        }
        let columns = &panel.loaded.numeric;
        let close = if cfg.style.has_vol() {
            let Some(close) = columns.get(&BuiltinField::AdjClose) else {
                return;
            };
            Some(close)
        } else {
            None
        };
        let cap_row = if cfg.needs_circ_cap() {
            let Some(cap) = columns.get(&BuiltinField::CircCap) else {
                return;
            };
            Some(cap.row(abs_row))
        } else {
            None
        };
        let sector_row =
            (cfg.controls != PostNeutralizeControls::None).then(|| panel.sector_group.row(abs_row));

        self.valid_cols.clear();
        self.raw_sig.clear();
        self.log_vol.clear();
        self.log_cap.clear();
        self.raw_groups.clear();
        for (col, &sig) in fused_row.iter().enumerate() {
            if !sig.is_finite()
                || sector_row.is_some_and(|row| row[col] == MISSING_GROUP)
                || cap_row.is_some_and(|row| !row[col].is_finite() || row[col] <= 0.0)
            {
                continue;
            }
            if let Some(close) = close {
                let Some(vol) = realized_vol_at(close, abs_row, col, cfg.lookback_days) else {
                    continue;
                };
                self.log_vol.push(vol.ln());
            }
            if let Some(caps) = cap_row {
                self.log_cap.push(caps[col].ln_1p());
            }
            if let Some(sectors) = sector_row {
                self.raw_groups.push(sectors[col]);
            }
            self.valid_cols.push(col);
            self.raw_sig.push(sig);
        }

        if self.valid_cols.len() < MIN_VALID_SAMPLES {
            return;
        }
        if cfg.style == PostNeutralizeStyle::Vol && cfg.controls != PostNeutralizeControls::Sector {
            self.apply_robust_vol(cfg, fused_row);
        } else {
            self.apply_orthogonal_targets(cfg.strength, fused_row);
        }
    }

    fn apply_orthogonal_targets(&mut self, strength: f64, fused_row: &mut [f64]) {
        let cap_norm = prepare_direction(
            &self.log_cap,
            &self.raw_groups,
            &mut self.scratch,
            &mut self.group_v_sum,
            &mut self.group_n,
            &mut self.z_cap,
        );
        let mut vol_norm = prepare_direction(
            &self.log_vol,
            &self.raw_groups,
            &mut self.scratch,
            &mut self.group_v_sum,
            &mut self.group_n,
            &mut self.z_vol,
        );
        if cap_norm > 0.0 && vol_norm > 0.0 {
            // A second pass keeps the joint projection orthogonal even for correlated targets.
            for _ in 0..2 {
                let slope = dot(&self.z_vol, &self.z_cap) / cap_norm;
                for (v, &c) in self.z_vol.iter_mut().zip(&self.z_cap) {
                    *v -= slope * c;
                }
            }
            let residual = dot(&self.z_vol, &self.z_vol);
            vol_norm = if residual > STAT_EPSILON * vol_norm {
                residual
            } else {
                0.0
            };
        }
        for (direction, norm) in [(&self.z_cap, cap_norm), (&self.z_vol, vol_norm)] {
            if norm > 0.0 {
                let factor = strength * (dot(&self.raw_sig, direction) / norm);
                for (&col, &x) in self.valid_cols.iter().zip(direction) {
                    fused_row[col] -= factor * x;
                }
            }
        }
    }

    // Keep the original robust slope, small-sector pooling and arithmetic order for
    // previously serialized vol configurations. Their hashes and scores are stable.
    fn apply_robust_vol(&mut self, cfg: &PostNeutralizeConfig, fused_row: &mut [f64]) {
        let total = self.valid_cols.len();
        let use_sector_size = cfg.controls == PostNeutralizeControls::SectorSize;
        if winsorize_mad_into(&self.log_vol, &mut self.scratch, &mut self.win_vol) {
            return;
        }
        let (v_scale, v_mean, v_std) = standardize_moments(self.win_vol.iter().copied());
        if v_std * v_scale <= STAT_EPSILON {
            return;
        }
        self.z_vol.clear();
        self.z_vol.extend(
            self.win_vol
                .iter()
                .map(|&x| apply_standardize(x, v_scale, v_mean, v_std)),
        );

        self.v_perp.clear();
        self.v_perp.reserve(total);
        if use_sector_size {
            let use_global = self.build_effective_groups();
            if use_global {
                let mean_v = self.z_vol.iter().sum::<f64>() / total as f64;
                self.v_perp.extend(self.z_vol.iter().map(|&v| v - mean_v));
            } else {
                self.group_v_sum.clear();
                self.group_n.clear();
                for (&g, &v) in self.eff_groups.iter().zip(&self.z_vol) {
                    *self.group_v_sum.entry(g).or_default() += v;
                    *self.group_n.entry(g).or_default() += 1;
                }
                for (&g, &v) in self.eff_groups.iter().zip(&self.z_vol) {
                    self.v_perp
                        .push(v - self.group_v_sum[&g] / self.group_n[&g] as f64);
                }
            }
            let (c_scale, c_mean, c_std) = standardize_moments(self.log_cap.iter().copied());
            if c_std * c_scale > STAT_EPSILON {
                self.z_cap.clear();
                self.z_cap.extend(
                    self.log_cap
                        .iter()
                        .map(|&c| apply_standardize(c, c_scale, c_mean, c_std)),
                );
                self.z_cap_tilde.clear();
                self.z_cap_tilde.reserve(total);
                if use_global {
                    let mean_c = self.z_cap.iter().sum::<f64>() / total as f64;
                    self.z_cap_tilde
                        .extend(self.z_cap.iter().map(|&c| c - mean_c));
                } else {
                    self.group_c_sum.clear();
                    for (&g, &c) in self.eff_groups.iter().zip(&self.z_cap) {
                        *self.group_c_sum.entry(g).or_default() += c;
                    }
                    for (&g, &c) in self.eff_groups.iter().zip(&self.z_cap) {
                        self.z_cap_tilde
                            .push(c - self.group_c_sum[&g] / self.group_n[&g] as f64);
                    }
                }
                let cap_denom: f64 = self.z_cap_tilde.iter().map(|&c| c * c).sum();
                if cap_denom > STAT_EPSILON {
                    let gamma: f64 = self
                        .z_cap_tilde
                        .iter()
                        .zip(&self.v_perp)
                        .map(|(&c, &v)| c * v)
                        .sum::<f64>()
                        / cap_denom;
                    for (vp, &zc) in self.v_perp.iter_mut().zip(&self.z_cap_tilde) {
                        *vp -= gamma * zc;
                    }
                }
            }
        } else {
            let mean_v = self.z_vol.iter().sum::<f64>() / total as f64;
            self.v_perp.extend(self.z_vol.iter().map(|&v| v - mean_v));
        }

        let denom: f64 = self.v_perp.iter().map(|&v| v * v).sum();
        if denom <= STAT_EPSILON {
            return;
        }
        if winsorize_mad_into(&self.raw_sig, &mut self.scratch, &mut self.win_sig) {
            return;
        }
        let numer: f64 = self
            .win_sig
            .iter()
            .zip(&self.v_perp)
            .map(|(&s, &v)| s * v)
            .sum();
        let beta = numer / denom;
        let factor = cfg.strength * beta;
        for (&col, &vp) in self.valid_cols.iter().zip(&self.v_perp) {
            fused_row[col] -= factor * vp;
        }
    }
}

#[cfg(test)]
mod tests {
    mod styles;
    use super::*;
    use qsuite_core::{BarInterval, BarTime, MarketDomain, TradeDate};
    use qsuite_factor::LoadedColumns;
    use std::collections::HashMap as StdHashMap;

    fn make_panel(
        days: usize,
        n: usize,
        adj_close: Vec<f64>,
        circ_cap: Option<Vec<f64>>,
        sectors: Vec<u16>,
    ) -> MarketPanel {
        let mut numeric = StdHashMap::new();
        numeric.insert(
            BuiltinField::AdjClose,
            ColumnBuffer::contiguous(adj_close, n),
        );
        if let Some(cap) = circ_cap {
            numeric.insert(BuiltinField::CircCap, ColumnBuffer::contiguous(cap, n));
        }
        let bar_times: Vec<BarTime> = (0..days)
            .map(|d| {
                let date =
                    TradeDate::from_ymd(2024, 1 + (d / 28) as u8, 1 + (d % 28) as u8).unwrap();
                BarTime::from_cn_a_trade_date(date)
            })
            .collect();
        let latest = *bar_times.last().unwrap();
        MarketPanel {
            market: MarketDomain::CnA,
            interval: BarInterval::D1,
            asset_ids: (0..n).map(|i| format!("{:06}.SZ", i + 1)).collect(),
            calendar_offset: 0,
            loaded: LoadedColumns {
                numeric,
                ..Default::default()
            },
            eval_start_idx: 0,
            bar_times,
            securities: Vec::new(),
            latest_bar_time: latest,
            adj_factor: ColumnBuffer::contiguous(vec![1.0; days * n], n),
            sector_group: ColumnBuffer::contiguous(sectors, n),
            industry_group: ColumnBuffer::contiguous(vec![MISSING_GROUP; days * n], n),
            subindustry_group: ColumnBuffer::contiguous(vec![MISSING_GROUP; days * n], n),
            risk_status: ColumnBuffer::contiguous(vec![None; days * n], n),
            trade_status: ColumnBuffer::contiguous(vec![None; days * n], n),
        }
    }

    fn pearson(x: &[f64], y: &[f64]) -> f64 {
        let n = x.len() as f64;
        let mx = x.iter().sum::<f64>() / n;
        let my = y.iter().sum::<f64>() / n;
        let mut num = 0.0;
        let mut dx = 0.0;
        let mut dy = 0.0;
        for (&a, &b) in x.iter().zip(y) {
            let xa = a - mx;
            let yb = b - my;
            num += xa * yb;
            dx += xa * xa;
            dy += yb * yb;
        }
        num / (dx * dy).sqrt()
    }

    fn spearman(x: &[f64], y: &[f64]) -> f64 {
        let rank = |vals: &[f64]| -> Vec<f64> {
            let mut idx: Vec<usize> = (0..vals.len()).collect();
            idx.sort_by(|&a, &b| vals[a].total_cmp(&vals[b]));
            let mut r = vec![0.0; vals.len()];
            let mut i = 0;
            while i < idx.len() {
                let mut j = i + 1;
                while j < idx.len() && (vals[idx[j]] - vals[idx[i]]).abs() == 0.0 {
                    j += 1;
                }
                let avg = (i + j - 1) as f64 * 0.5;
                for &k in &idx[i..j] {
                    r[k] = avg;
                }
                i = j;
            }
            r
        };
        pearson(&rank(x), &rank(y))
    }

    fn build_synthetic_prices(days: usize, n: usize, vols: &[f64]) -> Vec<f64> {
        let mut prices = vec![10.0; days * n];
        for col in 0..n {
            let mut p = 10.0;
            prices[col] = p;
            for d in 1..days {
                let sign = if (d + col).is_multiple_of(2) {
                    1.0
                } else {
                    -1.0
                };
                let wave = if d.is_multiple_of(3) { 0.5 } else { 1.0 };
                let r = sign * wave * vols[col];
                p *= 1.0 + r;
                prices[d * n + col] = p;
            }
        }
        prices
    }

    #[test]
    fn none_controls_monotonically_reduces_corr_vol_and_zeroes_at_strength_one() {
        let n = 80;
        let days = 25;
        let vols: Vec<f64> = (0..n)
            .map(|i| 0.008 + 0.032 * (i as f64 / (n - 1) as f64))
            .collect();
        let prices = build_synthetic_prices(days, n, &vols);
        let panel = make_panel(days, n, prices, None, vec![MISSING_GROUP; days * n]);
        let close = panel.loaded.numeric.get(&BuiltinField::AdjClose).unwrap();
        let realized: Vec<f64> = (0..n)
            .map(|i| realized_vol_at(close, 20, i, 20).unwrap())
            .collect();
        let log_vols: Vec<f64> = realized.iter().map(|v| v.ln()).collect();
        let (sc, mv, sv) = standardize_moments(log_vols.iter().copied());
        let zv: Vec<f64> = log_vols
            .iter()
            .map(|&x| apply_standardize(x, sc, mv, sv))
            .collect();
        // Construct a strong low-vol tilted signal (~ -0.48 correlation with vol)
        let alpha_orth: Vec<f64> = (0..n)
            .map(|i| ((i * 37 % n) as f64 / n as f64 - 0.5) * 3.2)
            .collect();
        let base_sig: Vec<f64> = (0..n).map(|i| -0.58 * zv[i] + alpha_orth[i]).collect();

        let base_corr = spearman(&base_sig, &realized);
        assert!(
            base_corr < -0.42 && base_corr > -0.56,
            "expected ~ -0.48 baseline corr_vol, got {base_corr}"
        );

        let mut neut = PostNeutralizer::default();
        let mut prev_abs = base_corr.abs();
        for strength in [0.5, 0.75, 1.0] {
            let mut row = base_sig.clone();
            let cfg = PostNeutralizeConfig {
                style: PostNeutralizeStyle::Vol,
                lookback_days: 20,
                strength,
                controls: PostNeutralizeControls::None,
            };
            neut.apply_day(&panel, 20, &cfg, &mut row);
            let c_spear = spearman(&row, &realized);
            assert!(
                c_spear.abs() < prev_abs,
                "strength={strength} did not reduce |corr_vol|: {c_spear} vs {prev_abs}"
            );
            prev_abs = c_spear.abs();
            if strength >= 0.75 {
                assert!(
                    c_spear.abs() <= 0.25,
                    "expected |corr_vol| <= 0.25 at strength={strength}, got {c_spear}"
                );
            }
            if (strength - 1.0).abs() < 1e-12 {
                let c_lin = pearson(&row, &log_vols);
                assert!(
                    c_lin.abs() < 1e-12,
                    "expected exact zero linear corr at strength=1.0, got {c_lin}"
                );
            }
        }
    }

    #[test]
    fn sector_size_controls_preserve_sector_means_and_size_exposure_exactly() {
        let n = 90;
        let days = 25;
        let mut sectors_day = Vec::with_capacity(n);
        let mut caps_day = Vec::with_capacity(n);
        let mut vols = Vec::with_capacity(n);
        for i in 0..n {
            let sector = (i % 6) as u16;
            sectors_day.push(sector);
            // Small caps and high-numbered sectors carry higher volatility
            let cap = 1e9 * (1.0 + ((n - i) as f64).powf(1.5));
            caps_day.push(cap);
            let vol = 0.01 + 0.004 * f64::from(sector) + 0.018 * (i as f64 / n as f64);
            vols.push(vol);
        }
        let prices = build_synthetic_prices(days, n, &vols);
        let mut caps = Vec::with_capacity(days * n);
        let mut sectors = Vec::with_capacity(days * n);
        for _ in 0..days {
            caps.extend_from_slice(&caps_day);
            sectors.extend_from_slice(&sectors_day);
        }
        let panel = make_panel(days, n, prices, Some(caps), sectors);
        let log_caps: Vec<f64> = caps_day.iter().map(|c| c.ln_1p()).collect();
        // Start with a signal correlated with vol, sector, and size
        let base_sig: Vec<f64> = (0..n)
            .map(|i| {
                -0.8 * vols[i] * 50.0
                    + 0.3 * f64::from(sectors_day[i])
                    + ((i * 19 % n) as f64) * 0.02
            })
            .collect();

        let sector_means = |sig: &[f64]| -> Vec<f64> {
            (0..6u16)
                .map(|g| {
                    let mut sum = 0.0;
                    let mut cnt = 0.0;
                    for (i, &s) in sig.iter().enumerate() {
                        if sectors_day[i] == g {
                            sum += s;
                            cnt += 1.0;
                        }
                    }
                    sum / cnt
                })
                .collect()
        };
        let cap_cov = |sig: &[f64]| -> f64 {
            let ms = sig.iter().sum::<f64>() / n as f64;
            let mc = log_caps.iter().sum::<f64>() / n as f64;
            sig.iter()
                .zip(&log_caps)
                .map(|(&s, &c)| (s - ms) * (c - mc))
                .sum()
        };

        let base_means = sector_means(&base_sig);
        let base_cap_cov = cap_cov(&base_sig);

        let mut neut = PostNeutralizer::default();
        for strength in [0.4, 0.7, 1.0] {
            let mut row = base_sig.clone();
            let cfg = PostNeutralizeConfig {
                style: PostNeutralizeStyle::Vol,
                lookback_days: 20,
                strength,
                controls: PostNeutralizeControls::SectorSize,
            };
            neut.apply_day(&panel, 20, &cfg, &mut row);
            let new_means = sector_means(&row);
            for (g, (&before, &after)) in base_means.iter().zip(&new_means).enumerate() {
                assert!(
                    (before - after).abs() < 1e-12,
                    "sector {g} mean drifted at strength={strength}: {before} -> {after}"
                );
            }
            let new_cap_cov = cap_cov(&row);
            assert!(
                (base_cap_cov - new_cap_cov).abs() < 1e-11,
                "size covariance drifted at strength={strength}: {base_cap_cov} -> {new_cap_cov}"
            );
        }
    }

    #[test]
    fn strict_causal_pit_future_price_tampering_does_not_change_day_t() {
        let n = 50;
        let days = 26;
        let vols: Vec<f64> = (0..n).map(|i| 0.01 + 0.0005 * i as f64).collect();
        let prices = build_synthetic_prices(days, n, &vols);
        let mut tampered = prices.clone();
        // Wildly tamper all prices strictly after abs_row = 20 (days 21..26)
        for d in 21..days {
            for col in 0..n {
                tampered[d * n + col] *= if col.is_multiple_of(2) { 50.0 } else { 0.02 };
            }
        }
        let caps = vec![1e10; days * n];
        let sectors: Vec<u16> = (0..days * n).map(|k| (k % 5) as u16).collect();
        let panel_a = make_panel(days, n, prices, Some(caps.clone()), sectors.clone());
        let panel_b = make_panel(days, n, tampered, Some(caps), sectors);

        let base_sig: Vec<f64> = (0..n).map(|i| -(i as f64) * 0.1).collect();
        let cfg = PostNeutralizeConfig {
            style: PostNeutralizeStyle::Vol,
            lookback_days: 20,
            strength: 0.6,
            controls: PostNeutralizeControls::SectorSize,
        };
        let mut row_a = base_sig.clone();
        let mut row_b = base_sig;
        let mut neut = PostNeutralizer::default();
        neut.apply_day(&panel_a, 20, &cfg, &mut row_a);
        neut.apply_day(&panel_b, 20, &cfg, &mut row_b);
        for i in 0..n {
            assert_eq!(row_a[i].to_bits(), row_b[i].to_bits());
        }
    }

    #[test]
    fn missing_vol_preserves_original_signal_and_edge_cases_skip_safely() {
        let n = 45;
        let days = 22;
        let vols: Vec<f64> = (0..n).map(|i| 0.01 + 0.0007 * i as f64).collect();
        let mut prices = build_synthetic_prices(days, n, &vols);
        // Stock 0 suspended mid-window; stock 1 has zero close; stock 2 has missing cap
        prices[10 * n] = f64::NAN;
        prices[12 * n + 1] = 0.0;
        let mut caps = vec![5e9; days * n];
        caps[20 * n + 2] = f64::NAN;
        let mut sectors = vec![0u16; days * n];
        // Include a small sector (< 3 stocks) and a missing-sector stock
        for d in 0..days {
            for col in 0..n {
                sectors[d * n + col] = match col {
                    3 => MISSING_GROUP,
                    4 | 5 => 99,
                    _ => (col % 4) as u16,
                };
            }
        }
        let panel = make_panel(days, n, prices, Some(caps), sectors);
        let base_sig: Vec<f64> = (0..n).map(|i| 1.0 + i as f64 * 0.05).collect();
        let mut row = base_sig.clone();
        let cfg = PostNeutralizeConfig {
            style: PostNeutralizeStyle::Vol,
            lookback_days: 20,
            strength: 0.5,
            controls: PostNeutralizeControls::SectorSize,
        };
        let mut neut = PostNeutralizer::default();
        neut.apply_day(&panel, 20, &cfg, &mut row);
        // Excluded stocks must retain their exact original finite score (never NaN)
        for idx in [0, 1, 2, 3] {
            assert!(row[idx].is_finite());
            assert_eq!(row[idx].to_bits(), base_sig[idx].to_bits());
        }
        // Valid stocks were updated
        assert_ne!(row[10].to_bits(), base_sig[10].to_bits());

        // Under-30 valid stocks skips cleanly
        let mut tiny = vec![f64::NAN; n];
        for (i, slot) in tiny.iter_mut().take(25).enumerate() {
            *slot = i as f64;
        }
        let tiny_before = tiny.clone();
        neut.apply_day(&panel, 20, &cfg, &mut tiny);
        for i in 0..n {
            assert_eq!(tiny[i].to_bits(), tiny_before[i].to_bits());
        }

        // Insufficient history (abs_row < lookback_days) skips cleanly
        let mut early = base_sig.clone();
        neut.apply_day(&panel, 10, &cfg, &mut early);
        assert_eq!(early, base_sig);

        // Constant signal skips cleanly without NaN
        let mut constant = vec![42.0; n];
        neut.apply_day(&panel, 20, &cfg, &mut constant);
        assert!(constant.iter().all(|&v| v.to_bits() == 42.0_f64.to_bits()));

        // Out-of-bounds abs_row skips cleanly
        let mut oob = base_sig.clone();
        neut.apply_day(&panel, days + 5, &cfg, &mut oob);
        assert_eq!(oob, base_sig);

        // Missing CircCap column under SectorSize skips cleanly
        let panel_no_cap = make_panel(
            days,
            n,
            build_synthetic_prices(days, n, &vols),
            None,
            vec![0; days * n],
        );
        let mut no_cap_row = base_sig.clone();
        neut.apply_day(&panel_no_cap, 20, &cfg, &mut no_cap_row);
        assert_eq!(no_cap_row, base_sig);

        // MAD == 0 (many tied values) triggers 1%/99% quantile fallback without panic
        let mut tied_vols = vec![0.02; n];
        tied_vols[0] = 0.005;
        tied_vols[n - 1] = 0.06;
        let panel_tied = make_panel(
            days,
            n,
            build_synthetic_prices(days, n, &tied_vols),
            Some(vec![1e10; days * n]),
            vec![0; days * n],
        );
        let mut tied_sig = vec![1.0; n];
        tied_sig[0] = -5.0;
        tied_sig[n - 1] = 5.0;
        let cfg_none = PostNeutralizeConfig {
            style: PostNeutralizeStyle::Vol,
            lookback_days: 20,
            strength: 0.5,
            controls: PostNeutralizeControls::None,
        };
        neut.apply_day(&panel_tied, 20, &cfg_none, &mut tied_sig);
        assert!(tied_sig.iter().all(|v| v.is_finite()));
    }
}
