#![allow(clippy::float_arithmetic, clippy::float_cmp, clippy::float_cmp_const)]

use crate::{NeutralizeMode, sim::GroupMeans, universe::Observation};
use qsuite_factor::{
    MISSING_GROUP,
    stats::{STAT_EPSILON, apply_standardize, median_in_place, standardize_moments},
};
use std::collections::HashMap;

const MIN_GROUP_SIZE: usize = 3;
const MAD_K: f64 = 5.0;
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

#[derive(Default)]
pub(crate) struct CrossSectionNeutralizer {
    pub(crate) means: GroupMeans,
    groups: Vec<u16>,
    raw_counts: HashMap<u16, usize>,
    group_r_sum: HashMap<u16, f64>,
    group_z_sum: HashMap<u16, f64>,
    group_n: HashMap<u16, usize>,
    scratch: Vec<f64>,
    win_s: Vec<f64>,
    log_caps: Vec<f64>,
    z_vals: Vec<f64>,
    s_tilde: Vec<f64>,
    z_tilde: Vec<f64>,
}

impl CrossSectionNeutralizer {
    fn winsorize_mad_into(&mut self, obs: &Observation<'_>) -> bool {
        self.win_s.clear();
        self.win_s
            .extend(obs.members.iter().map(|&i| obs.signal[i]));
        if self.win_s.is_empty() {
            return true;
        }
        self.scratch.clear();
        self.scratch.extend_from_slice(&self.win_s);
        let center = median_in_place(&mut self.scratch);
        for x in &mut self.scratch {
            *x = (*x - center).abs();
        }
        let mad = median_in_place(&mut self.scratch);
        let (lo, hi) = if mad > STAT_EPSILON {
            let width = MAD_K * mad;
            (center - width, center + width)
        } else {
            self.scratch.clear();
            self.scratch.extend_from_slice(&self.win_s);
            self.scratch.sort_unstable_by(f64::total_cmp);
            let q_lo = quantile_sorted(&self.scratch, 0.01);
            let q_hi = quantile_sorted(&self.scratch, 0.99);
            if q_hi - q_lo <= STAT_EPSILON {
                return true;
            }
            (q_lo, q_hi)
        };
        for x in &mut self.win_s {
            *x = x.clamp(lo, hi);
        }
        false
    }

    fn build_effective_groups(&mut self, obs: &Observation<'_>, mode: NeutralizeMode) -> bool {
        let total = obs.members.len();
        self.groups.clear();
        if mode == NeutralizeMode::MarketSize || total < MIN_GROUP_SIZE {
            self.groups.resize(total, 0);
            return true;
        }
        self.raw_counts.clear();
        for &i in &obs.members {
            *self.raw_counts.entry(obs.groups[i]).or_default() += 1;
        }
        let mut merged_count = 0usize;
        for &i in &obs.members {
            let raw = obs.groups[i];
            if self.raw_counts[&raw] < MIN_GROUP_SIZE {
                self.groups.push(MERGED_GROUP);
                merged_count += 1;
            } else {
                self.groups.push(raw);
            }
        }
        if merged_count > 0 && merged_count < MIN_GROUP_SIZE {
            self.groups.fill(0);
            true
        } else {
            false
        }
    }

    fn fill_log_caps(&mut self, obs: &Observation<'_>) -> bool {
        let Some(caps) = obs.circ_cap else {
            return false;
        };
        if obs.members.len() < MIN_GROUP_SIZE {
            return false;
        }
        self.log_caps.clear();
        self.log_caps.reserve(obs.members.len());
        for &i in &obs.members {
            let cap = caps[i];
            if !cap.is_finite() || cap <= 0.0 {
                return false;
            }
            self.log_caps.push(cap.ln_1p());
        }
        true
    }

    fn compute_size_residuals(&mut self, obs: &Observation<'_>, mode: NeutralizeMode) {
        let total = obs.members.len();
        if total == 0 {
            self.s_tilde.clear();
            return;
        }
        if self.winsorize_mad_into(obs) {
            self.s_tilde.clear();
            self.s_tilde.resize(total, 0.0);
            return;
        }
        let use_global = self.build_effective_groups(obs, mode);
        self.s_tilde.clear();
        self.s_tilde.reserve(total);
        self.group_r_sum.clear();
        self.group_n.clear();
        if use_global {
            let mean_s = self.win_s.iter().sum::<f64>() / total as f64;
            for &s in &self.win_s {
                self.s_tilde.push(s - mean_s);
            }
        } else {
            for (&g, &s) in self.groups.iter().zip(&self.win_s) {
                *self.group_r_sum.entry(g).or_default() += s;
                *self.group_n.entry(g).or_default() += 1;
            }
            for (&g, &s) in self.groups.iter().zip(&self.win_s) {
                self.s_tilde
                    .push(s - self.group_r_sum[&g] / self.group_n[&g] as f64);
            }
        }
        if !self.fill_log_caps(obs) {
            return;
        }
        let (scale, mean_x, std_x) = standardize_moments(self.log_caps.iter().copied());
        if std_x * scale <= STAT_EPSILON {
            return;
        }
        self.z_vals.clear();
        self.z_vals.extend(
            self.log_caps
                .iter()
                .map(|&x| apply_standardize(x, scale, mean_x, std_x)),
        );
        self.z_tilde.clear();
        self.z_tilde.reserve(total);
        if use_global {
            let mean_z = self.z_vals.iter().sum::<f64>() / total as f64;
            for &z in &self.z_vals {
                self.z_tilde.push(z - mean_z);
            }
        } else {
            self.group_z_sum.clear();
            for (&g, &z) in self.groups.iter().zip(&self.z_vals) {
                *self.group_z_sum.entry(g).or_default() += z;
            }
            for (&g, &z) in self.groups.iter().zip(&self.z_vals) {
                self.z_tilde
                    .push(z - self.group_z_sum[&g] / self.group_n[&g] as f64);
            }
        }
        let denom = self.z_tilde.iter().map(|z| z * z).sum::<f64>();
        if denom <= STAT_EPSILON {
            return;
        }
        let numer = self
            .z_tilde
            .iter()
            .zip(&self.s_tilde)
            .map(|(z, s)| z * s)
            .sum::<f64>();
        let beta = numer / denom;
        for (s, z) in self.s_tilde.iter_mut().zip(&self.z_tilde) {
            *s -= beta * *z;
        }
    }

    pub(crate) fn neutralize_signal(
        &mut self,
        obs: &Observation<'_>,
        mode: NeutralizeMode,
        alpha: &mut [f64],
    ) {
        alpha.fill(0.0);
        if !mode.uses_size() {
            for &i in &obs.members {
                alpha[i] = obs.signal[i];
            }
            if mode != NeutralizeMode::None {
                self.means.demean(obs, alpha, None);
            }
            return;
        }
        self.compute_size_residuals(obs, mode);
        for (&i, &r) in obs.members.iter().zip(&self.s_tilde) {
            alpha[i] = r;
        }
    }

    pub(crate) fn neutralize_values_vec(
        &mut self,
        obs: &Observation<'_>,
        mode: NeutralizeMode,
        values: &mut Vec<f64>,
    ) {
        values.clear();
        if !mode.uses_size() {
            if mode == NeutralizeMode::None {
                values.extend(obs.members.iter().map(|&i| obs.signal[i]));
            } else {
                self.means.compute(obs, obs.signal, None);
                values.extend(
                    obs.members
                        .iter()
                        .map(|&i| obs.signal[i] - self.means.get(obs.groups[i]).unwrap()),
                );
            }
            return;
        }
        self.compute_size_residuals(obs, mode);
        values.extend_from_slice(&self.s_tilde);
    }

    pub(crate) fn project_weights(
        &mut self,
        obs: &Observation<'_>,
        mode: NeutralizeMode,
        w: &mut [f64],
        capped: Option<&[bool]>,
    ) {
        if mode == NeutralizeMode::None {
            return;
        }
        if !mode.uses_size() {
            self.means.demean(obs, w, capped);
            return;
        }
        let total = obs.members.len();
        if total == 0 {
            return;
        }
        let _use_global = self.build_effective_groups(obs, mode);
        self.group_r_sum.clear();
        self.group_n.clear();
        for (k, &i) in obs.members.iter().enumerate() {
            let g = self.groups[k];
            *self.group_r_sum.entry(g).or_default() += w[i];
            if capped.is_none_or(|c| !c[i]) {
                *self.group_n.entry(g).or_default() += 1;
            }
        }
        for (k, &i) in obs.members.iter().enumerate() {
            if capped.is_none_or(|c| !c[i]) {
                let g = self.groups[k];
                let free = self.group_n[&g];
                if free > 0 {
                    w[i] -= self.group_r_sum[&g] / free as f64;
                }
            }
        }
        if !self.fill_log_caps(obs) {
            return;
        }
        let (scale, mean_x, std_x) = standardize_moments(self.log_caps.iter().copied());
        if std_x * scale <= STAT_EPSILON {
            return;
        }
        self.z_vals.clear();
        self.z_vals.extend(
            self.log_caps
                .iter()
                .map(|&x| apply_standardize(x, scale, mean_x, std_x)),
        );
        self.group_z_sum.clear();
        for (k, &i) in obs.members.iter().enumerate() {
            if capped.is_none_or(|c| !c[i]) {
                *self.group_z_sum.entry(self.groups[k]).or_default() += self.z_vals[k];
            }
        }
        self.z_tilde.clear();
        self.z_tilde.reserve(total);
        let mut denom = 0.0;
        for (k, &i) in obs.members.iter().enumerate() {
            if capped.is_none_or(|c| !c[i]) {
                let g = self.groups[k];
                let z_f = self.z_vals[k] - self.group_z_sum[&g] / self.group_n[&g] as f64;
                denom += z_f * z_f;
                self.z_tilde.push(z_f);
            } else {
                self.z_tilde.push(0.0);
            }
        }
        if denom <= STAT_EPSILON {
            return;
        }
        let numer = obs
            .members
            .iter()
            .zip(&self.z_vals)
            .map(|(&i, &z)| w[i] * z)
            .sum::<f64>();
        let coeff = numer / denom;
        for (k, &i) in obs.members.iter().enumerate() {
            if capped.is_none_or(|c| !c[i]) {
                w[i] -= coeff * self.z_tilde[k];
            }
        }
    }
}

#[cfg(test)]
mod tests;
