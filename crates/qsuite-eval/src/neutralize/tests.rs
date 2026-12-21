use super::*;
use qsuite_core::TradeDate;
use qsuite_factor::stats::STAT_EPSILON;

fn date() -> TradeDate {
    "2024-04-08".parse().unwrap()
}

/// Simple Gaussian elimination solver for small dense linear systems Ax = b.
fn solve_linear(mut a: Vec<Vec<f64>>, mut b: Vec<f64>) -> Vec<f64> {
    let n = b.len();
    for col in 0..n {
        let mut pivot = col;
        for row in (col + 1)..n {
            if a[row][col].abs() > a[pivot][col].abs() {
                pivot = row;
            }
        }
        a.swap(col, pivot);
        b.swap(col, pivot);
        let diag = a[col][col];
        assert!(diag.abs() > 1e-14, "singular matrix in OLS reference");
        for item in a[col].iter_mut().take(n).skip(col) {
            *item /= diag;
        }
        b[col] /= diag;
        for row in 0..n {
            if row == col {
                continue;
            }
            let factor = a[row][col];
            for j in col..n {
                a[row][j] -= factor * a[col][j];
            }
            b[row] -= factor * b[col];
        }
    }
    b
}

/// Reference dense OLS residuals for y ~ dummy(groups) + z.
fn dense_ols_residuals(y: &[f64], groups: &[u16], z: &[f64]) -> Vec<f64> {
    let mut uniq = groups.to_vec();
    uniq.sort_unstable();
    uniq.dedup();
    let k = uniq.len() + 1;
    let n = y.len();
    let mut xtx = vec![vec![0.0; k]; k];
    let mut xty = vec![0.0; k];
    let mut rows = Vec::with_capacity(n);
    for i in 0..n {
        let mut row = vec![0.0; k];
        let g = uniq.binary_search(&groups[i]).unwrap();
        row[g] = 1.0;
        row[k - 1] = z[i];
        for r in 0..k {
            xty[r] += row[r] * y[i];
            for c in 0..k {
                xtx[r][c] += row[r] * row[c];
            }
        }
        rows.push(row);
    }
    let coef = solve_linear(xtx, xty);
    (0..n)
        .map(|i| {
            let pred: f64 = rows[i].iter().zip(&coef).map(|(x, c)| x * c).sum();
            y[i] - pred
        })
        .collect()
}

#[test]
fn size_modes_match_dense_ols_residuals() {
    let groups = [0u16, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2];
    let signal = [
        1.2, -0.7, 2.3, 0.4, -1.5, 0.9, 1.8, -0.2, 0.6, 2.1, -0.9, 1.1,
    ];
    let caps: [f64; 12] = [
        1e9, 2e9, 5e9, 1.5e10, 8e8, 3e9, 7e9, 2.5e10, 1.2e9, 4e9, 9e9, 3e10,
    ];
    let log_caps: Vec<f64> = caps.iter().map(|c| c.ln_1p()).collect();
    let obs = Observation {
        date: date(),
        members: (0..signal.len()).collect(),
        signal: &signal,
        groups: &groups,
        circ_cap: Some(&caps),
    };
    let mut neut = CrossSectionNeutralizer::default();
    let mut alpha = vec![0.0; signal.len()];
    let mut vec_out = Vec::new();
    for mode in [
        NeutralizeMode::MarketSize,
        NeutralizeMode::SectorSize,
        NeutralizeMode::IndustrySize,
    ] {
        let ref_groups = if mode == NeutralizeMode::MarketSize {
            vec![0u16; signal.len()]
        } else {
            groups.to_vec()
        };
        let expected = dense_ols_residuals(&signal, &ref_groups, &log_caps);
        neut.neutralize_signal(&obs, mode, &mut alpha);
        neut.neutralize_values_vec(&obs, mode, &mut vec_out);
        for i in 0..signal.len() {
            assert!(
                (alpha[i] - expected[i]).abs() <= 1e-12,
                "mode={mode} i={i} actual={} expected={}",
                alpha[i],
                expected[i]
            );
            assert_eq!(alpha[i].to_bits(), vec_out[i].to_bits());
        }
    }
}

#[test]
fn mad_winsorization_protects_ols_slope_and_handles_mad_zero_fallback() {
    let n = 20usize;
    let groups = vec![0u16; n];
    let caps: Vec<f64> = (0..n).map(|i| 1e9 * (1.5_f64).powi(i as i32)).collect();
    let base_signal: Vec<f64> = (0..n).map(|i| (i as f64) * 0.3 - 2.0).collect();
    let mut outlier_signal = base_signal.clone();
    outlier_signal[n - 1] = 1e8;
    let obs_clean = Observation {
        date: date(),
        members: (0..n).collect(),
        signal: &base_signal,
        groups: &groups,
        circ_cap: Some(&caps),
    };
    let obs_outlier = Observation {
        date: date(),
        members: (0..n).collect(),
        signal: &outlier_signal,
        groups: &groups,
        circ_cap: Some(&caps),
    };
    let mut neut = CrossSectionNeutralizer::default();
    let mut clean_alpha = vec![0.0; n];
    let mut out_alpha = vec![0.0; n];
    neut.neutralize_signal(&obs_clean, NeutralizeMode::MarketSize, &mut clean_alpha);
    neut.neutralize_signal(&obs_outlier, NeutralizeMode::MarketSize, &mut out_alpha);
    // All clean residuals are near zero (signal is linear in log cap), so outlier residual stays bounded.
    assert!(out_alpha.iter().all(|v| v.abs() < 10.0));
    assert!(out_alpha[..n - 1].iter().all(|v| v.abs() < 1.5));

    // MAD == 0 (more than 50% tied at 0.0) -> 1%/99% quantile fallback still runs and produces finite non-zero output.
    // Use n=200 so the single extreme outlier (0.5% < 1%) is clipped below q99.
    let mut sparse = vec![0.0; 200];
    sparse[195] = 2.0;
    sparse[196] = 3.0;
    sparse[197] = 4.0;
    sparse[198] = 5.0;
    sparse[199] = 1e6;
    let sparse_caps: Vec<f64> = (0..200).map(|i| 1e9 + i as f64 * 1e8).collect();
    let sparse_groups = vec![0u16; 200];
    let obs_sparse = Observation {
        date: date(),
        members: (0..200).collect(),
        signal: &sparse,
        groups: &sparse_groups,
        circ_cap: Some(&sparse_caps),
    };
    let mut sparse_alpha = vec![0.0; 200];
    neut.neutralize_signal(&obs_sparse, NeutralizeMode::MarketSize, &mut sparse_alpha);
    assert!(sparse_alpha.iter().all(|v| v.is_finite() && v.abs() < 10.0));
    assert!(sparse_alpha.iter().any(|v| v.abs() > 1e-6));

    // Constant signal -> all 0.0.
    let constant = vec![3.5; 10];
    let obs_const = Observation {
        date: date(),
        members: (0..10).collect(),
        signal: &constant,
        groups: &groups[..10],
        circ_cap: Some(&caps[..10]),
    };
    let mut const_alpha = vec![99.0; 10];
    neut.neutralize_signal(&obs_const, NeutralizeMode::SectorSize, &mut const_alpha);
    assert!(const_alpha.iter().all(|&v| v == 0.0));
}

#[test]
fn small_group_merge_global_fallback_and_zero_cap_variance() {
    let mut neut = CrossSectionNeutralizer::default();
    // Group 0 has 4 stocks, group 1 has 2 stocks, group 2 has 2 stocks -> 1 & 2 merge into 4-stock bucket.
    let groups = [0u16, 0, 0, 0, 1, 1, 2, 2];
    let signal = [1.0, 2.0, 3.0, 4.0, 10.0, 12.0, 14.0, 16.0];
    let caps = [1e9, 2e9, 4e9, 8e9, 1e9, 3e9, 5e9, 7e9];
    let obs = Observation {
        date: date(),
        members: (0..8).collect(),
        signal: &signal,
        groups: &groups,
        circ_cap: Some(&caps),
    };
    let mut alpha = vec![0.0; 8];
    neut.neutralize_signal(&obs, NeutralizeMode::SectorSize, &mut alpha);
    let merged_groups = [
        0u16,
        0,
        0,
        0,
        MERGED_GROUP,
        MERGED_GROUP,
        MERGED_GROUP,
        MERGED_GROUP,
    ];
    let log_caps: Vec<f64> = caps.iter().map(|c| c.ln_1p()).collect();
    let expected = dense_ols_residuals(&signal, &merged_groups, &log_caps);
    for (a, e) in alpha.iter().zip(expected) {
        assert!((a - e).abs() <= 1e-12);
    }

    // Group 0 has 4 stocks, group 1 has 2 stocks (< 3 even after merge) -> falls back to global intercept (MarketSize).
    let groups2 = [0u16, 0, 0, 0, 1, 1];
    let obs2 = Observation {
        date: date(),
        members: (0..6).collect(),
        signal: &signal[..6],
        groups: &groups2,
        circ_cap: Some(&caps[..6]),
    };
    let mut a_sector = vec![0.0; 6];
    let mut a_market = vec![0.0; 6];
    neut.neutralize_signal(&obs2, NeutralizeMode::SectorSize, &mut a_sector);
    neut.neutralize_signal(&obs2, NeutralizeMode::MarketSize, &mut a_market);
    for (a, b) in a_sector.iter().zip(a_market) {
        assert!((a - b).abs() <= 1e-12);
    }

    // Zero cap variance -> falls back to pure group demean.
    let flat_caps = [5e9; 6];
    let g_even = [0u16, 0, 0, 1, 1, 1];
    let s_even = [1.0, 2.0, 3.0, 10.0, 20.0, 30.0];
    let obs_flat = Observation {
        date: date(),
        members: (0..6).collect(),
        signal: &s_even,
        groups: &g_even,
        circ_cap: Some(&flat_caps),
    };
    let mut a_flat = vec![0.0; 6];
    neut.neutralize_signal(&obs_flat, NeutralizeMode::SectorSize, &mut a_flat);
    for (a, e) in a_flat.iter().zip([-1.0, 0.0, 1.0, -10.0, 0.0, 10.0]) {
        assert!((a - e).abs() <= 1e-12);
    }

    // Missing circ_cap -> falls back to pure group demean.
    let obs_none = Observation {
        date: date(),
        members: (0..6).collect(),
        signal: &s_even,
        groups: &g_even,
        circ_cap: None,
    };
    let mut a_none = vec![0.0; 6];
    neut.neutralize_signal(&obs_none, NeutralizeMode::SectorSize, &mut a_none);
    for (a, e) in a_none.iter().zip([-1.0, 0.0, 1.0, -10.0, 0.0, 10.0]) {
        assert!((a - e).abs() <= 1e-12);
    }
}

#[test]
fn project_weights_restores_group_and_size_neutrality_with_capped_members() {
    let groups = [0u16, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2];
    let caps = [
        1e9, 2e9, 5e9, 1.5e10, 8e8, 3e9, 7e9, 2.5e10, 1.2e9, 4e9, 9e9, 3e10,
    ];
    let mut w = [
        0.20, -0.05, -0.04, 0.02, -0.18, 0.06, 0.04, 0.01, 0.09, -0.07, 0.03, -0.01,
    ];
    let capped = [
        true, false, false, false, true, false, false, false, false, false, false, false,
    ];
    let obs = Observation {
        date: date(),
        members: (0..w.len()).collect(),
        signal: &w.clone(),
        groups: &groups,
        circ_cap: Some(&caps),
    };
    let mut neut = CrossSectionNeutralizer::default();
    neut.project_weights(&obs, NeutralizeMode::SectorSize, &mut w, Some(&capped));
    assert_eq!(w[0], 0.20);
    assert_eq!(w[4], -0.18);
    for g in 0..3u16 {
        let gsum: f64 = (0..w.len()).filter(|&i| groups[i] == g).map(|i| w[i]).sum();
        assert!(gsum.abs() <= STAT_EPSILON, "group {g} sum={gsum}");
    }
    let log_caps: Vec<f64> = caps.iter().map(|c| c.ln_1p()).collect();
    let (scale, mean_x, std_x) = standardize_moments(log_caps.iter().copied());
    let exposure: f64 = log_caps
        .iter()
        .zip(&w)
        .map(|(&x, &wi)| wi * apply_standardize(x, scale, mean_x, std_x))
        .sum();
    assert!(exposure.abs() <= STAT_EPSILON, "size exposure={exposure}");
}

#[test]
fn size_modes_produce_distinct_config_and_fingerprint_hashes() {
    let mut base = crate::EvalConfig::new("2024-01-04".parse().unwrap());
    base.end = Some("2024-01-06".parse().unwrap());
    base.universe = "all-stock".parse().unwrap();
    let fp_cfg = crate::FingerprintConfig::default();
    let mut eval_hashes = std::collections::BTreeSet::new();
    let mut fp_hashes = std::collections::BTreeSet::new();
    let mut panel_scopes = std::collections::BTreeSet::new();
    for mode in [
        NeutralizeMode::None,
        NeutralizeMode::Market,
        NeutralizeMode::Sector,
        NeutralizeMode::Industry,
        NeutralizeMode::MarketSize,
        NeutralizeMode::SectorSize,
        NeutralizeMode::IndustrySize,
    ] {
        base.neutralize = Some(mode);
        let view = crate::EvalContext::fingerprint_fixture(&base);
        let ctx = crate::EvalContext(&view);
        assert!(eval_hashes.insert(ctx.base_eval_config_hash(&base)));
        assert!(fp_hashes.insert(ctx.fingerprint_config_hash(&base, &fp_cfg)));
        assert!(panel_scopes.insert(ctx.panel_cache_scope(&base)));
    }
    assert_eq!(eval_hashes.len(), 7);
    assert_eq!(fp_hashes.len(), 7);
    assert_eq!(panel_scopes.len(), 7);
}

#[test]
fn degenerate_and_empty_branches_do_not_panic_and_fallback_cleanly() {
    let mut neut = CrossSectionNeutralizer::default();
    let mut alpha = vec![99.0; 6];
    let mut vec_out = vec![99.0; 6];
    let mut w = [1.0, -0.5, 0.2, -0.3, 0.4, -0.8];
    let empty_sig = w;

    // 1. Empty observation across all three entry points.
    let empty_obs = Observation {
        date: date(),
        members: vec![],
        signal: &empty_sig,
        groups: &[0; 6],
        circ_cap: Some(&[1e9; 6]),
    };
    neut.neutralize_signal(&empty_obs, NeutralizeMode::SectorSize, &mut alpha);
    neut.neutralize_values_vec(&empty_obs, NeutralizeMode::SectorSize, &mut vec_out);
    neut.project_weights(&empty_obs, NeutralizeMode::SectorSize, &mut w, None);
    assert!(alpha.iter().all(|&v| v == 0.0));
    assert!(vec_out.is_empty());

    // 2. Single member (hits quantile_sorted n == 1 -> constant -> 0.0).
    let single_obs = Observation {
        date: date(),
        members: vec![0],
        signal: &[5.0],
        groups: &[0],
        circ_cap: Some(&[1e9]),
    };
    let mut single_alpha = vec![42.0];
    neut.neutralize_signal(&single_obs, NeutralizeMode::MarketSize, &mut single_alpha);
    assert_eq!(single_alpha, vec![0.0]);

    // 3. total < 3 -> fill_log_caps returns false, falls back to group demean.
    let two_obs = Observation {
        date: date(),
        members: vec![0, 1],
        signal: &[1.0, 3.0],
        groups: &[0, 0],
        circ_cap: Some(&[1e9, 2e9]),
    };
    let mut two_alpha = vec![0.0; 2];
    neut.neutralize_signal(&two_obs, NeutralizeMode::MarketSize, &mut two_alpha);
    assert!((two_alpha[0] - (-1.0)).abs() <= 1e-12);
    assert!((two_alpha[1] - 1.0).abs() <= 1e-12);

    // 4. Non-positive circ_cap passed directly -> fill_log_caps returns false cleanly.
    let bad_cap_obs = Observation {
        date: date(),
        members: vec![0, 1, 2],
        signal: &[1.0, 2.0, 3.0],
        groups: &[0, 0, 0],
        circ_cap: Some(&[1e9, 0.0, 3e9]),
    };
    let mut bad_alpha = vec![0.0; 3];
    neut.neutralize_signal(&bad_cap_obs, NeutralizeMode::MarketSize, &mut bad_alpha);
    assert!((bad_alpha[0] - (-1.0)).abs() <= 1e-12);
    assert!((bad_alpha[2] - 1.0).abs() <= 1e-12);

    // 5. Intra-group constant cap while global std_x > 0 -> denom <= STAT_EPSILON fallback.
    let grp = [0u16, 0, 0, 1, 1, 1];
    let sig = [1.0, 2.0, 3.0, 10.0, 20.0, 30.0];
    let grp_flat_caps = [1e9, 1e9, 1e9, 5e9, 5e9, 5e9];
    let grp_flat_obs = Observation {
        date: date(),
        members: (0..6).collect(),
        signal: &sig,
        groups: &grp,
        circ_cap: Some(&grp_flat_caps),
    };
    let mut grp_flat_alpha = vec![0.0; 6];
    neut.neutralize_signal(
        &grp_flat_obs,
        NeutralizeMode::SectorSize,
        &mut grp_flat_alpha,
    );
    for (a, e) in grp_flat_alpha
        .iter()
        .zip([-1.0, 0.0, 1.0, -10.0, 0.0, 10.0])
    {
        assert!((a - e).abs() <= 1e-12);
    }

    // 6. project_weights early-return paths: None, missing cap, flat cap, and zero free z variance.
    let mut w_none = [0.5, -0.2, 0.1];
    neut.project_weights(&bad_cap_obs, NeutralizeMode::None, &mut w_none, None);
    assert_eq!(w_none, [0.5, -0.2, 0.1]);

    let missing_cap_obs = Observation {
        date: date(),
        members: vec![0, 1, 2],
        signal: &[1.0, 2.0, 3.0],
        groups: &[0, 0, 0],
        circ_cap: None,
    };
    let mut w_miss = [1.0, 2.0, 3.0];
    neut.project_weights(
        &missing_cap_obs,
        NeutralizeMode::MarketSize,
        &mut w_miss,
        None,
    );
    for (a, e) in w_miss.iter().zip([-1.0, 0.0, 1.0]) {
        assert!((a - e).abs() <= 1e-12);
    }

    let flat_cap_obs = Observation {
        date: date(),
        members: vec![0, 1, 2],
        signal: &[1.0, 2.0, 3.0],
        groups: &[0, 0, 0],
        circ_cap: Some(&[2e9, 2e9, 2e9]),
    };
    let mut w_flat = [1.0, 2.0, 3.0];
    neut.project_weights(&flat_cap_obs, NeutralizeMode::MarketSize, &mut w_flat, None);
    for (a, e) in w_flat.iter().zip([-1.0, 0.0, 1.0]) {
        assert!((a - e).abs() <= 1e-12);
    }

    let mut w_grp_flat = [0.2, -0.1, 0.0, 0.3, -0.1, -0.2];
    let capped_some = [true, false, false, true, false, false];
    neut.project_weights(
        &grp_flat_obs,
        NeutralizeMode::SectorSize,
        &mut w_grp_flat,
        Some(&capped_some),
    );
    assert_eq!(w_grp_flat[0], 0.2);
    assert_eq!(w_grp_flat[3], 0.3);
    assert!(w_grp_flat[..3].iter().sum::<f64>().abs() <= STAT_EPSILON);
    assert!(w_grp_flat[3..].iter().sum::<f64>().abs() <= STAT_EPSILON);
}
