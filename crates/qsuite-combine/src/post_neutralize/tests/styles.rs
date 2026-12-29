use super::*;
use crate::CombineConfig;
use sha2::{Digest, Sha256};

#[test]
fn original_vol_canonical_keys_and_scores_are_stable() {
    let n = 72;
    let days = 21;
    let vols: Vec<_> = (0..n).map(|i| 0.007 + 0.0003 * i as f64).collect();
    let caps: Vec<_> = (0..n).map(|i| 1e8 + 2e7 * ((i * 13) % n) as f64).collect();
    let groups: Vec<_> = (0..n).map(|i| (i % 6) as u16).collect();
    let panel = make_panel(
        days,
        n,
        build_synthetic_prices(days, n, &vols),
        Some(caps.repeat(days)),
        groups.repeat(days),
    );
    for (raw, expected_key, expected_scores) in [
        (
            r#"{"post_neutralize":{"style":"vol","strength":0.6}}"#,
            "e8cba0b91bea7c0464f7e2e4fdb6eac4ecaf2d1d367568ae05bbf5158a9cd89c",
            "4d52f01f1a88e6ab0b2d6a9aff477bb6ba9ab24d400572a5c33cee374a0bdbe5",
        ),
        (
            r#"{"post_neutralize":{"style":"vol","strength":0.6,"controls":"none"}}"#,
            "289ab172b7df33c58c74eb1cb5aa646a12d180bfbc7013f2ac58c9842b293926",
            "25e6387ce632211ead8abc036ad4193e201171a10ef65d7fd8273c82e9f9ebdc",
        ),
    ] {
        let cfg: CombineConfig = serde_json::from_str(raw).unwrap();
        let key = cfg.canonical_dedup_key().unwrap();
        let mut row: Vec<_> = (0..n)
            .map(|i| 2.0 * vols[i] + ((i * 23) % n) as f64 * 0.03)
            .collect();
        let mut neut = PostNeutralizer::default();
        neut.apply_day(&panel, 20, cfg.post_neutralize.as_ref().unwrap(), &mut row);
        let bytes: Vec<_> = row.iter().flat_map(|x| x.to_le_bytes()).collect();
        // Captured on the original vol implementation, before introducing new styles.
        assert_eq!(format!("{:x}", Sha256::digest(key)), expected_key);
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), expected_scores);
    }
}

use PostNeutralizeControls::{None as Uncontrolled, Sector};
use PostNeutralizeStyle::{Size, Vol, VolSize};

fn config(style: PostNeutralizeStyle, controls: PostNeutralizeControls) -> PostNeutralizeConfig {
    PostNeutralizeConfig {
        style,
        controls,
        lookback_days: 20,
        strength: 1.0,
    }
}

#[test]
fn controlled_directions_shrink_together_and_preserve_each_sector() {
    let n = 120;
    let days = 22;
    // Repeated balanced cross-sections isolate the within-sector exposures.
    let sectors: Vec<_> = (0..n).map(|i| (i / 40) as u16).collect();
    let caps: Vec<_> = (0..n)
        .map(|i| (19. + (i % 40) as f64 / 16.).exp_m1())
        .collect();
    let vols: Vec<_> = (0..n)
        .map(|i| 0.010 + ((i * 13) % 40) as f64 / 2000.)
        .collect();
    let panel = make_panel(
        days,
        n,
        build_synthetic_prices(days, n, &vols),
        Some(caps.repeat(days)),
        sectors.repeat(days),
    );
    let log_caps: Vec<_> = caps.iter().map(|v| v.ln_1p() - 19. - 19.5 / 16.).collect();
    let log_vol: Vec<_> = vols.iter().map(|v| v.ln()).collect();
    let avg_vol = log_vol.iter().sum::<f64>() / n as f64;
    let log_vol: Vec<_> = log_vol.iter().map(|x| x - avg_vol).collect();
    let base: Vec<_> = (0..n)
        .map(|i| {
            log_caps[i]
                + log_vol[i] * 0.4
                + f64::from(sectors[i]) * 0.12
                + (((i * 17) % 40) as f64 / 40. - 0.5) * 0.8
        })
        .collect();
    let mut neut = PostNeutralizer::default();
    for style in [Size, VolSize, Vol] {
        let mut previous = spearman(&base, &caps).abs();
        for strength in [0.25, 0.5, 0.75, 1.0] {
            let mut row = base.clone();
            let cfg = PostNeutralizeConfig {
                strength,
                ..config(style, Sector)
            };
            neut.apply_day(&panel, 20, &cfg, &mut row);
            for (before, after) in base.chunks(40).zip(row.chunks(40)) {
                assert!((before.iter().sum::<f64>() - after.iter().sum::<f64>()).abs() < 1e-11);
            }
            if style.has_size() {
                let corr = spearman(&row, &caps).abs();
                assert!(corr < previous, "{style} {strength}: {corr} vs {previous}");
                previous = corr;
                assert!(
                    (dot(&row, &log_caps) - (1. - strength) * dot(&base, &log_caps)).abs() < 1e-10
                );
            }
            if style.has_vol() {
                assert!(
                    (dot(&row, &log_vol) - (1. - strength) * dot(&base, &log_vol)).abs() < 1e-10
                );
            }
        }
    }
}

#[test]
fn size_needs_no_prices_and_only_adjusts_eligible_names() {
    let n = 40;
    let mut sectors = vec![0; n];
    sectors[0] = MISSING_GROUP;
    sectors[1] = 1; // Singleton group.
    let mut caps: Vec<_> = (0..n).map(|i| (2. + i as f64 / 10.).exp_m1()).collect();
    caps[2] = 0.;
    caps[3] = f64::NAN;
    let mut panel = make_panel(1, n, vec![f64::NAN; n], Some(caps), sectors);
    panel.loaded.numeric.remove(&BuiltinField::AdjClose);
    let base: Vec<_> = (0..n).map(|i| i as f64).collect();
    let mut row = base.clone();
    let mut neut = PostNeutralizer::default();
    neut.apply_day(&panel, 0, &config(Size, Sector), &mut row);
    assert_eq!(row[..4], base[..4]);
    assert!(row[4..].iter().all(|x| (x - 21.5).abs() < 1e-11));
    neut.apply_day(&panel, 0, &config(Size, Uncontrolled), &mut row);
    assert_ne!(row[0].to_bits(), base[0].to_bits());

    let mut tiny = base.clone();
    tiny[30..].fill(f64::NAN);
    neut.apply_day(&panel, 0, &config(Size, Uncontrolled), &mut tiny);
    assert_eq!(tiny[..30], base[..30]);
    assert!(tiny[30..].iter().all(|x| x.is_nan()));
    let mut unchanged = base.clone();
    neut.apply_day(&panel, 0, &config(VolSize, Sector), &mut unchanged);
    assert_eq!(unchanged, base);
    panel.loaded.numeric.remove(&BuiltinField::CircCap);
    neut.apply_day(&panel, 0, &config(Size, Sector), &mut unchanged);
    assert_eq!(unchanged, base);
}

#[test]
fn joint_projection_is_causal_uses_common_support_and_drops_only_degenerate_axes() {
    let n = 60;
    let days = 22;
    let vols: Vec<_> = (0..n).map(|i| 0.01 + 0.0004 * i as f64).collect();
    let base: Vec<_> = (0..n)
        .map(|i| vols[i].ln() + ((i * 19) % n) as f64 / 100.)
        .collect();
    let mut prices = build_synthetic_prices(days, n, &vols);
    prices[7 * n] = f64::NAN;
    let mut neut = PostNeutralizer::default();
    for degenerate_size in [true, false] {
        // ln(1+cap) is constant or affine in log(vol), up to roundoff.
        let caps: Vec<_> = vols
            .iter()
            .map(|v| if degenerate_size { 1e9 } else { v * 1e10 - 1. })
            .collect();
        let mut caps = caps.repeat(days);
        caps[20 * n + 1] = f64::NAN;
        let mut closes = prices.clone();
        let mut groups = vec![0; days * n];
        let panel = make_panel(days, n, closes.clone(), Some(caps.clone()), groups.clone());
        let mut joint = base.clone();
        neut.apply_day(&panel, 20, &config(VolSize, Sector), &mut joint);
        assert_eq!(joint[..2], base[..2]);
        assert_ne!(joint[2].to_bits(), base[2].to_bits());
        let mut single = base.clone();
        single[..2].fill(f64::NAN);
        neut.apply_day(
            &panel,
            20,
            &config(if degenerate_size { Vol } else { Size }, Sector),
            &mut single,
        );
        assert_eq!(single[2..], joint[2..]);

        caps[21 * n..].fill(0.);
        closes[21 * n..].fill(f64::NAN);
        groups[21 * n..].fill(MISSING_GROUP);
        let changed = make_panel(days, n, closes, Some(caps), groups);
        let mut replayed = base.clone();
        neut.apply_day(&changed, 20, &config(VolSize, Sector), &mut replayed);
        assert_eq!(joint, replayed);
    }
}

#[test]
fn directions_that_are_constant_within_each_sector_are_skipped() {
    let n = 60;
    let caps = (0..n).map(|i| if i % 2 == 0 { 1e9 } else { 2e9 }).collect();
    let groups = (0..n).map(|i| (i % 2) as u16).collect();
    let panel = make_panel(1, n, vec![1.; n], Some(caps), groups);
    let base: Vec<_> = (0..n).map(|i| i as f64).collect();
    let mut row = base.clone();
    PostNeutralizer::default().apply_day(&panel, 0, &config(Size, Sector), &mut row);
    assert_eq!(row, base);
}
