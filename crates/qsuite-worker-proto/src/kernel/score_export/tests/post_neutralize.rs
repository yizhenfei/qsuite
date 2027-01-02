use super::*;
use qsuite_combine::{
    CombineModelKind, FeaturePreprocess, PostNeutralizeConfig, PostNeutralizeStyle,
};
use qsuite_eval::UniverseSpec;
use std::collections::HashSet;

#[test]
fn size_and_joint_match_export_and_replay() {
    for style in [PostNeutralizeStyle::Size, PostNeutralizeStyle::VolSize] {
        assert_post_neutralize_export(style);
    }
}

#[test]
fn cache_and_wire_identity_separate_styles_controls_strength_and_window() {
    let date = "2020-01-01".parse().unwrap();
    let index = "000300.SH".parse().unwrap();
    let mut digests = HashSet::new();
    let mut wire = HashSet::new();
    for raw in [
        r#"{"style":"vol","controls":"sector","strength":0.5}"#,
        r#"{"style":"size","strength":0.5}"#,
        r#"{"style":"vol_size","strength":0.5}"#,
        r#"{"style":"vol_size","strength":0.5,"controls":"none"}"#,
        r#"{"style":"vol_size","strength":1}"#,
        r#"{"style":"vol_size","strength":0.5,"lookback_days":60}"#,
    ] {
        let cfg: PostNeutralizeConfig = serde_json::from_str(raw).unwrap();
        let key = BacktestSignalKey::for_combine(
            "manifest".into(),
            date,
            date,
            CombineModelKind::Linear,
            FeaturePreprocess::CsRank,
            None,
            None,
            Some(&cfg),
            None,
            None,
            &UniverseSpec::AllStock,
            index,
            0,
            &[],
            &[],
            &[],
            &[],
            None,
            &[],
            "model",
        );
        assert!(digests.insert(key.source_digest), "{raw}");
        let mut source = WireFactorSource::Combine {
            model_kind: CombineModelKind::Linear,
            preprocess: FeaturePreprocess::CsRank,
            sampling: None,
            signal_ema_halflife: None,
            feature_neutralize: None,
            post_neutralize: Some(cfg.clone()),
            winsor_clip_sigma: None,
            train_universe: UniverseSpec::AllStock,
            train_benchmark: index,
            train_min_list_days: 0,
            input_exprs: vec![],
            extra_exprs: vec![],
            ts_norm_window: None,
            ts_zscore_col_indices: vec![],
            leg_sources: vec![],
            model_sha256: "model".into(),
            model_blob: crate::BlobRef { offset: 0, len: 0 },
        };
        source.validate_combine_projection().unwrap();
        let mut h = Sha256::new();
        source.feed_identity(&mut h, &UniverseSpec::AllStock, Some(index), 0);
        assert!(wire.insert(h.finalize()), "{raw}");
        if let WireFactorSource::Combine { train_universe, .. } = &mut source {
            *train_universe = UniverseSpec::AllEtf;
        }
        assert_eq!(
            source.validate_combine_projection().is_err(),
            cfg.style.has_size()
        );
    }
}
