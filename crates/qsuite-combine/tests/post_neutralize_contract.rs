use qsuite_combine::{
    CombineConfig, LinearMethod, LinearTrainParams, PostNeutralizeConfig,
    PostNeutralizeControls::{None as NoControls, Sector, SectorSize},
    PostNeutralizeStyle::{Size, Vol, VolSize},
    combine_fields_for_projection, combine_inference_warmup_for_projection,
};
use qsuite_eval::UniverseSpec;
use qsuite_factor::BuiltinField::{AdjClose, CircCap};
use serde_json::json;
use std::collections::HashSet;

#[test]
fn post_neutralize_defaults_and_field_dependencies_match_each_target() {
    for (style, defaults, warmup) in [
        (Vol, SectorSize, 20),
        (Size, Sector, 0),
        (VolSize, Sector, 20),
    ] {
        let value = json!({"style":style,"strength":0.8});
        let pn: PostNeutralizeConfig = serde_json::from_value(value).unwrap();
        assert_eq!(pn.controls, defaults);
        assert_eq!(pn.lookback_days, 20);
        assert_eq!(pn.warmup_days(), warmup);
        assert_eq!(
            pn.validate_for_universe(&UniverseSpec::AllEtf).is_err(),
            style.has_size()
        );
        let canon = json!({"style":style,"strength":0.8,"lookback_days":20,"controls":defaults});
        assert_eq!(serde_json::to_value(&pn).unwrap(), canon);
        assert_eq!(
            serde_json::from_value::<PostNeutralizeConfig>(canon).unwrap(),
            pn
        );
        for controls in [Sector, SectorSize, NoControls] {
            let p = PostNeutralizeConfig {
                controls,
                ..pn.clone()
            };
            if style.has_size() && controls == SectorSize {
                assert!(
                    p.validate()
                        .unwrap_err()
                        .to_string()
                        .contains("sector_size")
                );
                continue;
            }
            p.validate().unwrap();
            let fields = combine_fields_for_projection(&[], Some(&p), None);
            assert_eq!(fields.contains(&AdjClose), style.has_vol());
            assert_eq!(
                fields.contains(&CircCap),
                style.has_size() || controls == SectorSize
            );
            assert_eq!(
                combine_inference_warmup_for_projection(&[], &[], None, Some(&p)),
                warmup
            );
        }
    }
}

#[test]
fn post_neutralize_canonical_config_distinguishes_all_effective_settings() {
    for linear in [
        None,
        Some(LinearTrainParams {
            method: LinearMethod::EqualRank,
            ..Default::default()
        }),
    ] {
        let mut keys = HashSet::new();
        for value in [
            json!({"style":"vol","strength":0.6}),
            json!({"style":"vol","strength":0.6,"controls":"sector"}),
            json!({"style":"size","strength":0.6}),
            json!({"style":"vol_size","strength":0.6}),
            json!({"style":"vol_size","strength":0.6,"controls":"none"}),
            json!({"style":"vol_size","strength":0.6,"lookback_days":60}),
            json!({"style":"vol_size","strength":1}),
        ] {
            let cfg = CombineConfig {
                linear: linear.clone(),
                post_neutralize: Some(serde_json::from_value(value.clone()).unwrap()),
                ..Default::default()
            };
            cfg.validate().unwrap();
            let key = cfg.canonical_dedup_key().unwrap();
            let explicit: CombineConfig =
                serde_json::from_value(serde_json::to_value(&cfg).unwrap()).unwrap();
            assert_eq!(key, explicit.canonical_dedup_key().unwrap());
            assert!(keys.insert(key), "{value}");
        }
    }
}
