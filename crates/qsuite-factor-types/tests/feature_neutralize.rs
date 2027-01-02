use qsuite_core::cne5::STYLE_NAMES;
use qsuite_factor_types::{
    FactorSourceSpec,
    combine::{
        COMBINE_CONFIG_FIELDS, CombineConfig, FEATURE_NEUTRALIZE_VERSION, FeatureNeutralizeConfig,
        FeaturePreprocess, Projection,
    },
    eval::{EvalConfig, UniverseSpec},
    gru::GruTrainConfig,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

fn feature(value: Value) -> FeatureNeutralizeConfig {
    serde_json::from_value(value).unwrap()
}

#[test]
fn disabled_identity_matches_baseline() {
    // SHA-256 of the pre-feature serialized dedup keys, including resolved defaults.
    for (mut raw, expected) in [
        (
            json!({}),
            "62c69d54ce8a429ae8d3e33ba12f41be26167a2a3c417199897c005fbe27e0b9",
        ),
        (
            json!({"linear":{"method":"equal_rank"}}),
            "81f368fca85a8dde0020fee87c9da3a4add2463b97953c6985be14fb6c1312df",
        ),
        (
            json!({"linear":{"method":"ic_ir_linear"},"valid_window":0}),
            "2d606c87a69bfefb950aee3f577eb7fbc7beff34b0920ed3fe863492440b1e5e",
        ),
    ] {
        let legacy: CombineConfig = serde_json::from_value(raw.clone()).unwrap();
        raw["feature_neutralize"] = Value::Null;
        let off: CombineConfig = serde_json::from_value(raw).unwrap();
        assert_eq!(
            serde_json::to_string(&legacy).unwrap(),
            serde_json::to_string(&off).unwrap()
        );
        assert!(
            serde_json::to_value(&off)
                .unwrap()
                .get("feature_neutralize")
                .is_none()
        );
        for cfg in [legacy, off] {
            let key = cfg.canonical_dedup_key().unwrap();
            assert_eq!(format!("{:x}", Sha256::digest(key.as_bytes())), expected);
        }
    }
    assert!(
        Projection::from(FeaturePreprocess::CsRank)
            .feature_neutralize
            .is_none()
    );
    let date = "2025-01-02".parse().unwrap();
    let eval = EvalConfig::new(date);
    for raw in [json!({}), json!({"feature_neutralize":null})] {
        let cfg: GruTrainConfig = serde_json::from_value(raw).unwrap();
        let hash = cfg.spec_hash(&[], &eval, date, date, "manifest").unwrap();
        assert_eq!(
            hash,
            "041ec0df285cb32ba5d3e6d15496adc0a3748c4b9e9cfa09b2a388650a32196b"
        );
        assert!(
            serde_json::to_value(cfg)
                .unwrap()
                .get("feature_neutralize")
                .is_none()
        );
    }
}

#[test]
fn canonical_modes_controls_and_indices() {
    assert!(COMBINE_CONFIG_FIELDS.contains(&"feature_neutralize"));
    let sector = feature(json!({"mode":"sector_size","controls":null,"cne5_styles":null}));
    assert!(!sector.is_cne5());
    assert!(sector.controls_sector());
    assert!(sector.style_indices().is_empty());
    assert_eq!(sector.to_string(), "sector_size");
    assert_eq!(
        serde_json::to_value(sector).unwrap(),
        json!({"mode":"sector_size"})
    );

    let all = feature(json!({"mode":"cne5","controls":null,"cne5_styles":null}));
    assert!(all.is_cne5());
    assert!(all.controls_sector());
    assert_eq!(
        all.style_indices(),
        (0..STYLE_NAMES.len()).collect::<Vec<_>>()
    );
    assert_eq!(
        serde_json::to_value(&all).unwrap(),
        json!({"mode":"cne5","controls":"sector","cne5_styles":STYLE_NAMES})
    );
    let partial = feature(
        json!({"mode":"cne5","controls":"none","cne5_styles":["liquidity","size","momentum"]}),
    );
    assert!(!partial.controls_sector());
    assert_eq!(partial.style_indices(), [0, 2, 6]);
    assert_eq!(
        partial.to_string(),
        "cne5 controls=none styles=size,momentum,liquidity"
    );
    assert_eq!(
        partial.cne5_styles.unwrap(),
        ["size", "momentum", "liquidity"]
    );
}

#[test]
fn structure_errors_fail_deserialization_but_semantic_errors_reach_validation() {
    for invalid in [
        json!("cne5"),
        json!(["cne5", null, null]),
        json!({}),
        json!({"mode":null}),
        json!({"mode":true}),
        json!({"mode":"cne5","controls":1}),
        json!({"mode":"cne5","cne5_styles":"size"}),
        json!({"mode":"cne5","cne5_styles":[1]}),
        json!({"mode":"cne5","strength":1}),
        json!({"mode":"cne5","cne5_strengths":{}}),
        json!({"mode":"cne5","lookback":40}),
    ] {
        let raw = json!({"feature_neutralize":invalid});
        assert!(
            serde_json::from_value::<CombineConfig>(raw.clone()).is_err(),
            "{raw}"
        );
        assert!(
            serde_json::from_str::<GruTrainConfig>(&raw.to_string()).is_err(),
            "{raw}"
        );
    }
    for (invalid, field) in [
        (json!({"mode":"other"}), "mode"),
        (
            json!({"mode":"sector_size","controls":"sector"}),
            "controls",
        ),
        (
            json!({"mode":"sector_size","cne5_styles":["size"]}),
            "cne5_styles",
        ),
        (json!({"mode":"cne5","controls":"sector_size"}), "controls"),
        (json!({"mode":"cne5","cne5_styles":[]}), "cne5_styles"),
        (
            json!({"mode":"cne5","cne5_styles":vec!["size";11]}),
            "cne5_styles",
        ),
        (
            json!({"mode":"cne5","cne5_styles":["Size"]}),
            "cne5_styles[0]",
        ),
        (
            json!({"mode":"cne5","cne5_styles":["size","bp","size"]}),
            "cne5_styles[2]",
        ),
    ] {
        let raw = json!({"feature_neutralize":invalid});
        let cfg: CombineConfig = serde_json::from_value(raw.clone()).unwrap();
        let gru: GruTrainConfig = serde_json::from_value(raw).unwrap();
        for error in [
            cfg.validate().unwrap_err().to_string(),
            gru.validate(0).unwrap_err().to_string(),
        ] {
            assert!(
                error.contains(&format!("feature_neutralize.{field}")),
                "{error}"
            );
        }
        assert_eq!(
            serde_json::to_value(cfg).unwrap()["feature_neutralize"],
            invalid
        );
    }
}

#[test]
fn stock_universes_and_mixed_columns_remain_supported() {
    let mut raw = json!({
        "feature_neutralize":{"mode":"sector_size"},
        "extra_factor_ids":[8], "ts_zscore_factor_ids":[8],
        "post_neutralize":{"style":"vol","strength":0.8}
    });
    let mut cfg: CombineConfig = serde_json::from_value(raw.clone()).unwrap();
    let feature = cfg.feature_neutralize.as_ref().unwrap();
    for universe in ["all-stock", "000300.SH"] {
        feature.validate_universe(universe).unwrap();
        cfg.validate_for_universe(&universe.parse().unwrap())
            .unwrap();
    }
    for universe in ["all-etf", "invalid"] {
        assert!(
            feature
                .validate_universe(universe)
                .unwrap_err()
                .to_string()
                .contains(universe)
        );
    }
    assert!(
        cfg.validate_for_universe(&UniverseSpec::AllEtf)
            .unwrap_err()
            .to_string()
            .contains("feature_neutralize")
    );
    assert_eq!(cfg.projection().feature_neutralize, cfg.feature_neutralize);
    cfg.scope_universe = Some("000852.SH".into());
    cfg.validate_for_universe(&UniverseSpec::AllStock).unwrap();
    for (field, value) in [
        ("preprocess", "ts_zscore"),
        ("label_mode", "vol_scaled_return"),
    ] {
        raw[field] = json!(value);
        let invalid: CombineConfig = serde_json::from_value(raw.clone()).unwrap();
        let error = invalid.validate().unwrap_err().to_string();
        assert!(
            error.contains("feature_neutralize") && error.contains(field),
            "{error}"
        );
        raw.as_object_mut().unwrap().remove(field);
    }
}

#[test]
fn dedup_keys_include_version_and_only_effective_style_choices() {
    for raw in [
        json!({}),
        json!({"linear":{"method":"equal_rank"}}),
        json!({"linear":{"method":"ic_ir_linear"},"valid_window":0}),
        json!({"linear":{"method":"fixed_weights","weights":{"1":0.5,"2":0.5}}}),
    ] {
        let mut cfg: CombineConfig = serde_json::from_value(raw).unwrap();
        let mut key = |feature: FeatureNeutralizeConfig| {
            cfg.feature_neutralize = Some(feature);
            cfg.validate().unwrap();
            let value = cfg.canonical_dedup_key().unwrap();
            assert!(value.contains(FEATURE_NEUTRALIZE_VERSION));
            value
        };
        let defaults = key(feature(json!({"mode":"cne5"})));
        let reversed: Vec<_> = STYLE_NAMES.into_iter().rev().map(str::to_owned).collect();
        assert_eq!(
            defaults,
            key(FeatureNeutralizeConfig {
                mode: "cne5".into(),
                controls: Some("sector".into()),
                cne5_styles: Some(reversed)
            })
        );
        let subset = key(feature(json!({"mode":"cne5","cne5_styles":["bp","size"]})));
        assert_eq!(
            subset,
            key(feature(
                json!({"mode":"cne5","controls":"sector","cne5_styles":["size","bp"]})
            ))
        );
        assert_ne!(subset, defaults);
        assert_ne!(
            subset,
            key(feature(
                json!({"mode":"cne5","controls":"none","cne5_styles":["bp","size"]})
            ))
        );
        assert_ne!(defaults, key(feature(json!({"mode":"sector_size"}))));
    }
}

#[test]
fn archived_source_defaults_to_off_and_round_trips_canonical_config() {
    let mut raw = json!({"Combine":{
        "factor_id": 4,"model_kind":"linear","preprocess":"cs_zscore",
        "train_universe":"AllStock","train_benchmark":"000300.SH","train_min_list_days":60,
        "input_exprs":[],"model_blob_sha256":"a".repeat(64)
    }});
    let source: FactorSourceSpec = serde_json::from_value(raw.clone()).unwrap();
    assert_eq!(serde_json::to_value(source).unwrap(), raw);
    raw["Combine"]["feature_neutralize"] = json!({"mode":"cne5","cne5_styles":["bp","size"]});
    let source: FactorSourceSpec = serde_json::from_value(raw).unwrap();
    assert_eq!(
        serde_json::to_value(source).unwrap()["Combine"]["feature_neutralize"],
        json!({"mode":"cne5","controls":"sector","cne5_styles":["size","bp"]})
    );
}
