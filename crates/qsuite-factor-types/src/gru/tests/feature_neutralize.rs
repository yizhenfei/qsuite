use super::*;
use serde_json::json;

#[test]
fn search_inherits_neutralization_in_every_candidate_and_hash() {
    let mut search: GruMineConfig = toml::from_str(CONFIG).unwrap();
    let eval = search.eval.to_eval_config().unwrap();
    let hash = |cfg: &GruMineConfig| {
        let train = cfg.train_config([0; 9]);
        let end = eval.end.unwrap();
        let slices = [GruSlice {
            slice_seq: 0,
            effective_date: eval.start,
            extra_indices: vec![0],
        }];
        (
            cfg.config_hash().unwrap(),
            train
                .spec_hash_with_slices(&["factor"], &slices, &eval, end, end, "manifest")
                .unwrap(),
        )
    };
    let legacy = hash(&search);
    let mut raw = serde_json::to_value(&search).unwrap();
    assert!(raw["walk_forward"].get("feature_neutralize").is_none());
    raw["walk_forward"]["feature_neutralize"] = json!(null);
    assert_eq!(hash(&serde_json::from_value(raw).unwrap()), legacy);
    search.walk_forward.feature_neutralize =
        Some(serde_json::from_value(json!({"mode":"cne5","cne5_styles":["bp","size"]})).unwrap());
    let enabled = hash(&search);
    assert_ne!(legacy.0, enabled.0);
    assert_ne!(legacy.1, enabled.1);
    for choices in [[0; 9], [1, 1, 0, 0, 0, 0, 1, 0, 1]] {
        let train = search.train_config(choices);
        assert_eq!(
            train.feature_neutralize,
            search.walk_forward.feature_neutralize
        );
        assert_eq!(
            train.walk_forward().projection().feature_neutralize,
            train.feature_neutralize
        );
    }
    let roundtrip: GruMineConfig = toml::from_str(&format!(
        r#"{CONFIG}
[walk_forward.feature_neutralize]
mode = "cne5"
cne5_styles = ["size", "bp"]"#
    ))
    .unwrap();
    assert_eq!(hash(&roundtrip), enabled);
    search.walk_forward.feature_neutralize = Some(FeatureNeutralizeConfig {
        mode: "cne5".into(),
        controls: Some("sector".into()),
        cne5_styles: Some(vec!["size".into(), "bp".into()]),
    });
    assert_eq!(hash(&search), enabled);
    search
        .walk_forward
        .feature_neutralize
        .as_mut()
        .unwrap()
        .controls = Some("none".into());
    let changed = hash(&search);
    assert_ne!(changed.0, enabled.0);
    assert_ne!(changed.1, enabled.1);
    search.eval.universe = "all-etf".into();
    assert!(
        search
            .validate()
            .unwrap_err()
            .to_string()
            .contains("all-etf")
    );
    let etf = search.eval.to_eval_config().unwrap();
    assert!(
        search
            .train_config([0; 9])
            .spec_hash(&[], &etf, eval.start, eval.start, "snapshot")
            .unwrap_err()
            .to_string()
            .contains("all-etf")
    );
    search.eval.universe = "all-stock".into();
    search.walk_forward.preprocess = FeaturePreprocess::TsZscore;
    assert!(
        search
            .validate()
            .unwrap_err()
            .to_string()
            .contains("preprocess=ts_zscore")
    );
}
