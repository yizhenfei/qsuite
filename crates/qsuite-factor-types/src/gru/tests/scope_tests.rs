use super::*;
use crate::combine::PredictScope;

#[test]
fn scope_universe_search_and_identity_preserve_legacy_absence() {
    let mut cfg: GruMineConfig = toml::from_str(CONFIG).unwrap();
    cfg.eval.universe = "all-stock".into();
    let eval = cfg.eval.to_eval_config().unwrap();
    let legacy = cfg.train_config([0; 9]);
    let hash = |train: &GruTrainConfig| {
        train
            .spec_hash(
                &["factor"],
                &eval,
                eval.end.unwrap(),
                eval.end.unwrap(),
                "snapshot",
            )
            .unwrap()
    };
    let mut json = serde_json::to_value(&legacy).unwrap();
    assert!(json.get("scope_universe").is_none());
    json["scope_universe"] = serde_json::Value::Null;
    assert_eq!(hash(&legacy), hash(&serde_json::from_value(json).unwrap()));
    cfg.walk_forward.scope_universe = Some("000852.SH".into());
    let scoped_search = cfg.config_hash().unwrap();
    let scope = cfg.train_config([0; 9]);
    assert_ne!(hash(&scope), hash(&legacy));
    cfg.walk_forward.predict_scope = Some(PredictScope::Filtered);
    assert_eq!(hash(&scope), hash(&cfg.train_config([0; 9])));
    assert_eq!(scoped_search, cfg.config_hash().unwrap());
    cfg.walk_forward.predict_scope = Some(PredictScope::All);
    assert_ne!(scoped_search, cfg.config_hash().unwrap());
    let all = cfg.train_config([0; 9]);
    assert_ne!(hash(&scope), hash(&all));
    cfg.walk_forward.scope_universe = Some("000906.SH".into());
    assert_ne!(hash(&all), hash(&cfg.train_config([0; 9])));
    assert_eq!(
        all.walk_forward().scope_universe.as_deref(),
        Some("000852.SH")
    );
    assert_eq!(
        all.walk_forward().sampling().unwrap().predict_scope,
        PredictScope::All
    );
}
