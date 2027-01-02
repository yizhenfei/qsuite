use super::source_spec_version_hash;
use qsuite_factor_types::{
    BlobSha256, FactorSourceSpec,
    combine::{CombineConfig, CombineModelKind, FeaturePreprocess, PredictScope},
    gru::GruTrainConfig,
};

#[test]
fn scope_universe_versions_include_projection_and_nested_legs_even_for_equal_blobs() {
    let sha = "a".repeat(64);
    let combine = |scope: Option<&str>, predict_scope, leg_sources| FactorSourceSpec::Combine {
        factor_id: 1,
        model_kind: CombineModelKind::Linear,
        preprocess: FeaturePreprocess::CsRank,
        sampling: CombineConfig {
            scope_universe: scope.map(str::to_owned),
            predict_scope,
            ..Default::default()
        }
        .sampling(),
        signal_ema_halflife: None,
        post_neutralize: None,
        feature_neutralize: None,
        winsor_clip_sigma: None,
        train_universe: scope.unwrap_or("all-stock").parse().unwrap(),
        train_benchmark: "000300.SH".parse().unwrap(),
        train_min_list_days: 60,
        input_exprs: vec![],
        extra_exprs: vec![],
        ts_norm_window: None,
        ts_zscore_col_indices: vec![],
        leg_sources,
        model_blob_sha256: BlobSha256::new(&sha).unwrap(),
    };
    let gru = |scope: &str| FactorSourceSpec::Gru {
        factor_id: 2,
        spec_hash: "model".into(),
        train_universe: scope.parse().unwrap(),
        train_benchmark: "000300.SH".parse().unwrap(),
        train_min_list_days: 60,
        gru_config: GruTrainConfig {
            scope_universe: Some(scope.into()),
            ..Default::default()
        },
        extra_factors: vec![],
        model_blob_sha256: BlobSha256::new(&sha).unwrap(),
    };
    let version = |s| source_spec_version_hash(&s, "expr");
    let large = Some("000906.SH");
    assert_eq!(version(combine(None, None, vec![])), sha);
    let filtered = version(combine(large, None, vec![]));
    assert_ne!(filtered, sha);
    assert_eq!(
        filtered,
        version(combine(large, Some(PredictScope::Filtered), vec![]))
    );
    assert_ne!(
        filtered,
        version(combine(large, Some(PredictScope::All), vec![]))
    );
    assert_ne!(filtered, version(combine(Some("000852.SH"), None, vec![])));
    assert_ne!(version(gru("000852.SH")), version(gru("000906.SH")));
    let parent = |scope| combine(None, None, vec![combine(large, None, vec![]), gru(scope)]);
    assert_ne!(version(parent("000852.SH")), version(parent("000906.SH")));
}
