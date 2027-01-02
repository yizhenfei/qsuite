use super::model_tests::{Fixture, gru_source};
use super::*;
use qsuite_eval::UniverseSpec;
use qsuite_factor_types::combine::FeatureNeutralizeConfig;
use serde_json::json;

fn fixture() -> Fixture {
    let mut fixture = Fixture::with_width(36);
    let industries = (0..36)
        .map(|i| qsuite_core::SecurityIndustry {
            security_id: format!("600{i:03}.SH").parse().unwrap(),
            in_date: fixture.dates[0],
            out_date: None,
            sector: "银行".into(),
            industry: "银行".into(),
            subindustry: "银行".into(),
        })
        .collect::<Vec<_>>();
    fixture
        .store
        .publish_security_industry(&industries)
        .unwrap();
    fixture.manifest = fixture.store.current_manifest_id().unwrap().unwrap();
    fixture
}

fn set_feature(source: &mut WireFactorSource, feature: serde_json::Value) {
    let slot = match source {
        WireFactorSource::Combine {
            feature_neutralize, ..
        } => feature_neutralize,
        WireFactorSource::Gru { gru_config, .. } => &mut gru_config.feature_neutralize,
        _ => panic!("expected a model"),
    };
    *slot = serde_json::from_value(feature).unwrap();
}

#[test]
fn feature_neutralize_replay_and_export_share_config_with_cache_isolation() {
    let fixture = fixture();
    let cache = Arc::new(BacktestSignalCache::default());
    for (mut source, bytes) in [fixture.linear(Some(3.0)), gru_source(&fixture)] {
        let (base, _, _) = fixture.resolve(&cache, &source, &bytes, (25, 40)).unwrap();
        let key = super::super::gru::corr_panel_cache_key(&source, &bytes).unwrap();
        set_feature(&mut source, json!({"mode":"sector_size"}));
        assert_ne!(
            key,
            super::super::gru::corr_panel_cache_key(&source, &bytes).unwrap()
        );
        let (scores, origin, _) = fixture.resolve(&cache, &source, &bytes, (25, 40)).unwrap();
        assert_eq!(origin, CacheOrigin::Miss);
        let day = fixture.dates[35];
        assert!(
            scores
                .slice_on(day)
                .iter()
                .zip(base.slice_on(day))
                .any(|(a, b)| a.value.to_bits() != b.value.to_bits())
        );
        fixture.check_hot(&cache, &source, &bytes, (25, 40));
        set_feature(&mut source, json!({"mode":"cne5"}));
        let error = fixture
            .resolve(&cache, &source, &bytes, (25, 40))
            .unwrap_err();
        assert!(error.to_string().to_lowercase().contains("cne5"), "{error}");
    }
}

#[test]
fn feature_neutralize_nested_wire_hash_and_budget_follow_each_leg() {
    let fixture = Fixture::new();
    let (mut root, bytes) = fixture.linear(None);
    let (child, _) = fixture.linear(None);
    let WireFactorSource::Combine { leg_sources, .. } = &mut root else {
        unreachable!()
    };
    leg_sources.push(child);
    let identity = |s: &WireFactorSource| {
        let mut hash = Sha256::new();
        s.feed_identity(&mut hash, &UniverseSpec::AllStock, None, 0);
        (
            hash.finalize(),
            super::super::gru::corr_panel_cache_key(s, &bytes).unwrap(),
        )
    };
    let original = identity(&root);
    let mut identities = HashSet::new();
    for cfg in [
        json!({"mode":"sector_size"}),
        json!({"mode":"cne5","cne5_styles":["size","bp"]}),
        json!({"mode":"cne5","cne5_styles":["bp","size"],"controls":"none"}),
        json!({"mode":"cne5"}),
    ] {
        let mut source = root.clone();
        let WireFactorSource::Combine { leg_sources, .. } = &mut source else {
            unreachable!()
        };
        set_feature(&mut leg_sources[0], cfg);
        let hash = identity(&source);
        assert_ne!(hash.0, original.0);
        assert_ne!(hash.1, original.1);
        assert!(identities.insert(hash));
        let mut dst = Vec::new();
        let rebased = source
            .rebase_blobs(&bytes, &mut dst, &mut HashMap::new())
            .unwrap();
        assert_eq!(identity(&source), identity(&rebased));
        assert!(
            estimate_factor_signal_bytes(&source, 246, 5000)
                > estimate_factor_signal_bytes(&root, 246, 5000)
        );
        let WireFactorSource::Combine { leg_sources, .. } = &mut source else {
            unreachable!()
        };
        let WireFactorSource::Combine { train_universe, .. } = &mut leg_sources[0] else {
            unreachable!()
        };
        *train_universe = UniverseSpec::AllEtf;
        assert!(source.validate_combine_projection().is_err());
    }
    assert!(
        !serde_json::to_string(&root)
            .unwrap()
            .contains("feature_neutralize")
    );
}

#[test]
fn feature_neutralize_resources_scale_with_dimension_and_shard_width() {
    let config = |value| serde_json::from_value::<FeatureNeutralizeConfig>(value).unwrap();
    let sector = config(json!({"mode":"sector_size"}));
    let five =
        config(json!({"mode":"cne5","cne5_styles":["size","resvol","liquidity","bp","momentum"]}));
    let ten = config(json!({"mode":"cne5"}));
    let demand = |cfg| FeatureDemand::estimate(cfg, 246, 5000, 50);
    let baseline = demand(None);
    assert_eq!((baseline.peak_bytes, baseline.core_millis), (0, 0));
    let small = demand(Some(&sector));
    let mid = demand(Some(&five));
    let large = demand(Some(&ten));
    assert!(small.peak_bytes < mid.peak_bytes && mid.peak_bytes < large.peak_bytes);
    assert!(small.core_millis < mid.core_millis && mid.core_millis < large.core_millis);
    assert!(large.peak_bytes <= 128 * 1024 * 1024);
    assert!(large.peak_bytes < feature_workspace_bytes(Some(&ten), 246, 5000, 200));
    let mut spec = ComputeDemandSpec::for_kind(ComputeKind::RunCombine);
    large.apply(&mut spec, 2);
    assert_eq!(
        spec.feature_millis_per_unit,
        Some(large.core_millis.div_ceil(2))
    );
    assert!(spec.min_memory_mb > 0);
}

#[test]
fn mixed_ts_windows_are_admitted_only_for_projected_streams() {
    let fixture = Fixture::new();
    let (mut source, _) = fixture.linear(None);
    let set_window = |src: &mut WireFactorSource, window| {
        let WireFactorSource::Combine {
            ts_zscore_col_indices,
            ts_norm_window,
            ..
        } = src
        else {
            unreachable!()
        };
        *ts_zscore_col_indices = vec![0];
        *ts_norm_window = Some(window);
    };
    set_window(&mut source, 120);
    assert_eq!(source.feature_bytes(246, 5000), 0);
    set_feature(&mut source, json!({"mode":"sector_size"}));
    let short = source.feature_bytes(246, 5000);
    set_window(&mut source, 240);
    let long = source.feature_bytes(246, 5000);
    assert!(long - short >= 120 * 5000 * 8);
    assert_eq!(FeatureDemand::source(&source, 246, 5000).peak_bytes, long);
    let mut cfg = qsuite_combine::CombineConfig {
        feature_neutralize: serde_json::from_value(json!({"mode":"sector_size"})).unwrap(),
        ts_zscore_factor_ids: Some(vec![1]),
        ts_norm_window: Some(120),
        ..Default::default()
    };
    assert_eq!(
        crate::kernel::feature::training_history_bytes(&cfg, 5000),
        (long - short) * 2
    );
    cfg.feature_neutralize = None;
    assert_eq!(
        crate::kernel::feature::training_history_bytes(&cfg, 5000),
        0
    );
}

#[test]
fn feature_neutralize_fixed_weights_replays_each_archived_leg_and_outer_projection() {
    let fixture = fixture();
    let cache = Arc::new(BacktestSignalCache::default());
    let (linear, mut bytes) = fixture.linear(None);
    let mut outer = qsuite_factor_types::combine::decode_fold_models_blob(&bytes).unwrap();
    for fold in &mut outer {
        fold.active_input_indices = None;
        let model = fold.linear.as_mut().unwrap();
        model.weights = vec![0.5, 0.3, 0.2];
        model.feature_means.push(0.0);
        model.feature_scales.push(1.0);
    }
    let outer = qsuite_factor_types::combine::encode_fold_models_blob(&outer).unwrap();
    let (gru, gru_bytes) = gru_source(&fixture);
    let gru = gru
        .rebase_blobs(&gru_bytes, &mut bytes, &mut HashMap::new())
        .unwrap();
    let mut source = linear.clone();
    let WireFactorSource::Combine {
        leg_sources,
        input_exprs,
        extra_exprs,
        ts_norm_window,
        ts_zscore_col_indices,
        model_blob,
        model_sha256,
        ..
    } = &mut source
    else {
        unreachable!()
    };
    input_exprs.clear();
    extra_exprs.clear();
    *ts_norm_window = None;
    ts_zscore_col_indices.clear();
    *model_sha256 = sha256_hex(&outer);
    model_blob.offset = bytes.len() as _;
    model_blob.len = outer.len() as _;
    bytes.extend(outer);
    *leg_sources = vec![
        linear,
        gru,
        WireFactorSource::Expr {
            expr_toml: "[steps]\noutput = 'close'".into(),
        },
    ];
    let (mut previous, _, _) = fixture.resolve(&cache, &source, &bytes, (25, 40)).unwrap();
    for (position, day) in [(Some(0usize), 28), (Some(1), 35), (None, 35)] {
        let target = if let Some(i) = position {
            let WireFactorSource::Combine { leg_sources, .. } = &mut source else {
                unreachable!()
            };
            &mut leg_sources[i]
        } else {
            &mut source
        };
        set_feature(target, json!({"mode":"sector_size"}));
        let (scores, origin, _) = fixture.resolve(&cache, &source, &bytes, (25, 40)).unwrap();
        assert_eq!(origin, CacheOrigin::Miss);
        assert!(
            scores
                .slice_on(fixture.dates[day])
                .iter()
                .zip(previous.slice_on(fixture.dates[day]))
                .any(|(a, b)| a.value.to_bits() != b.value.to_bits())
        );
        fixture.check_hot(&cache, &source, &bytes, (25, 40));
        previous = scores;
    }
}
