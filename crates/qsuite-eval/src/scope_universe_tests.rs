use super::*;
use qsuite_factor::UniverseMask;
use std::collections::BTreeSet;

fn parent() -> EvalConfig {
    let mut config = EvalConfig::new("2024-01-02".parse().unwrap());
    config.universe = UniverseSpec::AllStock;
    config.benchmark = Some("000300.SH".parse().unwrap());
    config.neutralize = Some(NeutralizeMode::None);
    config
}

#[test]
fn scoped_windows_do_not_alias_parent_native_index_or_other_constituent_revisions() {
    let no_scope = parent();
    let mut raw = serde_json::to_value(&no_scope).unwrap();
    assert!(raw.get("scope_universe").is_none());
    raw["scope_universe"] = serde_json::Value::Null;
    let explicit_null: EvalConfig = serde_json::from_value(raw).unwrap();
    let keys = |config: &EvalConfig, revision: &[u8]| {
        let mut view = EvalContext::fingerprint_fixture(config);
        view.manifest_id = qsuite_data_engine::ManifestId::digest(revision);
        let ctx = EvalContext(&view);
        let eval = ctx.base_eval_config_hash(config);
        assert_eq!(eval, seed_config_hash(&view, config).unwrap());
        let fingerprint = FingerprintConfig::default();
        let fp = ctx.fingerprint_config_hash(config, &fingerprint);
        if config.scope_universe.is_some() {
            assert_eq!(fp, fingerprint.scoped_window_hash(&eval));
            let longer = FingerprintConfig {
                sample_days: fingerprint.sample_days + 1,
                ..fingerprint
            };
            assert_ne!(fp, longer.scoped_window_hash(&eval));
        }
        [eval, fp, ctx.panel_cache_scope(config)]
    };
    let plain = keys(&no_scope, b"a");
    assert_eq!(plain, keys(&explicit_null, b"a"));
    let mut config = parent();
    config.scope_universe = Some("000906.SH".parse().unwrap());
    let csi800 = keys(&config, b"a");
    let revised = keys(&config, b"b");
    assert_eq!(config.sample_universe(), "all-stock&000906.SH");
    config.scope_universe = Some("000852.SH".parse().unwrap());
    let csi1000 = keys(&config, b"a");
    config.universe = "000852.SH".parse().unwrap();
    assert!(config.validate_mode().is_err());
    config.scope_universe = None;
    let native = keys(&config, b"a");
    for i in 0..3 {
        let distinct = [&plain[i], &csi800[i], &csi1000[i], &native[i], &revised[i]];
        assert_eq!(distinct.into_iter().collect::<BTreeSet<_>>().len(), 5);
    }
}

#[test]
fn formula_keeps_parent_axis_and_correlation_filters_the_observation_day_only() {
    let mut config = parent();
    let mut view = EvalContext::fingerprint_fixture(&config);
    let expression = FactorSpec::parse_toml("[steps]\noutput = 'cs_rank(close)'").unwrap();
    let checked = check_factor(&expression).unwrap();
    let original = EvalContext(&view)
        .evaluate_factor_signal(&checked)
        .unwrap()
        .0;
    config.scope_universe = Some("000906.SH".parse().unwrap());
    assert!(EvalContext(&view).check_projection_config(&config).is_err());
    view.sim_context.as_mut().unwrap().scope_universe = config.scope_universe;
    assert!(EvalContext(&view).check_projection_config(&config).is_err());
    let width = view.mask.cols();
    let mut included = vec![false; view.mask.rows() * width];
    included[..3].fill(true);
    included[width + 1..width + 4].fill(true);
    view.scope_mask = Some(UniverseMask::new(view.mask.rows(), width, included).unwrap());
    let ctx = EvalContext(&view);
    ctx.check_projection_config(&config).unwrap();
    let scoped = ctx.evaluate_factor_signal(&checked).unwrap().0;
    assert_eq!(
        original.iter().map(|v| v.to_bits()).collect::<Vec<_>>(),
        scoped.iter().map(|v| v.to_bits()).collect::<Vec<_>>()
    );
    assert_eq!(ctx.observation_mask_count(0), 3);
    let mut projection = CorrelationGrid::new(&view)
        .projector(&view, &config)
        .unwrap();
    let a = [1., 2., 3., 4., 5.];
    let b = [1., 2., 3., 1e30, -1e30];
    let (members, values) = projection.project(0, &a).unwrap();
    assert_eq!(members, [0, 1, 2]);
    let expected = values.to_vec();
    assert_eq!(projection.project(0, &b).unwrap().1, expected);
    assert_eq!(projection.project(1, &a).unwrap().0, [1, 2, 3]);
    let prices = &view.prices;
    let matrix = a.repeat(view.obs_dates.len());
    let sample = ctx.build_sample_from_values(&matrix, 0).unwrap();
    assert_eq!(sample.observations[0].members, [0, 1, 2]);
    assert_eq!(sample.price(1, 0), prices[1][0]);
}
