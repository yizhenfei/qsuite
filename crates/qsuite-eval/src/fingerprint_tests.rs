use super::*;

#[test]
fn benchmark_resolution_links_index_universes_and_allows_overrides() {
    let mut config = EvalConfig::new("2024-01-02".parse().unwrap());
    for (universe, linked) in [
        ("000905.SH", "000905.SH"),
        ("all-stock", "000300.SH"),
        ("all-etf", "000300.SH"),
    ] {
        config.universe = universe.parse().unwrap();
        config.benchmark = None;
        assert_eq!(config.resolved_benchmark().to_string(), linked);
        config.benchmark = Some("000852.SH".parse().unwrap());
        assert_eq!(config.resolved_benchmark().to_string(), "000852.SH");
    }
}

#[test]
fn hash_canonicalizes_zero_and_parameter_order_and_tracks_the_watermark() {
    let date = "2024-01-02".parse().unwrap();
    let mut config = EvalSummaryConfig {
        start_date: date,
        end_date: "2024-01-03".parse().unwrap(),
        data_latest_date: date,
        trading_days: 1,
        warmup_days: 0,
        universe: "all-stock".into(),
        benchmark: qsuite_factor::DEFAULT_BENCHMARK_INDEX.to_string(),
        min_list_days: 60,
        neutralize: NeutralizeMode::Market,
        exec_price: ExecPriceMode::Open,
        truncation: 0.0,
        decay: 0,
        booksize: 100.0,
        ic_horizon: 1,
        quantiles: true,
    };
    let mut params = BTreeMap::new();
    params.insert("z".into(), serde_json::json!(3));
    params.insert("a".into(), serde_json::json!(2.5));
    let manifest_v1 = "a".repeat(64);
    let manifest_v2 = "b".repeat(64);
    let hash = fingerprint(&config, &params, &manifest_v1, None);
    assert_eq!(hash.len(), 64);
    assert!(
        hash.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    );
    let reversed = params.into_iter().rev().collect();
    config.truncation = -0.0;
    assert_eq!(fingerprint(&config, &reversed, &manifest_v1, None), hash);
    assert_ne!(fingerprint(&config, &reversed, &manifest_v2, None), hash);
    config.data_latest_date = config.end_date;
    assert_ne!(fingerprint(&config, &reversed, &manifest_v1, None), hash);
    config.data_latest_date = date;
    config.benchmark = "000905.SH".into();
    assert_ne!(fingerprint(&config, &reversed, &manifest_v1, None), hash);

    let mut legacy = serde_json::to_value(config).unwrap();
    legacy.as_object_mut().unwrap().remove("benchmark");
    let legacy: EvalSummaryConfig = serde_json::from_value(legacy).unwrap();
    assert_eq!(legacy.benchmark, "000300.SH");
    assert_eq!(fingerprint(&legacy, &reversed, &manifest_v1, None), hash);
}
