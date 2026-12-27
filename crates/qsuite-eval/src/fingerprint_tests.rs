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
        fee_bps: 0.0,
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
    legacy.as_object_mut().unwrap().remove("fee_bps");
    let legacy: EvalSummaryConfig = serde_json::from_value(legacy).unwrap();
    assert_eq!(legacy.benchmark, "000300.SH");
    assert_eq!(legacy.fee_bps, 0.0);
    assert_eq!(fingerprint(&legacy, &reversed, &manifest_v1, None), hash);
}

#[test]
fn fee_bps_zero_preserves_legacy_eval_v4_hash_and_positive_fee_isolates_with_tag() {
    let date = "2024-01-02".parse().unwrap();
    let mut summary = EvalSummaryConfig {
        start_date: date,
        end_date: "2024-01-03".parse().unwrap(),
        data_latest_date: date,
        trading_days: 2,
        warmup_days: 0,
        universe: "all-stock".into(),
        benchmark: "000300.SH".into(),
        min_list_days: 60,
        neutralize: NeutralizeMode::Sector,
        exec_price: ExecPriceMode::Open,
        fee_bps: 0.0,
        truncation: 0.08,
        decay: 0,
        booksize: 10_000_000.0,
        ic_horizon: 1,
        quantiles: true,
    };
    let params = BTreeMap::new();
    let manifest = "a".repeat(64);
    let legacy_base = (
        "eval_v4",
        manifest.as_str(),
        summary.start_date.to_string(),
        summary.end_date.to_string(),
        summary.data_latest_date.to_string(),
        &summary.universe,
        &summary.benchmark,
        summary.min_list_days,
        summary.neutralize,
        summary.exec_price,
        summary.truncation.abs().to_bits(),
        summary.decay,
        summary.booksize.to_bits(),
        summary.ic_horizon,
        summary.quantiles,
        &params,
    );
    let expected_legacy_no_extra = format!(
        "{:x}",
        Sha256::digest(serde_json::to_vec(&legacy_base).unwrap())
    );
    let head = qsuite_factor_types::eval::HeadEvalSpec {
        horizon: 10,
        head_quantile: 0.05,
    };
    let expected_legacy_with_extra = format!(
        "{:x}",
        Sha256::digest(
            serde_json::to_vec(&(
                &legacy_base,
                Some((head.horizon, head.head_quantile.to_bits())),
                Some(242.0_f64.to_bits()),
            ))
            .unwrap()
        )
    );

    // 0.0 and -0.0 are byte-identical to legacy eval_v4 (both with and without extra).
    for zero in [0.0, -0.0] {
        summary.fee_bps = zero;
        assert_eq!(
            fingerprint(&summary, &params, &manifest, None),
            expected_legacy_no_extra
        );
        assert_eq!(
            fingerprint(
                &summary,
                &params,
                &manifest,
                Some((Some(head), Some(242.0)))
            ),
            expected_legacy_with_extra
        );
    }

    // Positive fee_bps uses the explicit `eval_v4_fee` tagged tuple and isolates cleanly.
    summary.fee_bps = 15.0;
    let h15_plain = fingerprint(&summary, &params, &manifest, None);
    let h15_extra = fingerprint(
        &summary,
        &params,
        &manifest,
        Some((Some(head), Some(242.0))),
    );
    summary.fee_bps = 7.5;
    let h75_plain = fingerprint(&summary, &params, &manifest, None);
    assert_ne!(h15_plain, expected_legacy_no_extra);
    assert_ne!(h15_extra, expected_legacy_with_extra);
    assert_ne!(h15_plain, h15_extra);
    assert_ne!(h15_plain, h75_plain);
}
