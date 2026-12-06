use super::*;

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
    let hash = fingerprint(&config, &params);
    assert_eq!(hash.len(), 64);
    assert!(
        hash.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    );
    let reversed = params.into_iter().rev().collect();
    config.truncation = -0.0;
    assert_eq!(fingerprint(&config, &reversed), hash);
    config.data_latest_date = config.end_date;
    assert_ne!(fingerprint(&config, &reversed), hash);
}
