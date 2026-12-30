use qsuite_mining::{MineConfig, QualityGateConfig};

const BASE: &str = r#"
[llm]
endpoint = "https://example.invalid/v1"
model = "offline"
[eval]
start_date = "2024-01-02"
[quality_gate]
"#;

#[test]
fn period_switches_round_trip_in_mining_snapshots() {
    let base = MineConfig::parse_toml(BASE).unwrap();
    let snapshot = format!(
        "{BASE}
min_ic_periods = false
min_positive_year_ratio = false
max_single_year_pnl_share = false
min_positive_month_ratio = 0.65
max_single_month_pnl_share = 0.35"
    );
    let cfg = MineConfig::parse_toml(&snapshot).unwrap();
    assert_eq!(
        cfg.quality_gate,
        QualityGateConfig {
            min_ic_periods: None,
            min_positive_year_ratio: None,
            max_single_year_pnl_share: None,
            min_positive_month_ratio: Some(0.65),
            max_single_month_pnl_share: Some(0.35),
            ..Default::default()
        }
    );
    let encoded = toml::to_string(&cfg).unwrap();
    assert_eq!(
        MineConfig::parse_toml(&encoded).unwrap().config_hash(),
        cfg.config_hash()
    );
    assert_ne!(cfg.config_hash(), base.config_hash());
    let off = MineConfig::parse_toml(&format!(
        "{BASE}min_positive_month_ratio=false\nmax_single_month_pnl_share=false"
    ))
    .unwrap();
    assert_eq!(off.config_hash(), base.config_hash());
    for invalid in [
        "min_ic_periods=true",
        "min_ic_periods=-1",
        "min_positive_month_ratio=nan",
        "max_single_month_pnl_share=1.1",
        "min_positive_year_ratio=inf",
    ] {
        assert!(
            MineConfig::parse_toml(&format!("{BASE}{invalid}")).is_err(),
            "{invalid}"
        );
    }
}
