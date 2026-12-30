use super::*;

#[test]
fn create_and_update_preserve_explicit_null_zero_and_inheritance() {
    let mock = MockServer::new();
    let (_, created) = mock.run_ok(
        &[
            "mining-arena",
            "create",
            "--name",
            "monthly",
            "--universe",
            "all-stock",
            "--benchmark",
            "000300.SH",
            "--start-date",
            "2023-01-01",
            "--end-date",
            "2023-12-31",
            "--clear-min-ic-periods",
            "--min-positive-year-ratio",
            "null",
            "--max-single-year-pnl-share",
            "inherit",
            "--min-positive-month-ratio",
            "0",
            "--max-single-month-pnl-share",
            "0.5",
        ],
        "POST /mining-arenas",
        json!({"id":7}),
    );
    assert_eq!(created.get("min_ic_periods"), Some(&Value::Null));
    assert_eq!(created.get("min_positive_year_ratio"), Some(&Value::Null));
    assert!(created.get("max_single_year_pnl_share").is_none());
    assert_eq!(created["min_positive_month_ratio"], 0);
    assert_eq!(created["max_single_month_pnl_share"], 0.5);
    let (_, updated) = mock.run_ok(
        &[
            "mining-arena",
            "update",
            "7",
            "--min-ic-periods",
            "25",
            "--min-positive-year-ratio",
            "inherit",
            "--max-single-year-pnl-share",
            "1",
            "--clear-min-positive-month-ratio",
            "--clear-max-single-month-pnl-share",
        ],
        "PUT /mining-arenas/7",
        json!({"id": 7}),
    );
    assert_eq!(
        updated,
        json!({
            "min_ic_periods": 25,
            "min_positive_year_ratio": "inherit",
            "max_single_year_pnl_share": 1,
            "min_positive_month_ratio": null,
            "max_single_month_pnl_share": null
        })
    );
}

#[test]
fn invalid_gate_values_or_conflicts_fail_before_network_access() {
    let mock = MockServer::new();
    for args in [
        vec!["--min-ic-periods", "1.5"],
        vec!["--min-positive-year-ratio", "NaN"],
        vec!["--min-positive-month-ratio", "1.01"],
        vec!["--max-single-year-pnl-share", "-0.1"],
        vec!["--min-ic-periods", "1", "--clear-min-ic-periods"],
    ] {
        let out = mock
            .base_cli()
            .args(["mining-arena", "update", "7"])
            .args(&args)
            .output()
            .unwrap();
        assert_eq!(
            out.status.code(),
            Some(2),
            "{args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
}
