use super::*;

#[test]
fn arena_style_cli_create_update_and_clear_with_finite_numbers() {
    let mock = MockServer::new();
    let (_, body) = mock.run_ok(
        &[
            "mining-arena",
            "create",
            "--name",
            "arena",
            "--universe",
            "all-stock",
            "--benchmark",
            "000300.SH",
            "--start-date",
            "2019-01-02",
            "--end-date",
            "2022-12-30",
            "--min-corr-size",
            "-0.1",
            "--max-corr-size",
            "0.25",
            "--max-abs-corr-size",
            "0.2",
            "--min-corr-vol",
            "-0.3",
            "--max-corr-vol",
            "-0.1",
            "--max-abs-corr-vol",
            "0.4",
        ],
        "POST /mining-arenas",
        json!({"id": 1}),
    );
    let fields = json!({"min_corr_size": -0.1,"max_corr_size":0.25,"max_abs_corr_size":0.2,
        "min_corr_vol":-0.3,"max_corr_vol":-0.1,"max_abs_corr_vol":0.4});
    let mut clear = vec!["mining-arena".to_owned(), "update".into(), "1".into()];
    for (key, value) in fields.as_object().unwrap() {
        assert_eq!(body[key], *value);
        let flag = key.replace('_', "-");
        clear.push(format!("--clear-{flag}"));
        let output = mock
            .base_cli()
            .args([
                "mining-arena",
                "update",
                "1",
                &format!("--{flag}"),
                "0",
                &format!("--clear-{flag}"),
            ])
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("cannot be used with"));
    }
    let args: Vec<_> = clear.iter().map(String::as_str).collect();
    let (_, cleared) = mock.run_ok(&args, "PUT /mining-arenas/1", json!({}));
    for key in fields.as_object().unwrap().keys() {
        assert_eq!(cleared.get(key), Some(&Value::Null));
    }
    let (_, update) = mock.run_ok(
        &[
            "mining-arena",
            "update",
            "1",
            "--max-corr-vol",
            "0.15",
            "--clear-min-corr-size",
        ],
        "PUT /mining-arenas/1",
        json!({}),
    );
    assert_eq!(update, json!({"max_corr_vol":0.15,"min_corr_size":null}));
    for bad in ["inf", "NaN", "1e999"] {
        let output = mock
            .base_cli()
            .args(["mining-arena", "update", "1", "--min-corr-size", bad])
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("--min-corr-size"));
    }
}
