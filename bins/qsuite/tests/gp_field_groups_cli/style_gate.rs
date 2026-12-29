use super::*;

#[test]
fn gp_rejects_non_object_style_gate_without_cli_overrides() {
    let mock = MockServer::new();
    for (file, config) in [
        ("gp.toml", "style_gate = [nan]"),
        ("gp.json", r#"{"style_gate":[0.2]}"#),
        ("gp.json", r#"{"style_gate":null}"#),
    ] {
        fs::write(mock.dir.path().join(file), config).unwrap();
        let (code, error, body) = mock.post_once(
            &["gp", "start", "--arena", "1", "--config", file],
            json!({"task_id":101,"status":"queued"}),
        );
        assert!(body.is_none(), "{config} sent {body:?}");
        assert_eq!(code, 2, "{error}");
        assert!(
            error.to_string().contains("style_gate must be an object"),
            "{error}"
        );
    }
}

#[test]
fn gp_style_overrides_preserve_other_bounds_and_reject_nonfinite_toml() {
    let mock = MockServer::new();
    let path = mock.dir.path().join("gp.toml");
    fs::write(
        &path,
        "[style_gate]\nmin_corr_size = -0.1\nmax_abs_corr_size = 0.3",
    )
    .unwrap();
    let args = [
        "gp",
        "start",
        "--arena",
        "1",
        "--config",
        path.to_str().unwrap(),
        "--max-abs-corr-size",
        "0.2",
        "--max-corr-vol",
        "-0.1",
    ];
    let (code, _, body) = mock.post_once(&args, json!({"task_id":101,"status":"queued"}));
    assert_eq!(code, 0);
    assert_eq!(
        body.unwrap()["config"]["style_gate"],
        json!({
            "min_corr_size":-0.1,"max_abs_corr_size":0.2,"max_corr_vol":-0.1
        })
    );
    for (file, expected) in [
        ("[style_gate]\nmin_corr_size = nan", "must be finite"),
        ("style_gate = 2", "must be an object"),
    ] {
        fs::write(&path, file).unwrap();
        let (code, error, body) = mock.post_once(&args, json!({"task_id":101,"status":"queued"}));
        assert!(body.is_none(), "{file} sent {body:?}");
        assert_eq!(code, 2, "{error}");
        assert!(error.to_string().contains(expected), "{error}");
    }
}
