use super::{FactorService, Fixture, json};
use qsuite_factor_service::{ResearchFilter, StudyFactorSetDetail};

// Construct the token on the wire. Deserializing it to Value before sending
// would turn the regression input into a genuine number in the release build.
fn invalid_tokens(number: &str) -> [String; 3] {
    [
        format!(r#"{{"$serde_json::private::Number":"{number}"}}"#),
        format!(r#"{{"\u0024serde_json::private::Number":"{number}"}}"#),
        format!(r#""{number}""#),
    ]
}

fn assert_rejected(f: &Fixture, spec: &str, field: &str) {
    let create = format!(r#"{{"name":"invalid","spec":{spec}}}"#);
    for (path, raw, prefix) in [("/preview", spec, ""), ("", create.as_str(), "spec.")] {
        let result = f.post_raw(path, "research", raw, 422);
        assert_eq!(result["error"]["code"], "invalid_json", "{raw}");
        assert_eq!(
            result["error"]["field"],
            format!("{prefix}{field}"),
            "{raw}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn numeric_fields_reject_object_and_string_tokens_before_writes() {
    let f = Fixture::new().await;
    let before = f.snapshot();
    for bad in invalid_tokens("-100.0") {
        for field in [
            "min_ir",
            "min_fitness",
            "min_abs_rank_ic",
            "max_two_sided_turnover",
            "min_two_sided_turnover",
            "min_autocorr",
            "max_autocorr",
            "min_positive_year_ratio",
            "max_abs_rank_corr",
            "round_trip_cost_bps",
            "min_net_top5_excess_5d",
            "min_net_top5_excess_10d",
        ]
        .into_iter()
        .chain(ResearchFilter::FIELD_NAMES.iter().copied())
        {
            assert_rejected(&f, &format!(r#"{{"{field}":{bad}}}"#), field);
        }
    }
    for bad in invalid_tokens("2") {
        for field in ["parent_set_id", "secondary_set_id", "max_factors"] {
            assert_rejected(&f, &format!(r#"{{"{field}":{bad}}}"#), field);
        }
        for field in ["include_ids", "exclude_ids", "exclude_set_ids"] {
            assert_rejected(
                &f,
                &format!(r#"{{"{field}":[1,{bad}]}}"#),
                &format!("{field}[1]"),
            );
        }
        for (key, value, field) in [
            ("source_model_id", bad.clone(), "source_model_id"),
            ("factor_ids", format!("[{bad}]"), "factor_ids[0]"),
        ] {
            let raw = format!(r#"{{"name":"outer","{key}":{value}}}"#);
            let result = f.post_raw("", "research", &raw, 422);
            assert_eq!(result["error"]["field"], field, "{raw}");
        }
    }
    assert_eq!(f.snapshot(), before);
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nested_numbers_reject_object_and_string_tokens_before_dispatch() {
    let f = Fixture::new().await;
    let before = f.snapshot();
    for (field, number) in [
        ("step_bars", "10"),
        ("window_bars", "40"),
        ("eval_horizon", "5"),
        ("max_replacements", "2"),
        ("head_quantile", "0.25"),
    ] {
        for bad in invalid_tokens(number) {
            let rolling = r#"{"rolling":{"step_bars":10,"window_bars":40,"eval_horizon":5,"max_replacements":2,"head_quantile":0.25}}"#
                .replace(&format!(r#""{field}":{number}"#), &format!(r#""{field}":{bad}"#));
            assert_rejected(&f, &rolling, &format!("rolling.{field}"));
        }
    }
    for (field, number) in [
        ("min", "1"),
        ("max", "2"),
        ("min_ratio", "0.5"),
        ("max_ratio", "1.0"),
    ] {
        for bad in invalid_tokens(number) {
            let raw = format!(
                r#"{{"max_factors":2,"field_group_quotas":{{"ohlcv":{{"{field}":{bad}}}}}}}"#
            );
            assert_rejected(&f, &raw, &format!("field_group_quotas.ohlcv.{field}"));
        }
    }
    assert_eq!(f.snapshot(), before);
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn valid_numbers_and_legacy_defaults_survive_reopening() {
    let f = Fixture::new().await;
    for (name, token) in [
        ("decimal", "-100.0"),
        ("exponent", "-1e2"),
        ("integer", "-100"),
    ] {
        let spec = format!(
            r#"{{"min_ir":{token},"min_coverage":5e-1,"max_factors":2,"priority":"ir","include_composites":false,"rolling":null,"sources":null,"exclude_ids":null,"field_group_quotas":{{"ohlcv":{{"min":1,"max_ratio":1.0}}}}}}"#
        );
        let before = f.snapshot();
        let preview = f.post_raw("/preview", "research", &spec, 200);
        assert_eq!(preview["selected_count"], 4);
        assert_eq!(f.snapshot(), before);
        let raw = format!(r#"{{"name":"{name}","spec":{spec}}}"#);
        let created = f.post_raw("", "research", &raw, 201);
        assert_eq!(created["status"], "ready");
        assert_eq!(created["spec"]["min_ir"], json!(-100.0));
        assert_eq!(created["spec"]["min_coverage"], json!(0.5));
        assert_eq!(created["spec"]["sort_by"], "ir");
        assert_eq!(created["spec"]["exclude_ids"], json!([]));
        assert!(
            !created["spec"]
                .as_object()
                .unwrap()
                .contains_key("priority")
        );
        let id = created["id"].as_i64().unwrap();
        let types: String = f.reopen().query_row(
            "SELECT json_array(json_type(spec_json,'$.min_ir'),json_type(spec_json,'$.min_coverage'),
              json_type(spec_json,'$.max_factors'),json_type(spec_json,'$.field_group_quotas.ohlcv.min'),
              json_type(spec_json,'$.field_group_quotas.ohlcv.max_ratio')) FROM study_factor_sets WHERE id=?1",
            [id], |row| row.get(0),
        ).unwrap();
        assert_eq!(types, r#"["real","real","integer","integer","real"]"#);
        let reopened = FactorService::open_read_only_if_exists(f.store.path(), &Default::default())
            .unwrap()
            .unwrap();
        let detail = reopened.get_study_factor_set(Some("26"), id).unwrap();
        assert_eq!(serde_json::to_value(&detail).unwrap(), created);
        let decoded: StudyFactorSetDetail = serde_json::from_str(&created.to_string()).unwrap();
        assert_eq!(decoded, detail);
    }
    f.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn duplicate_numeric_keys_cannot_hide_an_invalid_token_in_either_order() {
    let f = Fixture::new().await;
    let before = f.snapshot();
    for (key, escaped, template) in [
        ("min_ir", r"min_\u0069r", "{@}"),
        ("min_coverage", r"min_coverag\u0065", "{@}"),
        ("max_factors", r"max_factor\u0073", "{@}"),
        (
            "step_bars",
            r"step_bar\u0073",
            r#"{"rolling":{@,"window_bars":40,"eval_horizon":5}}"#,
        ),
        (
            "max",
            r"ma\u0078",
            r#"{"field_group_quotas":{"ohlcv":{@}}}"#,
        ),
        (
            "source_model_id",
            r"source_model_\u0069d",
            r#"{"name":"outer",@}"#,
        ),
    ] {
        for second in [key, escaped] {
            for (left, right, reason) in [
                ("99", "1", "duplicate field"),
                (
                    r#"{"$serde_json::private::Number":"1"}"#,
                    "1",
                    "invalid type",
                ),
                (
                    "1",
                    r#"{"$serde_json::private::Number":"1"}"#,
                    "duplicate field",
                ),
                (r#""1""#, "1", "invalid type"),
                ("1", r#""1""#, "duplicate field"),
            ] {
                let raw = template.replace('@', &format!(r#""{key}":{left},"{second}":{right}"#));
                let check = |path, body: &str| {
                    let result = f.post_raw(path, "research", body, 422);
                    assert_eq!(result["error"]["code"], "invalid_json", "{body}");
                    assert!(
                        result["error"]["message"]
                            .as_str()
                            .unwrap()
                            .contains(reason),
                        "{body} -> {result}"
                    );
                };
                if key == "source_model_id" {
                    check("", &raw);
                } else {
                    check("/preview", &raw);
                    check("", &format!(r#"{{"name":"dup","spec":{raw}}}"#));
                }
            }
        }
    }
    assert_eq!(f.snapshot(), before);
    f.close().await;
}
