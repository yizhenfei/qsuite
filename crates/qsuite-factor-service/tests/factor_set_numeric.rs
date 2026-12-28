use qsuite_factor_service::{
    CreateStudyFactorSetInput, FactorSetFilterSpec, FactorSetPriority, StudyFactorSetDetail,
};
use std::collections::BTreeMap;

#[test]
fn numeric_fields_follow_direct_deserialization_in_preview_and_create() {
    for token in [
        "-100.0",
        "-1e2",
        "-100",
        "0.12345678901234567",
        "1e-324",
        "null",
        "1e400",
        r#""-100.0""#,
        r#"{"number":"-100.0"}"#,
        r#"{"$serde_json::private::Number":"-100.0"}"#,
        r#"{"\u0024serde_json::private::Number":"-100.0"}"#,
        "[]",
        "true",
    ] {
        let expected = serde_json::from_str::<Option<f64>>(token).ok();
        let raw = format!(r#"{{"min_ir":{token}}}"#);
        let preview = serde_json::from_str::<FactorSetFilterSpec>(&raw);
        let create = serde_json::from_str::<CreateStudyFactorSetInput>(&format!(
            r#"{{"name":"filter","spec":{raw}}}"#
        ));
        assert_eq!(preview.ok().map(|s| s.min_ir), expected, "{token}");
        assert_eq!(create.ok().map(|c| c.spec.min_ir), expected, "{token}");
    }
    let raw = r#"{"$serde_json::private::Number":"-100.0"}"#;
    let strings: BTreeMap<String, String> = serde_json::from_str(raw).unwrap();
    assert_eq!(strings["$serde_json::private::Number"], "-100.0");
    assert_eq!(serde_json::to_string(&strings).unwrap(), raw);
}

#[test]
fn decoded_keys_are_unique_and_required_fields_remain_required() {
    for (raw, reason) in [
        ("[]", "a factor set filter object"),
        (r#"{"field_group_quotas":[]}"#, "quotas by field group"),
        (r#"{"min_ir":null,"min_\u0069r":1}"#, "duplicate field"),
        (r#"{"min_coverage":1,"min_coverage":0}"#, "duplicate field"),
        (r#"{"priority":"ir","sort_by":"ir"}"#, "cannot specify both"),
        (r#"{"min_irr":1}"#, "unknown field"),
        (
            r#"{"rolling":{"step_bars":1,"window_bars":40}}"#,
            "missing field",
        ),
        (
            r#"{"rolling":{"step_bars":1,"step_bars":2,"window_bars":40,"eval_horizon":5}}"#,
            "duplicate field",
        ),
        (
            r#"{"rolling":{"step_bars":1,"window_bars":40,"eval_horizon":5,"typo":0}}"#,
            "unknown field",
        ),
        (
            r#"{"field_group_quotas":{"ohlcv":{"min":0},"\u006fhlcv":{"max":2}}}"#,
            "duplicate field",
        ),
        (
            r#"{"field_group_quotas":{"ohlcv":{"max":null,"max":2}}}"#,
            "duplicate field",
        ),
        (
            r#"{"field_group_quotas":{"ohlcv":{"maxx":2}}}"#,
            "unknown field",
        ),
    ] {
        let err = serde_json::from_str::<FactorSetFilterSpec>(raw).unwrap_err();
        assert!(err.to_string().contains(reason), "{raw} -> {err}");
    }
}

#[test]
fn counts_and_ids_use_integer_rules_without_float_coercion() {
    for token in [
        "0",
        "-1",
        "2",
        "2.0",
        "2e0",
        "9223372036854775807",
        "9223372036854775808",
        "18446744073709551615",
        "18446744073709551616",
        r#""2""#,
        r#"{"$serde_json::private::Number":"2"}"#,
    ] {
        let count = format!(r#"{{"max_factors":{token}}}"#);
        let id = format!(r#"{{"include_ids":[{token}]}}"#);
        assert_eq!(
            serde_json::from_str::<FactorSetFilterSpec>(&count)
                .ok()
                .and_then(|s| s.max_factors),
            serde_json::from_str::<usize>(token).ok(),
            "{count}"
        );
        assert_eq!(
            serde_json::from_str::<FactorSetFilterSpec>(&id)
                .ok()
                .map(|s| s.include_ids),
            serde_json::from_str::<i64>(token).ok().map(|v| vec![v]),
            "{id}"
        );
    }
}

#[test]
fn legacy_flat_and_nested_fields_round_trip_without_losing_types() {
    let raw = r#"{
        "include_composites":true,"priority":"ir","sort_by":null,
        "min_coverage":5e-1,"min_margin_bps":null,"min_ir":-100,
        "max_factors":2,"parent_set_id":1,"secondary_set_id":2,"combine_op":"diff",
        "eval_start":"2024-01-02","eval_end":"2024-11-15","max_discovery_end_date":"2024-10-31",
        "accepted_only":null,"exact_orthogonal":null,"neutralize":"none",
        "sources":["llm"],"exclude_sources":["gp"],
        "include_field_groups":["ohlcv"],"exclude_field_groups":["industry"],
        "field_group_quotas":{"ohlcv":{"min":1,"max":2,"min_ratio":0.5,"max_ratio":1}},
        "include_ids":[1],"exclude_ids":[2],"exclude_set_ids":[3],
        "rolling":{"step_bars":10,"window_bars":40,"eval_horizon":5,"head_quantile":5e-2,"max_replacements":null}
    }"#;
    let spec: FactorSetFilterSpec = serde_json::from_str(raw).unwrap();
    assert_eq!(spec.sort_by, FactorSetPriority::Ir);
    assert_eq!(spec.research.min_coverage, Some(0.5));
    assert_eq!(spec.research.min_margin_bps, None);
    assert_eq!(spec.max_factors, Some(2));
    assert_eq!(spec.rolling.as_ref().unwrap().max_replacements, None);
    let wire = serde_json::to_string(&spec).unwrap();
    assert!(!wire.contains("include_composites") && !wire.contains("priority"));
    assert_eq!(
        serde_json::from_str::<FactorSetFilterSpec>(&wire).unwrap(),
        spec
    );
}

#[test]
fn detail_keeps_decimal_spec_when_reading_flattened_records() {
    let raw = r#"{
        "status":"queued","progress_done":0,"id":1,"study_id":26,"name":"pending",
        "source_kind":"derived","spec":{"min_ir":-100.0,"min_coverage":5e-1},
        "factor_count":0,"created_at":"d","updated_at":"d","factor_ids":[],"items":[]
    }"#;
    let detail: StudyFactorSetDetail = serde_json::from_str(raw).unwrap();
    assert_eq!(detail.set.spec.min_ir, Some(-100.0));
    assert_eq!(detail.set.spec.research.min_coverage, Some(0.5));
    let wire = serde_json::to_string(&detail).unwrap();
    assert_eq!(
        serde_json::from_str::<StudyFactorSetDetail>(&wire).unwrap(),
        detail
    );
    let bad = raw.replace("-100.0", r#"{"$serde_json::private::Number":"-100.0"}"#);
    assert!(serde_json::from_str::<StudyFactorSetDetail>(&bad).is_err());
}
