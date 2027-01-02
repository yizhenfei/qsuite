use super::*;

#[test]
fn feature_neutralize_routes_once_across_override_forms() {
    for feature in [
        json!(null),
        json!({"mode":"sector_size"}),
        json!({"mode":"cne5","controls":"none","cne5_styles":["bp","size"]}),
    ] {
        let expected = json!({"factor_set_id":9,"combine_config":{"valid_window":0,"feature_neutralize":feature}});
        for mut args in [
            json!({"feature_neutralize":feature,"valid_window":0}),
            json!({"feature_neutralize":feature,"combine_config":{"valid_window":0}}),
            json!({"combine_config":{"valid_window":0,"feature_neutralize":feature}}),
        ] {
            assert_eq!(
                normalize_combine_payload(&mut args, Some(9)).unwrap(),
                expected
            );
        }
        let mut duplicate =
            json!({"feature_neutralize":feature,"combine_config":{"feature_neutralize":feature}});
        assert!(
            normalize_combine_payload(&mut duplicate, None)
                .unwrap_err()
                .to_string()
                .contains("duplicate combine_config.feature_neutralize")
        );
    }
    assert!(
        parse_json_arg(r#"{"feature_neutralize":null,"feature_neutralize":{"mode":"cne5"}}"#)
            .is_err()
    );
}
