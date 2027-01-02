use super::*;

#[test]
fn gru_train_and_search_keep_the_requested_feature_transform() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("gru.json");
    let feature = json!({"mode":"cne5","controls":"none","cne5_styles":["bp","size"]});
    for mut raw in [
        json!({"mode":"train","gru_config":{"feature_neutralize":feature}}),
        json!({"mode":"mine","mine_config":{"walk_forward":{"feature_neutralize":feature}}}),
    ] {
        fs::write(&path, raw.to_string()).unwrap();
        assert_eq!(gru_start_payload(&path, None).unwrap(), raw);
        raw["factor_set_id"] = json!(5);
        assert_eq!(gru_start_payload(&path, Some(5)).unwrap(), raw);
    }
    fs::write(
        &path,
        r#"{"gru_config":{"feature_neutralize":null,"feature_neutralize":{"mode":"cne5"}}}"#,
    )
    .unwrap();
    assert!(
        gru_start_payload(&path, None)
            .unwrap_err()
            .to_string()
            .contains("feature_neutralize")
    );
}
