use super::*;

#[test]
fn flat_and_nested_post_neutralize_overrides_reach_combine_dry_run() {
    let mock = Mock::new();
    for post in [
        json!({"style":"size","strength":1}),
        json!({"style":"vol_size","strength":0.8,"controls":"sector","lookback_days":40}),
    ] {
        for overrides in [
            json!({"post_neutralize":post}),
            json!({"combine_config":{"post_neutralize":post}}),
        ] {
            let (_, bodies) = mock.run(
                &format!("combine run --study s --factor-set 5 --model-type equal_rank --overrides {overrides} --dry-run"),
                vec![("POST /studies/s/combine-runs/dry-run",json!({"valid":true}))],
            );
            assert_eq!(bodies[0]["combine_config"]["post_neutralize"], post);
            assert_eq!(
                bodies[0]["combine_config"]["linear"]["method"],
                "equal_rank"
            );
            assert!(bodies[0].get("post_neutralize").is_none());
        }
    }
}
