use super::*;

#[tokio::test]
async fn post_neutralize_size_defaults_and_rejections_match_dry_run() {
    let (_dir, manager, router) = study_fixture();
    let study = combine_study(&manager, "post-size");
    let caps = get(&router, "/api/capabilities").await;
    let post = &caps["combine"]["post_neutralize"];
    assert_eq!(
        post["default_controls_by_style"],
        json!({"vol":"sector_size","size":"sector","vol_size":"sector"})
    );
    assert_eq!(post["controls_by_style"]["vol"], post["controls"]);
    let url = format!("/api/studies/{study}/combine-runs");
    let dry = format!("{url}/dry-run");
    for style in ["size", "vol_size"] {
        assert_eq!(post["controls_by_style"][style], json!(["sector", "none"]));
        let mut body = json!({"combine_config":{
            "linear":{"method":"equal_rank"},
            "post_neutralize":{"style":style,"strength":0.75}
        }});
        let ok = api(
            &router,
            Method::POST,
            &dry,
            Some(body.clone()),
            StatusCode::OK,
        )
        .await;
        assert_eq!(
            ok["resolved_config"]["post_neutralize"],
            json!({
                "style":style,"strength":0.75,"controls":"sector","lookback_days":20
            })
        );
        body["combine_config"]["post_neutralize"]["controls"] = json!("sector_size");
        for path in [&dry, &url] {
            let err = api(
                &router,
                Method::POST,
                path,
                Some(body.clone()),
                StatusCode::BAD_REQUEST,
            )
            .await;
            assert!(
                err.to_string().contains("post_neutralize.controls"),
                "{err}"
            );
        }
    }
}
