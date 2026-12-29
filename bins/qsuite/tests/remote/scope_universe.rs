use super::*;

#[test]
fn combine_routes_flat_and_nested_scopes_and_rejects_duplicates() {
    let mock = Mock::new();
    let config = json!({"scope_universe":"000906.SH","predict_scope":"all"});
    for overrides in [
        config.clone(),
        json!({"combine_config":config}),
        json!({"scope_universe":"000906.SH","combine_config":{"predict_scope":"all"}}),
    ] {
        let (response, bodies) = mock.run(
            &format!("combine run --study s --factor-set 9 --dry-run --overrides {overrides}"),
            vec![(
                "POST /studies/s/combine-runs/dry-run",
                json!({"valid":true,"resolved_config":config}),
            )],
        );
        assert_eq!(bodies[0]["factor_set_id"], 9);
        assert_eq!(bodies[0]["combine_config"], config);
        assert!(bodies[0].get("scope_universe").is_none());
        assert_eq!(response["resolved_config"], config);
    }
    let overrides = json!({"scope_universe":"000852.SH","combine_config":config});
    let (error, bodies) = mock.execute(
        mock.cli(&format!(
            "combine run --study s --factor-set 9 --overrides {overrides} --no-wait"
        )),
        vec![],
        "secret",
        false,
    );
    assert!(bodies.is_empty());
    assert!(
        error
            .to_string()
            .contains("duplicate combine_config.scope_universe")
    );
}

#[test]
fn factor_set_and_gru_keep_scope_at_the_requested_level() {
    let mock = Mock::new();
    let spec =
        json!({"scope_universe":"000852.SH","eval_start":"2024-01-01","exact_orthogonal":true});
    let (_, bodies) = mock.run(
        &format!("factor-set create --study s --name scoped --spec {spec} --no-wait"),
        vec![(
            "POST /studies/s/factor-sets",
            json!({"id":9,"status":"queued","build_task_id":80}),
        )],
    );
    assert_eq!(bodies[0]["spec"], spec);
    for request in [
        json!({"mode":"train","gru_config":{"scope_universe":"000852.SH","predict_scope":"filtered"}}),
        json!({"mode":"mine","mine_config":{"walk_forward":{"scope_universe":null,"predict_scope":"all"}}}),
    ] {
        fs::write(mock.path("gru.json"), request.to_string()).unwrap();
        let (_, bodies) = mock.run(
            "gru start --study s --config gru.json --factor-set 9 --no-wait",
            vec![("POST /studies/s/gru-combines", json!({"id":8}))],
        );
        let mut expected = request;
        expected["factor_set_id"] = json!(9);
        assert_eq!(bodies[0], expected);
    }
}
