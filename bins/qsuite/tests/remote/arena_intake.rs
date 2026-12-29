use super::*;

const IMPORT: &str = "POST /studies/s/factor-sets/import";
const ATTACH: &str = "POST /studies/s/factors/attach-from-arenas";

#[test]
fn attach_and_snapshot_share_typed_filters_but_use_separate_endpoints() {
    let mock = Mock::new();
    let filters = "--study s --from-arena 6 --from-arena 7 --exclude-sources manual,gp \
                   --exclude-field-groups ownership,etf --max-discovery-end-date 2024-12-31";
    let mut expected = json!({
        "source_arena_ids":[6,7], "exclude_sources":["manual","gp"],
        "exclude_field_groups":["ownership","etf"], "max_discovery_end_date":"2024-12-31",
        "dry_run":true
    });
    let preview = json!({"dry_run":true,"would_attach_ids":[1,3],"attached_ids":[]});
    let (out, sent) = mock.run(
        &format!("factor attach {filters} --dry-run"),
        vec![(ATTACH, preview.clone())],
    );
    assert_eq!(sent[0], expected);
    assert_eq!(out, preview);
    let (out, sent) = mock.run(
        "factor attach --study s --from-arena 6",
        vec![(ATTACH, json!({"attached_ids":[3]}))],
    );
    assert_eq!(sent[0], json!({"source_arena_ids":[6],"dry_run":false}));
    assert_eq!(out["attached_ids"], json!([3]));

    expected["name"] = json!("frozen");
    expected["dry_run"] = json!(false);
    let (out, sent) = mock.run(
        &format!("factor-set import {filters} --name frozen"),
        vec![(
            IMPORT,
            json!({"http_status":201,"set_id":42,"version":1,"rebuilds":[]}),
        )],
    );
    assert_eq!(sent[0], expected);
    assert_eq!(out["set_id"], 42);
}

#[test]
fn reimport_reuses_saved_selection_and_waits_for_each_new_set_unless_disabled() {
    let mock = Mock::new();
    let cmd = "factor-set import --study s --set-id 42";
    let preview = json!({"preview_token":"v1", "removed_ids":[1],"rolling_set_ids":[5,8]});
    let (out, bodies) = mock.run(&format!("{cmd} --dry-run"), vec![(IMPORT, preview.clone())]);
    assert_eq!(bodies[0], json!({"set_id":42,"dry_run":true}));
    assert_eq!(out, preview);

    let cmd = format!("{cmd} --preview-token v1 --rebuild-set 5 --rebuild-set 8");
    let updated = json!({"http_status":202,"version":2,"factor_count":107,"rebuilds":[
        {"id":9,"status":"queued","build_task_id":20},
        {"id":10,"status":"queued","build_task_id":21}
    ]});
    let (out, bodies) = mock.run(&format!("{cmd} --no-wait"), vec![(IMPORT, updated.clone())]);
    assert_eq!(out, updated);
    assert_eq!(
        bodies[0],
        json!({"set_id":42,"preview_token":"v1","rebuild_set_ids":[5,8],"dry_run":false})
    );
    for flag in ["", " --wait"] {
        let (out, _) = mock.run(
            &format!("{cmd}{flag}"),
            vec![
                (IMPORT, updated.clone()),
                ("GET /tasks/20", json!({"task_id":20,"status":"completed"})),
                (
                    "GET /studies/s/factor-sets/9",
                    json!({"id":9,"status":"ready"}),
                ),
                ("GET /tasks/21", json!({"task_id":21,"status":"completed"})),
                (
                    "GET /studies/s/factor-sets/10",
                    json!({"id":10,"status":"ready"}),
                ),
            ],
        );
        assert_eq!(out["factor_count"], 107);
        assert_eq!(
            out["rebuilds"],
            json!([{"id":9,"status":"ready"},{"id":10,"status":"ready"}])
        );
    }
    let (failure, _) = mock.execute(
        mock.cli(&cmd),
        vec![(IMPORT, json!({"rebuilds":[{"id":9}]}))],
        "secret",
        false,
    );
    assert!(failure.as_str().unwrap().contains("build_task_id"));
}

#[test]
fn ambiguous_or_incomplete_arena_commands_fail_before_http() {
    let mock = Mock::new();
    for cmd in [
        "factor attach",
        "factor attach 4 --from-arena 6",
        "factor attach 4 --dry-run",
        "factor attach 4 --exclude-sources llm",
        "factor attach --from-arena 0",
        "factor attach --from-arena 6 --exclude-field-groups invalid",
        "factor-set import --name new",
        "factor-set import --from-arena 6",
        "factor-set import --set-id 1 --name new --from-arena 6 --dry-run",
        "factor-set import --set-id 1",
        "factor-set import --set-id 1 --dry-run --preview-token token",
        "factor-set import --name new --from-arena 6 --rebuild-set 5",
        "factor-set import --set-id 1 --preview-token token --no-wait --wait",
    ] {
        let (err, _) = mock.execute(
            mock.cli(&format!("{cmd} --study s")),
            vec![],
            "secret",
            false,
        );
        assert!(!err.as_str().unwrap().is_empty(), "{cmd}");
    }
}
