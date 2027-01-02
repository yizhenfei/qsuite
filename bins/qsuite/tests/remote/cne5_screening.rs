use super::*;

const STUDY: &str = "GET /studies/alpha";
const BACKFILL: &str = "POST /studies/9/factors/cne5-backfill";
const CREATE: &str = "POST /studies/alpha/factor-sets";
const PREVIEW: &str = "POST /studies/alpha/factor-sets/preview";

fn pending(ids: &[i64]) -> Value {
    json!({"http_status":202, "cne5_pending":{
        "study_id":9, "segment":2, "ret_kind":"c2c", "factor_ids":ids,
        "missing_count":ids.len(),
    }})
}

#[test]
fn list_fills_every_page_before_returning_filtered_results() {
    let list = "GET /factors?cne5_ret_kind=c2c&filter=%7B%22max_r2_total%22%3A0.20%2C%22min_abs_pure_rank_ic_ann_ir_5d%22%3A1.5%7D&limit=10&offset=20&order=desc&segment_seq=2&sort=pure_rank_ic_ann_ir_5d&study_id=9";
    let page = json!({
        "total":21,
        "items":[{"factor":{"id":17}, "cne5":{"pure_rank_ic_ann_ir_5d":2.3}}],
        "cne5_coverage":{"candidate_count":23,"evaluated_count":23,"invalid_count":1}
    });
    let (result, bodies) = Mock::new().run(
        "factor list --study alpha --segment 2 --filter max_r2_total=0.20,min_abs_pure_ic_ir_5d=1.5 --sort pure_rank_ic_ann_ir_5d --order desc --limit 10 --offset 20 --cne5-ret-kind c2c",
        vec![
            (STUDY,json!({"study":{"id":9}})),
            (list,pending(&[14,15])),
            (BACKFILL,json!({"tasks":[{"task_id":30},{"task_id":31}]})),
            ("GET /tasks/30",json!({"status":"running"})),
            ("GET /tasks/30",json!({"status":"completed"})),
            ("GET /tasks/31",json!({"status":"completed"})),
            (list,pending(&[17])),
            // A concurrent request finished the last diagnosis.
            (BACKFILL,json!({"tasks":[]})),
            (list,page.clone()),
        ],
    );
    assert_eq!(result, page);
    assert_eq!(
        bodies[2],
        json!({"segment":2,"ret_kind":"c2c","factor_ids":[14,15],"apply":true})
    );
    assert_eq!(bodies[7]["factor_ids"], json!([17]));
}

#[test]
fn all_cne5_sorts_activate_independently_and_filters_use_full_precision() {
    let mock = Mock::new();
    for key in [
        "r2_style",
        "r2_total",
        "pure_rank_ic_ann_ir_5d",
        "ic_retention_5d",
    ] {
        let (result, _) = mock.run(
            &format!("factor list --study alpha --sort {key} --cne5-ret-kind o2o"),
            vec![
                (STUDY, json!({"study":{"id":9}})),
                (
                    &format!("GET /factors?cne5_ret_kind=o2o&sort={key}&study_id=9"),
                    json!({"total":2}),
                ),
            ],
        );
        assert_eq!(result["total"], 2);
    }
    let (result, _) = mock.run(
        r#"factor list --study alpha --filter {"min_pure_ic_ir_5d":-5.3,"max_r2_style":0.123456789123456789,"min_coverage":0.5}"#,
        vec![
            (STUDY,json!({"study":{"id":9}})),
            ("GET /factors?filter=%7B%22max_r2_style%22%3A0.123456789123456789%2C%22min_coverage%22%3A0.5%2C%22min_pure_rank_ic_ann_ir_5d%22%3A-5.3%7D&study_id=9",json!({"items":[1]})),
        ],
    );
    assert_eq!(result["items"], json!([1]));
}

#[test]
fn preview_and_no_wait_creation_replay_the_same_spec_only_after_backfill() {
    let mock = Mock::new();
    let spec =
        r#"{"min_pure_ic_ir_5d":-3,"sort_by":"pure_rank_ic_ann_ir_5d","cne5_ret_kind":"c2c"}"#;
    for (command, endpoint, expected) in [
        ("preview", PREVIEW, json!({"selected_count":3})),
        (
            "create --name low-style --no-wait",
            CREATE,
            json!({"status":"queued","id":17,"build_task_id":100}),
        ),
    ] {
        let (response, bodies) = mock.run(
            &format!("factor-set {command} --study alpha --spec {spec}"),
            vec![
                (endpoint, pending(&[20])),
                (BACKFILL, json!({"tasks":[{"task_id":90}]})),
                ("GET /tasks/90", json!({"status":"completed"})),
                (endpoint, expected.clone()),
            ],
        );
        assert_eq!(response, expected);
        assert_eq!(bodies[0], bodies[3]);
        let wire = if endpoint == CREATE {
            &bodies[0]["spec"]
        } else {
            &bodies[0]
        };
        assert_eq!(wire["min_pure_rank_ic_ann_ir_5d"], -3);
        assert!(wire.get("min_pure_ic_ir_5d").is_none());
    }
    let (_, bodies) = mock.run(
        "factor cne5-backfill --study 9 --segment 2 --ret-kind c2c",
        vec![(BACKFILL, json!({}))],
    );
    assert_eq!(bodies[0]["ret_kind"], "c2c");
}

#[test]
fn missing_or_failed_backfill_never_returns_a_partial_result() {
    let mock = Mock::new();
    let cmd = r#"factor-set preview --study alpha --filter {"sort_by":"pure_rank_ic_ann_ir_5d","cne5_ret_kind":"c2c"}"#;
    for (replies, message) in [
        (vec![(PREVIEW, pending(&[]))], "invalid or repeated"),
        (
            vec![
                (PREVIEW, pending(&[2])),
                (BACKFILL, json!({"tasks":[]})),
                (PREVIEW, pending(&[2])),
            ],
            "invalid or repeated",
        ),
        (
            vec![(PREVIEW, pending(&[2])), (BACKFILL, json!({}))],
            "missing CNE5",
        ),
        (
            vec![(PREVIEW, pending(&[2])), (BACKFILL, json!({"tasks":[{}]}))],
            "invalid CNE5",
        ),
        (
            vec![
                (PREVIEW, pending(&[2])),
                (BACKFILL, json!({"tasks":[{"task_id":20}]})),
                (
                    "GET /tasks/20",
                    json!({"status":"failed","error_message":"incomplete input"}),
                ),
            ],
            "incomplete input",
        ),
        (
            vec![
                (PREVIEW, pending(&[2])),
                (BACKFILL, json!({"tasks":[{"task_id":20}]})),
                ("GET /tasks/20", json!({"status":"cancelled"})),
            ],
            "cancelled",
        ),
    ] {
        let (err, _) = mock.execute(mock.cli(cmd), replies, "secret", false);
        assert!(err.as_str().unwrap().contains(message), "{err}");
    }
}

#[test]
fn invalid_screens_are_rejected_before_http() {
    let mock = Mock::new();
    for args in [
        "factor list --sort r2_total",
        "factor list --market cn_a --filter max_r2_total=0.4",
        "factor list --study alpha --sort id --cne5-ret-kind c2c",
        "factor list --study alpha --filter min_pure_ic_ir_5d=inf",
        "factor list --study alpha --filter min_pure_ic_ir_5d=-1e800",
        "factor list --study alpha --filter max_r2_total=1,invalid",
        "factor list --study alpha --filter max_r2_total=0,max_r2_total=1",
        "factor list --study alpha --filter min_pure_ic_ir_5d=1,min_pure_rank_ic_ann_ir_5d=1",
        "factor list --study alpha --filter max_r2_style=-1",
        "factor list --study alpha --filter max_r2_total=1.01",
        "factor list --study alpha --filter min_abs_pure_ic_ir_5d=-1",
        r#"factor list --study alpha --filter {"max_r2_style":1e900}"#,
        r#"factor list --study alpha --filter {"max_r2_style":1,"max_r2_style":0}"#,
        r#"factor list --study alpha --filter {"cne5_ret_kind":"c2c"}"#,
        "factor list --study alpha --filter []",
        "factor-set preview --study alpha --spec []",
        r#"factor-set preview --study alpha --spec {"cne5_ret_kind":"c2c"}"#,
        r#"factor-set preview --study alpha --spec {"max_r2_style":1,"cne5_ret_kind":"other"}"#,
        r#"factor-set create --study alpha --name a --spec {"min_pure_rank_ic_ann_ir_5d":1e999}"#,
        "mining-arena factors 2 --sort r2_style",
    ] {
        let (err, _) = mock.execute(mock.cli(args), vec![], "secret", false);
        assert!(!err.as_str().unwrap().trim().is_empty(), "{args}");
    }
}
