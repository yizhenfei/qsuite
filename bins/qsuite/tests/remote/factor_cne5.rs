use super::*;

const SUBMIT: &str = "POST /studies/s/factors/7/cne5";
const BACKFILL: &str = "POST /studies/s/factors/cne5-backfill";

#[test]
fn diagnosis_waits_for_success_then_reads_the_same_segment_and_return_kind() {
    let done = json!({"status":"completed","summary":{"days":30}});
    let (output, bodies) = Mock::new().run(
        "factor cne5 7 --study s --segment 2 --ret-kind c2c",
        vec![
            (
                SUBMIT,
                json!({"http_status":202,"task_id":42,"factor_id":7,"status":"queued"}),
            ),
            ("GET /tasks/42", json!({"id":42,"status":"running"})),
            ("GET /tasks/42", json!({"id":42,"status":"succeeded"})),
            (
                "GET /studies/s/factors/7/cne5?daily=false&ret_kind=c2c&segment=2",
                done.clone(),
            ),
        ],
    );
    assert_eq!(bodies[0], json!({"segment":2,"ret_kind":"c2c"}));
    assert_eq!(output, done);
}

#[test]
fn cached_and_no_wait_submissions_skip_polling() {
    let mock = Mock::new();
    for (flag, response) in [
        (
            "--wait",
            json!({"factor_id":7,"status":"completed","summary":{"days":15}}),
        ),
        (
            "--no-wait",
            json!({"factor_id":7,"status":"queued","task_id":8}),
        ),
    ] {
        let (output, bodies) = mock.run(
            &format!("factor cne5 7 --study s {flag}"),
            vec![(SUBMIT, response.clone())],
        );
        assert_eq!(output, response);
        assert_eq!(bodies, vec![json!({})]);
    }
}

#[test]
fn failed_task_does_not_fetch_a_summary() {
    let mock = Mock::new();
    let (_, bodies) = mock.execute(
        mock.cli("factor cne5 7 --study s"),
        vec![
            (
                SUBMIT,
                json!({"task_id":20,"status":"queued","factor_id":7}),
            ),
            (
                "GET /tasks/20",
                json!({"id":20,"status":"failed","error_message":"missing table"}),
            ),
        ],
        "secret",
        false,
    );
    assert_eq!(bodies.len(), 2);
}

#[test]
fn show_reads_only_the_requested_detail() {
    let mock = Mock::new();
    let (missing, _) = mock.run(
        "factor cne5-show 7 --study s",
        vec![(
            "GET /studies/s/factors/7/cne5?daily=false",
            json!({"status":"missing"}),
        )],
    );
    assert_eq!(missing["status"], "missing");
    let (output, _) = mock.run(
        "factor cne5-show 7 --study s --daily --ret-kind o2o",
        vec![(
            "GET /studies/s/factors/7/cne5?daily=true&ret_kind=o2o",
            json!({"status":"completed","daily":[1]}),
        )],
    );
    assert_eq!(output["daily"], json!([1]));
}

#[test]
fn backfill_previews_by_default_and_preserves_dispatch_cursor() {
    let mock = Mock::new();
    let (_, bodies) = mock.run(
        "factor cne5-backfill --study s --segment 2",
        vec![(BACKFILL, json!({"missing":1,"tasks":[],"next_after":7}))],
    );
    assert_eq!(
        bodies[0],
        json!({"segment":2,"scope":"accepted","after":0,"limit":50,"apply":false})
    );
    let page = json!({"missing":1,"tasks":[{"task_id":20,"factor_id":7,"status":"queued"}],"next_after":7});
    let (output,bodies)=mock.run("factor cne5-backfill --study s --segment 2 --scope factor-set:3 --after 6 --limit 100 --apply",vec![(BACKFILL,page.clone())]);
    assert_eq!(
        bodies[0],
        json!({"segment":2,"scope":"factor-set:3","after":6,"limit":100,"apply":true})
    );
    assert_eq!(output, page);
}

#[test]
fn invalid_diagnostic_options_fail_before_http() {
    let mock = Mock::new();
    for args in [
        "cne5 7 --study s --wait --no-wait",
        "cne5-show 7 --study s --ret-kind open",
        "cne5-backfill --segment 1",
        "cne5-backfill --study s --segment 1 --limit 0",
        "cne5-backfill --study s --segment 1 --limit 101",
        "cne5-backfill --study s --segment 1 --scope factor-set:0",
    ] {
        let (_, bodies) =
            mock.execute(mock.cli(&format!("factor {args}")), vec![], "secret", false);
        assert!(bodies.is_empty(), "{args}");
    }
}
