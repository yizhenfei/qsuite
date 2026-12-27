use super::*;

#[test]
fn last_two_follow_valid_arrivals_and_require_successful_close() {
    let mut t = WaveTiming {
        scope: Default::default(),
        expected: 3,
        valid: 0,
        kept: true,
        start: 1,
        previous: None,
        last: None,
        closed: None,
        status: "failed",
    };
    t.accepted(2, 2);
    t.accepted(0, 3);
    assert!(t.fields()["last"].is_null());
    t.accepted(1, 7);
    t.closed = Some(8);
    t.status = "cancelled";
    assert!(t.fields()["previous"].is_null());
    t.status = "complete";
    assert_eq!(t.fields()["previous"], serde_json::json!([0, 3]));
    assert_eq!(t.fields()["last"], serde_json::json!([1, 7]));
    t.expected = 1;
    t.valid = 0;
    t.last = None;
    t.accepted(0, 9);
    assert!(t.fields()["previous"].is_null());
    assert_eq!(t.fields()["last"], serde_json::json!([0, 9]));
}
