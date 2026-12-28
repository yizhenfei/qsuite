use super::Fixture;
use axum::serve::ListenerExt;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auth_rejections_and_following_requests_use_separate_connections() {
    let connections = Arc::new(AtomicUsize::new(0));
    let accepted = Arc::clone(&connections);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap()
        .tap_io(move |_| {
            accepted.fetch_add(1, Ordering::Relaxed);
        });
    let f = Fixture::with_listener(listener).await;
    let before = f.snapshot();
    let raw =
        r#"{"name":"private-note","spec":{"min_ir":{"$serde_json::private::Number":"-100.0"}}}"#;
    for (role, status, code) in [
        ("invalid", 401, "unauthorized"),
        ("readonly", 403, "forbidden_role"),
        ("admin", 422, "invalid_json"),
    ] {
        let result = f.post_raw("", role, raw, status);
        assert_eq!(result["error"]["code"], code);
        assert!(!result.to_string().contains("private-note"));
        assert_eq!(
            result["error"]["field"].as_str(),
            (status == 422).then_some("spec.min_ir")
        );
    }
    let preview = f.post_raw("/preview", "research", r#"{"min_ir":-1e2}"#, 200);
    assert!(preview["selected_count"].as_u64().unwrap() > 0);
    assert_eq!(f.snapshot(), before);
    f.close().await;
    assert_eq!(connections.load(Ordering::Relaxed), 4);
}
