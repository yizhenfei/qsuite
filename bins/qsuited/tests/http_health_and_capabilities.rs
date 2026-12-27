mod common;

use axum::http::{Method, StatusCode};
use common::{api, fixture, get, request};
use qsuite_worker_proto::{PROTOCOL_VERSION, QSUITE_BUILD_ID};

#[tokio::test]
async fn health_and_capabilities_expose_consistent_build_and_protocol_metadata() {
    let (_dir, _manager, router) = fixture(None);

    let health = get(&router, "/api/health").await;
    assert_eq!(health["status"], "ok");
    assert_eq!(health["build_id"], QSUITE_BUILD_ID);
    assert_eq!(health["protocol_version"], PROTOCOL_VERSION);

    let caps = get(&router, "/api/capabilities").await;
    assert_eq!(caps["build_id"], QSUITE_BUILD_ID);
    assert_eq!(caps["protocol_version"], PROTOCOL_VERSION);

    let (status, mime, _body) = request(&router, Method::GET, "/api/health", None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(mime.starts_with("application/json"));

    let missing = api(
        &router,
        Method::GET,
        "/api/nonexistent-endpoint-check",
        None,
        StatusCode::NOT_FOUND,
    )
    .await;
    assert_eq!(missing["error"]["code"], "not_found");
}
