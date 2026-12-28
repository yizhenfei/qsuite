#![allow(dead_code)]

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Method, Request, StatusCode, header},
};
use qsuite_jobs::{JobManager, JobsConfig};
use qsuite_storage::config;
use qsuited::http::build_router;
use serde_json::Value;
use std::{fs, time::Duration};
use tempfile::TempDir;
use tower::ServiceExt as _;

pub mod factor_set_builds;

#[path = "../../../../crates/qsuite-jobs/tests/common/worker.rs"]
pub mod worker;

pub fn loopback_agent(timeout: Duration) -> ureq::Agent {
    // Auth can reject a POST before reading its body. Hyper may then close the socket
    // just after ureq's liveness check, so don't pool connections between requests.
    ureq::Agent::config_builder()
        .proxy(None)
        .http_status_as_error(false)
        .timeout_global(Some(timeout))
        .max_idle_connections(0)
        .build()
        .into()
}

pub fn fixture(hook: Option<qsuite_jobs::config::WaveHook>) -> (TempDir, JobManager, Router) {
    let dir = tempfile::tempdir().unwrap();
    let configuration = dir.path().join("qsuited.toml");
    fs::write(
        &configuration,
        "[paths]\nhome_dir = 'home'\nbackup_dir = 'backups'\nmarket_dir = 'shared'\nmarket_read_only = true",
    )
    .unwrap();
    let layout = config::resolve(Some(configuration)).unwrap();
    let manager = JobManager::new(JobsConfig {
        wave_hook: hook,
        qworker_bin: worker::binary(),
        ..JobsConfig::new(layout)
    })
    .unwrap();
    let router = build_router(manager.clone(), dir.path().join("web"));
    (dir, manager, router)
}

pub async fn request(
    router: &Router,
    method: Method,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, String, String) {
    let mut request = Request::builder().method(method).uri(uri);
    if body.is_some() {
        request = request.header(header::CONTENT_TYPE, "application/json");
    }
    let response = router
        .clone()
        .oneshot(
            request
                .body(body.map_or_else(Body::empty, |body| Body::from(body.to_string())))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let mime = response
        .headers()
        .get(header::CONTENT_TYPE)
        .map_or("", |value| value.to_str().unwrap())
        .to_owned();
    let bytes = to_bytes(response.into_body(), 2 * 1024 * 1024)
        .await
        .unwrap();
    (status, mime, String::from_utf8(bytes.to_vec()).unwrap())
}

pub async fn api(
    router: &Router,
    method: Method,
    uri: &str,
    body: Option<Value>,
    expected: StatusCode,
) -> Value {
    let (status, mime, raw) = request(router, method, uri, body).await;
    assert_eq!(status, expected, "{uri}: {raw}");
    assert!(mime.starts_with("application/json"), "{uri}: {mime}");
    serde_json::from_str(&raw).unwrap()
}

pub async fn get(router: &Router, uri: &str) -> Value {
    api(router, Method::GET, uri, None, StatusCode::OK).await
}
