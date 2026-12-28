mod common;

use axum::serve::ListenerExt;
use qsuite_storage::config::{ApiTokenConfig, ApiTokenRole, AuthConfig};
use qsuited::{auth::AuthService, http::build_router_with_auth};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn forbidden_eval_and_following_task_queries_use_separate_connections() {
    let (dir, manager, _) = common::fixture(None);
    let token = |name: &str, role| ApiTokenConfig {
        name: name.into(),
        role,
        enabled: true,
        token_hash: format!("sha256:{:x}", Sha256::digest(name)),
    };
    let auth = AuthService::from_config(
        AuthConfig {
            api_tokens: vec![
                token("research", ApiTokenRole::Research),
                token("readonly", ApiTokenRole::ReadOnly),
            ],
            ..Default::default()
        },
        &manager.layout().home_dir,
    )
    .unwrap();
    let router = build_router_with_auth(manager, dir.path().join("web"), auth);
    let connections = Arc::new(AtomicUsize::new(0));
    let accepted = Arc::clone(&connections);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let listener = listener.tap_io(move |_| {
        accepted.fetch_add(1, Ordering::Relaxed);
    });
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let http = common::loopback_agent(Duration::from_secs(90));
    let mut rejected = http
        .post(format!("{url}/api/studies/1/factor-evals"))
        .header("Authorization", "Bearer readonly")
        .header("Content-Type", "application/json")
        .send(json!({"factor":"1"}).to_string())
        .unwrap();
    assert_eq!(rejected.status(), 403);
    let error: Value =
        serde_json::from_str(&rejected.body_mut().read_to_string().unwrap()).unwrap();
    assert_eq!(error["error"]["code"], "forbidden_role");
    assert_eq!(connections.load(Ordering::Relaxed), 1);

    // Two successful queries expose pooling even if Hyper has already closed the 403 socket.
    for (role, expected) in [("research", 2), ("readonly", 3)] {
        let mut response = http
            .get(format!("{url}/api/tasks?status=failed"))
            .header("Authorization", format!("Bearer {role}"))
            .call()
            .unwrap();
        assert_eq!(response.status(), 200);
        let page: Value =
            serde_json::from_str(&response.body_mut().read_to_string().unwrap()).unwrap();
        assert_eq!(page["total"], 0);
        assert_eq!(page["items"], json!([]));
        assert_eq!(connections.load(Ordering::Relaxed), expected, "{role}");
    }
    server.abort();
    let _ = server.await;
}
