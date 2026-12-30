mod common;

use axum::{
    Router,
    body::Body,
    http::{Method, Request, StatusCode, header},
};
use common::{api, fixture};
use qsuited::{auth::AuthService, http::build_router_with_auth};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tower::ServiceExt as _;

async fn bearer(
    router: &Router,
    token: &str,
    method: Method,
    path: &str,
    body: Value,
) -> StatusCode {
    let request = Request::builder()
        .method(method)
        .uri(path)
        .header(header::HOST, "console.test")
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    router.clone().oneshot(request).await.unwrap().status()
}

#[tokio::test]
async fn read_only_can_query_missing_diagnoses_and_research_can_preview_backfill() {
    let (dir, manager, router) = fixture(None);
    manager.disable_auto_dispatch();
    let study = api(
        &router,
        Method::POST,
        "/api/studies",
        Some(json!({
            "name":"cne5","market":"cn_a","universe":"all-stock",
            "segments":[{"name":"train","start_date":"2024-01-01","end_date":"2024-01-31"}],
            "phases":[{"phase_kind":"factor_screening","segment_seq":1}]
        })),
        StatusCode::CREATED,
    )
    .await;
    let factor = api(
        &router,
        Method::POST,
        "/api/factors",
        Some(json!({
            "study":study["id"].to_string(),"name":"alpha_cne5","toml":"[steps]\noutput = 'close'"
        })),
        StatusCode::CREATED,
    )
    .await;
    let root = format!("/api/studies/{}/factors", study["id"]);
    let path = format!("{root}/{}/cne5", factor["id"]);
    let read = format!("{path}?segment=1&ret_kind=o2o&daily=true");
    let page = format!("{root}/cne5-backfill");
    let result = common::get(&router, &read).await;
    assert_eq!(result["status"], "missing");

    let cfg = toml::from_str(&format!(
        r#"
        [[api_tokens]]
        name = "reader"
        role = "readonly"
        token_hash = "sha256:{:x}"
        [[api_tokens]]
        name = "researcher"
        role = "research"
        token_hash = "sha256:{:x}"
    "#,
        Sha256::digest(b"reader"),
        Sha256::digest(b"researcher")
    ))
    .unwrap();
    let auth = AuthService::from_config(cfg, dir.path()).unwrap();
    let router = build_router_with_auth(manager, dir.path().join("web"), auth);
    for role in ["reader", "researcher"] {
        assert_eq!(
            bearer(&router, role, Method::GET, &read, Value::Null).await,
            StatusCode::OK
        );
    }
    for uri in [&path, &page] {
        assert_eq!(
            bearer(&router, "reader", Method::POST, uri, json!({"segment":1})).await,
            StatusCode::FORBIDDEN
        );
    }
    assert_eq!(
        bearer(
            &router,
            "researcher",
            Method::POST,
            &path,
            json!({"ret_kind":"invalid"})
        )
        .await,
        StatusCode::UNPROCESSABLE_ENTITY
    );
    assert_eq!(
        bearer(
            &router,
            "researcher",
            Method::POST,
            &page,
            json!({"segment":1,"scope":"accepted","apply":false})
        )
        .await,
        StatusCode::OK
    );
}

#[tokio::test]
async fn diagnostic_routes_reject_invalid_fields_before_study_lookup() {
    let (_dir, _manager, router) = fixture(None);
    let path = "/api/studies/missing/factors/1/cne5";
    for (uri, body, field) in [
        (path, json!({"ret_knd":"c2c"}), "ret_knd"),
        (path, json!({"ret_kind":"close"}), "ret_kind"),
        (
            "/api/studies/missing/factors/cne5-backfill",
            json!({"segment":1,"aply":true}),
            "aply",
        ),
        (
            "/api/studies/missing/factors/cne5-backfill",
            json!({}),
            "segment",
        ),
    ] {
        let err = api(
            &router,
            Method::POST,
            uri,
            Some(body),
            StatusCode::UNPROCESSABLE_ENTITY,
        )
        .await;
        assert_eq!(err["error"]["field"], field, "{err}");
    }
    let (status, _, body) = common::request(
        &router,
        Method::POST,
        path,
        Some(json!({"segment":1,"ret_kind":"o2o"})),
    )
    .await;
    assert!(
        matches!(status, StatusCode::NOT_FOUND | StatusCode::BAD_REQUEST),
        "{status} {body}"
    );
    for query in ["daily=1", "ret_kind=open", "segmnt=1"] {
        let err = api(
            &router,
            Method::GET,
            &format!("{path}?{query}"),
            None,
            StatusCode::BAD_REQUEST,
        )
        .await;
        assert_eq!(err["error"]["code"], "invalid_query");
    }
}
