mod common;

use axum::{
    body::{Body, to_bytes},
    http::{Method, Request, StatusCode, header},
};
use chrono::{Duration, Utc};
use common::{api, fixture, get};
use qsuite_storage::config::{ApiTokenConfig, ApiTokenRole, AuthConfig};
use qsuited::{auth::AuthService, http::build_router_with_auth};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::fs;
use tower::ServiceExt as _;

fn sha256_token(raw: &str) -> String {
    format!("sha256:{:x}", Sha256::digest(raw.as_bytes()))
}

#[tokio::test]
async fn status_exposes_compile_time_build_id_and_protocol_version() {
    let (_dir, _manager, router) = fixture(None);
    let status = get(&router, "/api/status").await;
    assert_eq!(
        status["build_id"],
        json!(qsuite_worker_proto::QSUITE_BUILD_ID)
    );
    assert_eq!(
        status["protocol_version"],
        json!(qsuite_worker_proto::PROTOCOL_VERSION)
    );
}

#[tokio::test]
async fn releases_handles_missing_files_and_rejects_out_of_range_limit() {
    let (_dir, _manager, router) = fixture(None);
    let resp = get(&router, "/api/releases").await;
    assert_eq!(resp["live"]["version"], json!(env!("CARGO_PKG_VERSION")));
    assert_eq!(
        resp["live"]["build_id"],
        json!(qsuite_worker_proto::QSUITE_BUILD_ID)
    );
    assert_eq!(
        resp["live"]["protocol_version"],
        json!(qsuite_worker_proto::PROTOCOL_VERSION)
    );
    assert!(!resp["live"]["short_sha"].as_str().unwrap().is_empty());
    assert!(resp["current_release"].is_null());
    assert_eq!(resp["history"], json!([]));

    for bad_uri in ["/api/releases?limit=0", "/api/releases?limit=21"] {
        let err = api(&router, Method::GET, bad_uri, None, StatusCode::BAD_REQUEST).await;
        assert_eq!(err["error"]["code"], "invalid_request");
    }
}

#[tokio::test]
async fn releases_parses_current_release_staleness_and_degrades_on_bad_inputs() {
    let (_dir, manager, router) = fixture(None);
    let current_path = manager.layout().home_dir.join("current_release.json");

    // 1. Fresh active observing release -> stale = false
    let now = Utc::now();
    let fresh_ts = now.to_rfc3339();
    fs::write(
        &current_path,
        json!({
            "schema_version": 1,
            "release_id": "rel-fresh",
            "action": "deploy",
            "stage": "observing",
            "target_sha": "3af67b33a4890000000000000000000000000000",
            "from_sha": "a61eca55fc870000000000000000000000000000",
            "target_build_id": "3af67b33a489-linux-x86_64",
            "has_migration": true,
            "started_at": fresh_ts,
            "updated_at": fresh_ts,
            "finished_at": null,
            "observation": {
                "round": 6,
                "total_rounds": 12,
                "last_verdict": "healthy"
            },
            "summary": null
        })
        .to_string(),
    )
    .unwrap();
    let resp = get(&router, "/api/releases").await;
    let cur = &resp["current_release"];
    assert_eq!(cur["release_id"], "rel-fresh");
    assert_eq!(cur["stage"], "observing");
    assert_eq!(cur["target_short"], "3af67b33a489");
    assert_eq!(cur["from_short"], "a61eca55fc87");
    assert_eq!(cur["has_migration"], true);
    assert_eq!(cur["stale"], false);
    assert_eq!(cur["observation"]["round"], 6);
    assert_eq!(cur["observation"]["total_rounds"], 12);
    assert_eq!(cur["observation"]["last_verdict"], "healthy");

    // 2. Active stage older than 30 minutes -> stale = true
    let stale_ts = (now - Duration::minutes(45)).to_rfc3339();
    fs::write(
        &current_path,
        json!({
            "release_id": "rel-stale",
            "stage": "building",
            "target_short": "111122223333",
            "started_at": stale_ts,
            "updated_at": stale_ts
        })
        .to_string(),
    )
    .unwrap();
    let resp_stale = get(&router, "/api/releases").await;
    assert_eq!(resp_stale["current_release"]["stage"], "building");
    assert_eq!(resp_stale["current_release"]["stale"], true);

    // 3. Terminal stage older than 30 minutes -> stale = false, host paths sanitized
    fs::write(
        &current_path,
        json!({
            "release_id": "rel-halted",
            "action": "rollback",
            "stage": "halted",
            "target_short": "a61eca55fc87",
            "from_short": "3af67b33a489",
            "started_at": stale_ts,
            "updated_at": stale_ts,
            "finished_at": stale_ts,
            "summary": "backup missing at /data/qsuite/backups/pre-release-a-to-b.db"
        })
        .to_string(),
    )
    .unwrap();
    let resp_halted = get(&router, "/api/releases").await;
    assert_eq!(resp_halted["current_release"]["stage"], "halted");
    assert_eq!(resp_halted["current_release"]["stale"], false);
    assert!(
        !resp_halted["current_release"]["summary"]
            .as_str()
            .unwrap()
            .contains("/data/qsuite")
    );

    // 4. Blank summary -> null; >240 char summary -> truncated with "..."
    fs::write(
        &current_path,
        json!({
            "release_id": "rel-trunc",
            "stage": "halted",
            "started_at": fresh_ts,
            "updated_at": fresh_ts,
            "summary": "   "
        })
        .to_string(),
    )
    .unwrap();
    assert!(get(&router, "/api/releases").await["current_release"]["summary"].is_null());

    fs::write(
        &current_path,
        json!({
            "release_id": "rel-long",
            "stage": "halted",
            "started_at": fresh_ts,
            "updated_at": fresh_ts,
            "summary": "x".repeat(280)
        })
        .to_string(),
    )
    .unwrap();
    let long_summary = get(&router, "/api/releases").await["current_release"]["summary"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(long_summary.chars().count(), 240);
    assert!(long_summary.ends_with("..."));

    // 5. Unknown stage / malformed JSON / oversized (>64 KiB) / unreadable dir -> graceful null (never 500)
    fs::write(
        &current_path,
        json!({
            "release_id": "rel-bad",
            "stage": "unknown_stage",
            "started_at": fresh_ts,
            "updated_at": fresh_ts
        })
        .to_string(),
    )
    .unwrap();
    assert!(get(&router, "/api/releases").await["current_release"].is_null());

    fs::write(&current_path, "{broken json").unwrap();
    assert!(get(&router, "/api/releases").await["current_release"].is_null());

    let huge = format!("{{\"pad\":\"{}\"}}", "x".repeat(70 * 1024));
    fs::write(&current_path, huge).unwrap();
    assert!(get(&router, "/api/releases").await["current_release"].is_null());

    fs::remove_file(&current_path).unwrap();
    fs::create_dir(&current_path).unwrap();
    assert!(get(&router, "/api/releases").await["current_release"].is_null());
}

#[tokio::test]
async fn releases_reads_bounded_history_tail_and_strips_host_paths() {
    let (_dir, manager, router) = fixture(None);
    let history_path = manager.layout().home_dir.join("release-history.jsonl");

    // Small file first (covers non-truncated path + bad lines + missing sha skipped)
    let small_lines = [
        "".to_owned(),
        "{not valid json}".to_owned(),
        json!({
            "deployed_at": "2026-12-26T00:00:00Z",
            "action": "deploy",
            "result": "succeeded"
        })
        .to_string(),
        json!({
            "deployed_at": "2026-12-26T01:00:00Z",
            "action": "deploy",
            "target_sha": "111111111111aaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "short_sha": "111111111111",
            "build_id": "111111111111-linux-x86_64",
            "prev_sha": "000000000000bbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            "has_migration": true,
            "pre_migration_backup": "/data/qsuite/backups/pre-release-000-to-111.db",
            "ci_verified": true,
            "protocol_version": 24,
            "result": "succeeded"
        })
        .to_string(),
    ];
    fs::write(&history_path, small_lines.join("\n") + "\n").unwrap();
    let small_resp = get(&router, "/api/releases?limit=5").await;
    let items = small_resp["history"].as_array().unwrap();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["short_sha"], "111111111111");
    assert_eq!(items[0]["prev_short"], "000000000000");
    assert_eq!(items[0]["has_migration"], true);
    assert!(items[0].get("pre_migration_backup").is_none());
    assert!(!small_resp.to_string().contains("/data/qsuite/backups"));

    // Large file > 80 KiB (exercises 64 KiB tail seek + partial first-line discard)
    let mut big_lines = Vec::new();
    for idx in 0..450usize {
        let short = format!("{idx:012x}");
        let prev = format!("{:012x}", idx.saturating_sub(1));
        big_lines.push(
            json!({
                "deployed_at": format!("2026-12-27T00:{:02}:{:02}Z", (idx / 60) % 60, idx % 60),
                "action": if idx % 10 == 0 { "rollback" } else { "deploy" },
                "target_sha": format!("{short}{}", "a".repeat(28)),
                "short_sha": short,
                "build_id": format!("{short}-linux-x86_64"),
                "prev_sha": format!("{prev}{}", "b".repeat(28)),
                "has_migration": idx % 5 == 0,
                "pre_migration_backup": format!("/data/qsuite/backups/pre-release-{prev}-to-{short}.db"),
                "ci_verified": true,
                "protocol_version": 24,
                "result": "succeeded"
            })
            .to_string(),
        );
    }
    big_lines.push("{corrupt trailing line".to_owned());
    let big_body = big_lines.join("\n") + "\n";
    assert!(big_body.len() > 80 * 1024);
    fs::write(&history_path, big_body).unwrap();

    let tail_resp = get(&router, "/api/releases?limit=5").await;
    let tail_items = tail_resp["history"].as_array().unwrap();
    assert_eq!(tail_items.len(), 5);
    assert_eq!(tail_items[0]["short_sha"], format!("{:012x}", 449));
    assert_eq!(tail_items[4]["short_sha"], format!("{:012x}", 445));
    assert!(!tail_resp.to_string().contains("/data/qsuite/backups"));

    // Pathological > 64 KiB file with zero newlines -> gracefully empty
    fs::write(&history_path, "x".repeat(70 * 1024)).unwrap();
    let empty_resp = get(&router, "/api/releases").await;
    assert_eq!(empty_resp["history"], json!([]));

    // Directory at history path -> graceful empty (never 500)
    fs::remove_file(&history_path).unwrap();
    fs::create_dir(&history_path).unwrap();
    let dir_resp = get(&router, "/api/releases").await;
    assert_eq!(dir_resp["history"], json!([]));
}

#[tokio::test]
async fn releases_enforces_rbac_across_roles() {
    let (dir, manager, _) = fixture(None);
    let auth_cfg = AuthConfig {
        api_tokens: vec![
            ApiTokenConfig {
                name: "ro".into(),
                role: ApiTokenRole::ReadOnly,
                token_hash: sha256_token("ro-secret"),
                enabled: true,
            },
            ApiTokenConfig {
                name: "res".into(),
                role: ApiTokenRole::Research,
                token_hash: sha256_token("res-secret"),
                enabled: true,
            },
            ApiTokenConfig {
                name: "adm".into(),
                role: ApiTokenRole::Admin,
                token_hash: sha256_token("adm-secret"),
                enabled: true,
            },
        ],
        ..Default::default()
    };
    let auth = AuthService::from_config(auth_cfg, &manager.layout().home_dir).unwrap();
    let router = build_router_with_auth(manager, dir.path().join("web"), auth);

    let send = |method: Method, token: Option<&'static str>| {
        let router = router.clone();
        async move {
            let mut req = Request::builder().method(method).uri("/api/releases");
            if let Some(tok) = token {
                req = req.header(header::AUTHORIZATION, format!("Bearer {tok}"));
            }
            let resp = router
                .oneshot(req.body(Body::empty()).unwrap())
                .await
                .unwrap();
            let status = resp.status();
            let body = to_bytes(resp.into_body(), 1024 * 1024).await.unwrap();
            (status, serde_json::from_slice::<Value>(&body).unwrap())
        }
    };

    // Unauthenticated -> 401
    let (s, _) = send(Method::GET, None).await;
    assert_eq!(s, StatusCode::UNAUTHORIZED);

    // ReadOnly / Research / Admin GET -> 200
    for tok in ["ro-secret", "res-secret", "adm-secret"] {
        let (s, body) = send(Method::GET, Some(tok)).await;
        assert_eq!(s, StatusCode::OK, "token={tok}");
        assert_eq!(
            body["live"]["protocol_version"],
            json!(qsuite_worker_proto::PROTOCOL_VERSION)
        );
    }

    // Non-admin write -> 403; Admin write -> 405
    for tok in ["ro-secret", "res-secret"] {
        let (s, _) = send(Method::POST, Some(tok)).await;
        assert_eq!(s, StatusCode::FORBIDDEN, "token={tok}");
    }
    let (s_adm_post, _) = send(Method::POST, Some("adm-secret")).await;
    assert_eq!(s_adm_post, StatusCode::METHOD_NOT_ALLOWED);
}
