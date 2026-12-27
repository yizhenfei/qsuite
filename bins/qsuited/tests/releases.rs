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

#[tokio::test]
async fn releases_tail_64k_boundary_preserves_complete_first_line() {
    let (_dir, manager, router) = fixture(None);
    let history_path = manager.layout().home_dir.join("release-history.jsonl");

    // Build 20 tail lines whose combined byte length is <= 65536, preceded by a header block
    // ending with '\n' at exact offset (file_len - 65536).
    let mut tail_lines = Vec::new();
    for idx in 1..=20usize {
        let short = format!("abcd{idx:08x}");
        let mut line = json!({
            "deployed_at": format!("2026-12-27T01:{:02}:00Z", idx),
            "action": "deploy",
            "target_sha": format!("{short}{}", "0".repeat(28)),
            "short_sha": short,
            "build_id": format!("{short}-linux-x86_64"),
            "prev_sha": format!("0000{idx:08x}{}", "1".repeat(28)),
            "has_migration": false,
            "ci_verified": true,
            "protocol_version": 24,
            "result": "succeeded"
        })
        .to_string();
        // Pad each line with spaces inside a dummy ignored field so 20 lines take ~65536 bytes.
        let pad_len = 3276usize.saturating_sub(line.len() + 14);
        line.pop();
        line.push_str(&format!(",\"pad\":\"{}\"}}", "p".repeat(pad_len)));
        tail_lines.push(line);
    }
    let tail_blob = tail_lines.join("\n") + "\n";
    assert!(tail_blob.len() <= 65536);
    // Construct a prefix that ends with '\n' so the last 65536 bytes begin cleanly on a line boundary.
    let mut prefix = String::new();
    let filler_line = format!(
        "{}\n",
        json!({
            "deployed_at": "2026-12-26T00:00:00Z",
            "action": "deploy",
            "target_sha": "ffffffffffff0000000000000000000000000000",
            "result": "succeeded"
        })
    );
    prefix.push_str(&filler_line);
    // Add a single comment/bad padding line ending with '\n' to make tail_blob sit at exact 64KiB tail
    let extra_needed = 65536 - tail_blob.len();
    let exact_tail = format!("{}{}", "\n".repeat(extra_needed), tail_blob);
    assert_eq!(exact_tail.len(), 65536);
    let full_content = format!("{prefix}{exact_tail}");
    assert!(full_content.len() > 65536);
    assert_eq!(
        full_content.as_bytes()[full_content.len() - 65536 - 1],
        b'\n'
    );
    fs::write(&history_path, full_content).unwrap();

    // Must return ALL 20 records (not 19!) because start_offset - 1 is '\n'.
    let resp = get(&router, "/api/releases?limit=20").await;
    let items = resp["history"].as_array().unwrap();
    assert_eq!(items.len(), 20);
    assert_eq!(items[0]["short_sha"], format!("abcd{:08x}", 20));
    assert_eq!(items[19]["short_sha"], format!("abcd{:08x}", 1));
}

#[tokio::test]
async fn releases_sanitizes_identifiers_results_and_secrets_across_roles() {
    let (dir, manager, _) = fixture(None);
    let home = manager.layout().home_dir.clone();
    let now_ts = Utc::now().to_rfc3339();

    fs::write(
        home.join("current_release.json"),
        json!({
            "release_id": "rel; password=leaked_rid",
            "action": "evil_action_secret",
            "stage": "halted",
            "target_sha": "3af67b33a4890000000000000000000000000000",
            "target_short": "oops",
            "target_build_id": "bad/path/../token=xyz",
            "from_short": "not_a_sha",
            "started_at": now_ts,
            "updated_at": now_ts,
            "finished_at": "not-a-timestamp",
            "observation": {
                "round": 2,
                "total_rounds": 12,
                "last_verdict": "leaked_verdict_token=1"
            },
            "summary": "6/12 [/data/qsuite/b(FAKE).db] (/data/qsuite/db(1)/qsuite.db?mode=ro:42) Authorization: Bearer auth_tok_99 authorization=Basic b64_cred_99 X-Api-Key: xk_888 secret_key=sk_777 db_password=xyz file:///data/qsuite/f.db \"/root/.ssh/my dir/id\" '/var/log/app.log' C:\\Users\\admin\\k.pem"
        })
        .to_string(),
    )
    .unwrap();

    let history_lines = [
        // Invalid deployed_at -> skipped
        json!({
            "deployed_at": "bad-ts",
            "action": "deploy",
            "target_sha": "1111111111110000000000000000000000000000",
            "result": "succeeded"
        })
        .to_string(),
        // Tampered short_sha="oops" but valid target_sha; malicious build_id, action, result -> cleaned
        json!({
            "deployed_at": "2026-12-27T02:00:00Z",
            "action": "custom_exec",
            "target_sha": "abcdef1234560000000000000000000000000000",
            "short_sha": "oops",
            "build_id": "token_leak_build",
            "prev_sha": "not-hex",
            "result": "failed: password=super_secret"
        })
        .to_string(),
        // Valid failed entry + valid build_id
        json!({
            "deployed_at": "2026-12-27T03:00:00Z",
            "action": "rollback",
            "target_sha": "123456abcdef0000000000000000000000000000",
            "build_id": "123456abcdef-linux-x86_64",
            "prev_sha": "abcdef1234560000000000000000000000000000",
            "result": "failed"
        })
        .to_string(),
    ];
    fs::write(
        home.join("release-history.jsonl"),
        history_lines.join("\n") + "\n",
    )
    .unwrap();

    // Also cover sanitize_identifier leading-punct and valid verdict variants via a second check
    let auth_cfg = AuthConfig {
        api_tokens: vec![
            ApiTokenConfig {
                name: "ro".into(),
                role: ApiTokenRole::ReadOnly,
                token_hash: sha256_token("ro-tok"),
                enabled: true,
            },
            ApiTokenConfig {
                name: "res".into(),
                role: ApiTokenRole::Research,
                token_hash: sha256_token("res-tok"),
                enabled: true,
            },
            ApiTokenConfig {
                name: "adm".into(),
                role: ApiTokenRole::Admin,
                token_hash: sha256_token("adm-tok"),
                enabled: true,
            },
        ],
        ..Default::default()
    };
    let auth = AuthService::from_config(auth_cfg, &home).unwrap();
    let router = build_router_with_auth(manager, dir.path().join("web"), auth);

    for tok in ["ro-tok", "res-tok", "adm-tok"] {
        let req = Request::builder()
            .method(Method::GET)
            .uri("/api/releases")
            .header(header::AUTHORIZATION, format!("Bearer {tok}"))
            .body(Body::empty())
            .unwrap();
        let resp = router.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = to_bytes(resp.into_body(), 1024 * 1024).await.unwrap();
        let raw_text = String::from_utf8(bytes.to_vec()).unwrap();
        let body: Value = serde_json::from_str(&raw_text).unwrap();

        for leaked in [
            "leaked_rid",
            "evil_action",
            "auth_tok_99",
            "b64_cred_99",
            "xk_888",
            "sk_777",
            "db_password=xyz",
            "super_secret",
            "token_leak_build",
            "leaked_verdict",
            "/data/qsuite",
            "FAKE",
            "db(1)",
            "mode=ro",
            "/root/.ssh",
            "/var/log",
            "C:\\Users",
            "oops",
        ] {
            assert!(
                !raw_text.contains(leaked),
                "role token={tok} leaked {leaked} in {raw_text}"
            );
        }

        let cur = &body["current_release"];
        assert_eq!(cur["release_id"], "unknown");
        assert_eq!(cur["action"], "unknown");
        assert_eq!(cur["target_short"], "3af67b33a489");
        assert!(cur["target_build_id"].is_null());
        assert!(cur["from_short"].is_null());
        assert!(cur["finished_at"].is_null());
        assert!(cur["observation"]["last_verdict"].is_null());
        let summary = cur["summary"].as_str().unwrap();
        assert!(summary.contains("[<path>]"), "summary={summary}");
        assert!(summary.contains("(<path>)"), "summary={summary}");
        assert!(summary.contains("[REDACTED]"));
        assert!(summary.contains("<path>"));
        assert!(summary.contains("6/12"));

        let hist = body["history"].as_array().unwrap();
        assert_eq!(hist.len(), 2);
        assert_eq!(hist[0]["action"], "rollback");
        assert_eq!(hist[0]["result"], "failed");
        assert_eq!(hist[0]["build_id"], "123456abcdef-linux-x86_64");
        assert_eq!(hist[1]["short_sha"], "abcdef123456");
        assert_eq!(hist[1]["action"], "unknown");
        assert!(hist[1]["build_id"].is_null());
        assert!(hist[1]["prev_short"].is_null());
        assert_eq!(hist[1]["result"], "unknown");
    }

    // Cover needs_review & hard_rollback verdicts and leading-non-alnum identifier rejection
    for verdict in ["needs_review", "hard_rollback"] {
        fs::write(
            home.join("current_release.json"),
            json!({
                "release_id": "-leading-dash",
                "action": "deploy",
                "stage": "observing",
                "target_build_id": "ok-build-1",
                "started_at": now_ts,
                "updated_at": now_ts,
                "observation": {
                    "round": 1,
                    "total_rounds": 3,
                    "last_verdict": verdict
                },
                "summary": "password: \"my \\\"secret\\\"!\" token=tok_123 secret: 'top_sec' api_key=\"k-999\" Bearer abc.def Basic dXNlcjpwYXNz /"
            })
            .to_string(),
        )
        .unwrap();
        let req = Request::builder()
            .method(Method::GET)
            .uri("/api/releases")
            .header(header::AUTHORIZATION, "Bearer adm-tok")
            .body(Body::empty())
            .unwrap();
        let resp = router.clone().oneshot(req).await.unwrap();
        let bytes = to_bytes(resp.into_body(), 1024 * 1024).await.unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["current_release"]["release_id"], "unknown");
        assert_eq!(body["current_release"]["target_build_id"], "ok-build-1");
        assert_eq!(
            body["current_release"]["observation"]["last_verdict"],
            verdict
        );
        let s2 = body["current_release"]["summary"].as_str().unwrap();
        for leaked in [
            "my",
            "tok_123",
            "top_sec",
            "k-999",
            "abc.def",
            "dXNlcjpwYXNz",
        ] {
            assert!(!s2.contains(leaked), "leaked {leaked} in {s2}");
        }
    }

    // Invalid timestamps + sensitive authorization identifier in current_release.json -> scrubbed + stale=true
    fs::write(
        home.join("current_release.json"),
        json!({
            "release_id": "rel-authorization-1",
            "action": "deploy",
            "stage": "building",
            "started_at": "password=leaked_start",
            "updated_at": "/data/qsuite/bad_ts",
            "finished_at": "Authorization: Bearer leak_fin"
        })
        .to_string(),
    )
    .unwrap();
    for tok in ["ro-tok", "res-tok", "adm-tok"] {
        let req = Request::builder()
            .method(Method::GET)
            .uri("/api/releases")
            .header(header::AUTHORIZATION, format!("Bearer {tok}"))
            .body(Body::empty())
            .unwrap();
        let resp = router.clone().oneshot(req).await.unwrap();
        let bytes = to_bytes(resp.into_body(), 1024 * 1024).await.unwrap();
        let raw_text = String::from_utf8(bytes.to_vec()).unwrap();
        let body: Value = serde_json::from_str(&raw_text).unwrap();
        for leaked in ["authorization", "leaked_start", "/data/qsuite", "leak_fin"] {
            assert!(!raw_text.contains(leaked), "leaked {leaked} for {tok}");
        }
        assert_eq!(body["current_release"]["release_id"], "unknown");
        assert_eq!(body["current_release"]["started_at"], "");
        assert_eq!(body["current_release"]["updated_at"], "");
        assert!(body["current_release"]["finished_at"].is_null());
        assert_eq!(body["current_release"]["stale"], true);
    }
}

#[tokio::test]
async fn releases_redacts_unquoted_spaced_paths_preserving_progress_text() {
    let (_dir, manager, router) = fixture(None);
    let current_path = manager.layout().home_dir.join("current_release.json");
    let now_ts = Utc::now().to_rfc3339();

    let cases: [(&str, &str, &[&str]); 6] = [
        (
            "failed reading /data/my dir/FAKE.db；继续下一轮",
            "failed reading <path>；继续下一轮",
            &["FAKE.db", "my dir"],
        ),
        (
            "open file:///data/my dir/sub folder/FAKE.db 进度 6/12",
            "open <path> 进度 6/12",
            &["FAKE.db", "sub folder"],
        ),
        (
            "load C:\\Program Files\\FAKE\\db.sqlite 正在回滚",
            "load <path> 正在回滚",
            &["Program", "Files", "FAKE", "db.sqlite"],
        ),
        (
            "load D:/My Data/sub dir/FAKE(1).db: access denied",
            "load <path>: access denied",
            &["My Data", "FAKE"],
        ),
        (
            "read ~/my dir/my file.db (round 2/12)",
            "read <path> (round 2/12)",
            &["my dir", "my file.db"],
        ),
        (
            "backup /data/my dir/FAKE.db and ~/other dir/FAKE2.db, next step",
            "backup <path> and <path>, next step",
            &["FAKE.db", "FAKE2.db", "my dir", "other dir"],
        ),
    ];

    for (raw_summary, expected, forbidden) in cases {
        fs::write(
            &current_path,
            json!({
                "release_id": "rel-sp-1",
                "action": "deploy",
                "stage": "halted",
                "started_at": now_ts,
                "updated_at": now_ts,
                "summary": raw_summary
            })
            .to_string(),
        )
        .unwrap();
        let resp = get(&router, "/api/releases").await;
        let out = resp["current_release"]["summary"]
            .as_str()
            .unwrap()
            .to_owned();
        assert_eq!(out, expected, "raw={raw_summary}");
        for tok in forbidden {
            assert!(!out.contains(tok), "leaked {tok} in {out}");
        }
    }
}

#[tokio::test]
async fn releases_shared_path_redaction_vectors_across_roles() {
    let raw_fixture = include_str!("../../../scripts/testdata/path_redaction_cases.json");
    let cases: Vec<Value> = serde_json::from_str(raw_fixture).expect("valid shared JSON fixture");
    assert!(cases.len() >= 80, "expected >= 80 shared vector cases");

    let (dir, manager, _) = fixture(None);
    let home = manager.layout().home_dir.clone();
    let current_path = home.join("current_release.json");
    let now_ts = Utc::now().to_rfc3339();

    let auth_cfg = AuthConfig {
        api_tokens: vec![
            ApiTokenConfig {
                name: "ro".into(),
                role: ApiTokenRole::ReadOnly,
                token_hash: sha256_token("vec-ro"),
                enabled: true,
            },
            ApiTokenConfig {
                name: "res".into(),
                role: ApiTokenRole::Research,
                token_hash: sha256_token("vec-res"),
                enabled: true,
            },
            ApiTokenConfig {
                name: "adm".into(),
                role: ApiTokenRole::Admin,
                token_hash: sha256_token("vec-adm"),
                enabled: true,
            },
        ],
        ..Default::default()
    };
    let auth = AuthService::from_config(auth_cfg, &home).unwrap();
    let router = build_router_with_auth(manager, dir.path().join("web"), auth);

    let tokens = ["vec-ro", "vec-res", "vec-adm"];
    let mut all_roles_checked: usize = 0;
    for (idx, case) in cases.iter().enumerate() {
        let id = case["id"].as_str().unwrap();
        let input = case["input"].as_str().unwrap();
        let expected = case["expected"].as_str().unwrap();
        let forbidden = case["forbidden"].as_array().unwrap();

        fs::write(
            &current_path,
            json!({
                "release_id": format!("rel-vec-{idx}"),
                "action": "deploy",
                "stage": "halted",
                "started_at": now_ts,
                "updated_at": now_ts,
                "summary": input
            })
            .to_string(),
        )
        .unwrap();

        // Rotate roles across all vectors, and check ALL 3 roles on the headline multi-word /
        // paren / CJK / deep-path cases.
        let role_slice: &[&str] = if matches!(
            id,
            "posix_multiword_filename_line"
                | "posix_space_inner_paren_ext_query_line"
                | "posix_zh_dir_space_ext_line"
                | "posix_deep_path_over_256_chars"
                | "posix_deep_path_body_over_256_chars"
                | "mixed_path_and_auth_basic"
        ) {
            all_roles_checked += 1;
            &tokens
        } else {
            &tokens[idx % 3..idx % 3 + 1]
        };

        for tok in role_slice {
            let req = Request::builder()
                .method(Method::GET)
                .uri("/api/releases")
                .header(header::AUTHORIZATION, format!("Bearer {tok}"))
                .body(Body::empty())
                .unwrap();
            let resp = router.clone().oneshot(req).await.unwrap();
            assert_eq!(resp.status(), StatusCode::OK, "case={id} tok={tok}");
            let bytes = to_bytes(resp.into_body(), 1024 * 1024).await.unwrap();
            let body: Value = serde_json::from_slice(&bytes).unwrap();
            let out = body["current_release"]["summary"]
                .as_str()
                .unwrap()
                .to_owned();
            assert_eq!(out, expected, "case={id} tok={tok} input={input}");
            for f in forbidden {
                let f_str = f.as_str().unwrap();
                assert!(
                    !out.contains(f_str),
                    "case={id} tok={tok} leaked {f_str} in {out}"
                );
            }
        }
    }
    assert_eq!(
        all_roles_checked, 6,
        "all 6 headline multi-role spot-check vectors must match real fixture IDs"
    );
}
