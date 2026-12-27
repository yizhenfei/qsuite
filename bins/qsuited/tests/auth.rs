#[expect(
    dead_code,
    reason = "shared test fixture module; auth.rs only uses market_fixture"
)]
#[path = "support/workbench.rs"]
mod workbench;

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{HeaderMap, Request, header},
};
use qsuite_jobs::{JobManager, JobsConfig};
use qsuite_storage::config::{self, AuthConfig};
use qsuited::{auth::AuthService, http::build_router_with_auth};
use serde_json::{Value, json};
use std::{
    fs,
    io::Write,
    path::Path,
    process::{Command, Output, Stdio},
};
use tower::ServiceExt as _;

fn hash(dir: &Path, password: &str) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_qsuited"))
        .current_dir(dir)
        .args([
            "--config",
            "missing.toml",
            "auth",
            "hash-password",
            "--password-stdin",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    writeln!(child.stdin.take().unwrap(), "{password}").unwrap();
    child.wait_with_output().unwrap()
}

async fn call(
    router: &Router,
    method: &str,
    path: &str,
    cookie: &str,
    origin: &str,
    body: Value,
    expected: u16,
) -> (HeaderMap, Value) {
    let mut req = Request::builder()
        .uri(path)
        .method(method)
        .header("host", "console.test")
        .header("cookie", cookie)
        .header("content-type", "application/json");
    if !origin.is_empty() {
        req = req.header("origin", origin);
    }
    let response = router
        .clone()
        .oneshot(req.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap();
    let (parts, body) = response.into_parts();
    let bytes = to_bytes(body, 1024 * 1024).await.unwrap();
    assert_eq!(
        parts.status,
        expected,
        "{method} {path}: {}",
        String::from_utf8_lossy(&bytes)
    );
    (parts.headers, serde_json::from_slice(&bytes).unwrap())
}

#[tokio::test]
async fn session_lifecycle_and_rate_limits() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();
    assert!(!hash(home, "").status.success());
    let output = hash(home, "secret ");
    assert!(output.status.success());
    let phc = String::from_utf8(output.stdout).unwrap();
    assert_eq!(phc.lines().count(), 1);
    assert!(phc.starts_with("$argon2id$v=19$m=19456,t=2,p=1$"));
    let file = home.join("qsuited.toml");
    let settings = format!(
        "[paths]\nhome_dir='data'\n[auth]\nusername='admin'\npassword_hash='{}'\nmax_failed_attempts=2",
        phc.trim()
    );
    fs::write(&file, settings).unwrap();
    let config = config::load(Some(file.clone())).unwrap().0.auth.unwrap();
    let manager = JobManager::new(JobsConfig::new(config::resolve(Some(file)).unwrap())).unwrap();
    let build = |cfg: Option<AuthConfig>| {
        let auth = cfg
            .map(|cfg| AuthService::from_config(cfg, &manager.layout().home_dir).unwrap())
            .unwrap_or_else(AuthService::disabled);
        build_router_with_auth(manager.clone(), home.join("web"), auth)
    };
    let public = build(None);
    call(&public, "GET", "/api/status", "", "", Value::Null, 200).await;
    let me = "/api/auth/me";
    assert_eq!(
        call(&public, "GET", me, "", "", Value::Null, 200).await.1,
        json!({"enabled":false,"authenticated":true,"username":null,"role":"admin","via_token":false})
    );
    let key = manager.layout().home_dir.join("auth_session.key");
    assert!(!key.exists());
    let router = build(Some(config.clone()));
    assert_eq!(fs::read_to_string(&key).unwrap().len(), 64);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(key).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    let index = router
        .clone()
        .oneshot(Request::get("/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(index.status(), 200);
    assert_eq!(
        call(&router, "GET", "/api/health", "", "", Value::Null, 200)
            .await
            .1,
        json!({
            "status": "ok",
            "build_id": qsuite_worker_proto::QSUITE_BUILD_ID,
            "protocol_version": qsuite_worker_proto::PROTOCOL_VERSION,
        })
    );
    assert_eq!(
        call(&router, "GET", me, "", "", Value::Null, 200).await.1,
        json!({"enabled":true,"role":null,"via_token":false,"authenticated":false,"username":null})
    );
    for path in [
        "/api/status",
        "/api/jobs",
        "/api/unknown",
        "/api/autoscaler",
    ] {
        assert_eq!(
            call(&router, "GET", path, "", "", Value::Null, 401).await.1,
            json!({"error":{"code":"unauthorized","message":"authentication required"}})
        );
    }
    for (method, path) in [
        ("PUT", "/api/autoscaler/settings"),
        ("POST", "/api/autoscaler/release-all"),
    ] {
        call(
            &router,
            method,
            path,
            "",
            "https://console.test",
            json!({}),
            401,
        )
        .await;
    }
    let login = "/api/auth/login";
    let logout = "/api/auth/logout";
    let good = json!({"username":"admin","password":"secret "});
    let bad = json!({"username":"admin","password":"wrong"});
    let wrong_user = json!({"username":"other","password":"secret "});
    for path in [login, logout] {
        call(
            &router,
            "POST",
            path,
            "",
            "https://evil.test",
            good.clone(),
            403,
        )
        .await;
    }
    let failure = call(&router, "POST", login, "", "", wrong_user, 401)
        .await
        .1;
    assert_eq!(failure["error"]["message"], "用户名或密码错误");
    let (headers, body) = call(
        &router,
        "POST",
        login,
        "",
        "https://console.test",
        good.clone(),
        200,
    )
    .await;
    assert_eq!(body, json!({"authenticated":true,"username":"admin"}));
    let set = headers[header::SET_COOKIE].to_str().unwrap();
    assert!(
        set.starts_with("qsuite_session=")
            && set.ends_with("; HttpOnly; SameSite=Lax; Path=/; Max-Age=2592000")
    );
    let cookie = set.split(';').next().unwrap();
    for path in ["/api/status", "/api/jobs"] {
        call(&router, "GET", path, cookie, "", Value::Null, 200).await;
    }
    for (method, path) in [
        ("POST", "/api/jobs"),
        ("PUT", "/api/factors/1"),
        ("PATCH", "/api/studies/1/factor-sets/1/meta"),
        ("DELETE", "/api/pricing/models/a"),
    ] {
        let (_, error) = call(
            &router,
            method,
            path,
            cookie,
            "https://console.test:9999",
            Value::Null,
            403,
        )
        .await;
        assert_eq!(
            error,
            json!({"error":{"code":"forbidden","message":"cross-origin request rejected"}})
        );
    }
    assert_eq!(
        call(&router, "POST", login, "", "", bad.clone(), 401)
            .await
            .1,
        failure
    );
    for credentials in [bad, good] {
        let (headers, body) = call(&router, "POST", login, "", "", credentials, 429).await;
        assert_eq!(body["error"]["code"], "rate_limited");
        let seconds = body["error"]["retry_after_secs"].as_u64().unwrap();
        assert!((1..=900).contains(&seconds));
        assert_eq!(headers[header::RETRY_AFTER], seconds.to_string());
    }
    drop(router);
    let restarted = build(Some(config.clone()));
    let (headers, body) = call(&restarted, "GET", me, cookie, "", Value::Null, 200).await;
    assert_eq!(
        body,
        json!({"authenticated":true,"enabled":true,"role":"admin","via_token":false,"username":"admin"})
    );
    assert!(!headers.contains_key(header::SET_COOKIE));
    let (headers, body) = call(&restarted, "POST", logout, cookie, "", Value::Null, 200).await;
    assert_eq!(body, json!({"authenticated":false}));
    assert_eq!(
        headers[header::SET_COOKIE],
        "qsuite_session=; HttpOnly; SameSite=Lax; Path=/; Max-Age=0"
    );
    let changed = build(Some(AuthConfig {
        password_hash: String::from_utf8(hash(home, "changed").stdout)
            .unwrap()
            .trim()
            .into(),
        ..config
    }));
    call(&changed, "GET", "/api/status", cookie, "", Value::Null, 401).await;
}

#[test]
fn rejects_invalid_auth_at_startup() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("bad.toml");
    for (username, field) in [("   ", "username"), ("admin", "password_hash")] {
        fs::write(&file,format!("[paths]\nhome_dir='data'\n[auth]\nusername='{username}'\npassword_hash='invalid-secret'")).unwrap();
        let output = Command::new(env!("CARGO_BIN_EXE_qsuited"))
            .arg("--config")
            .arg(&file)
            .output()
            .unwrap();
        let error = String::from_utf8(output.stderr).unwrap();
        assert!(
            !output.status.success() && error.contains(field) && !error.contains("invalid-secret"),
            "{error}"
        );
    }
}

fn generate(home: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_qsuited"))
        .current_dir(home)
        .args(["--config", "missing.toml", "auth", "gen-token", "--name"])
        .args(args)
        .output()
        .unwrap()
}

async fn bearer(
    router: &Router,
    method: &str,
    path: &str,
    token: &str,
    cookie: &str,
) -> (u16, Value) {
    bearer_body(router, method, path, token, cookie, json!({})).await
}

async fn bearer_body(
    router: &Router,
    method: &str,
    path: &str,
    token: &str,
    cookie: &str,
    payload: Value,
) -> (u16, Value) {
    let req = Request::builder()
        .method(method)
        .uri(path)
        .header(header::HOST, "console.test")
        .header(header::ORIGIN, "https://other.test")
        .header(header::AUTHORIZATION, format!("bEaReR {token}"))
        .header(header::COOKIE, cookie)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(payload.to_string()))
        .unwrap();
    let (parts, body) = router.clone().oneshot(req).await.unwrap().into_parts();
    assert!(!parts.headers.contains_key(header::SET_COOKIE));
    let bytes = to_bytes(body, 1024 * 1024).await.unwrap();
    (
        parts.status.as_u16(),
        serde_json::from_slice(&bytes).unwrap(),
    )
}

#[tokio::test]
async fn generated_tokens_enforce_roles_and_override_cookies() {
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();
    assert!(!generate(home, &[" "]).status.success());
    let password_hash = String::from_utf8(hash(home, "secret").stdout).unwrap();
    let mut settings = format!(
        "[paths]\nhome_dir='data'\n[auth]\nusername='admin'\npassword_hash='{}'\n",
        password_hash.trim()
    );
    let mut issue = |args: &[&str]| {
        let output = generate(home, args);
        assert!(output.status.success(), "{:?}", output.stderr);
        let stdout = String::from_utf8(output.stdout).unwrap();
        let (line, snippet) = stdout.split_once("\n\n").unwrap();
        let token = line.split_whitespace().last().unwrap();
        assert_eq!(
            URL_SAFE_NO_PAD
                .decode(token.strip_prefix("qs_pat_").unwrap())
                .unwrap()
                .len(),
            32
        );
        assert_eq!(stdout.matches(token).count(), 1);
        settings.push_str(snippet);
        token.to_owned()
    };
    let research = issue(&["team \"A\""]);
    let admin = issue(&["ops", "--role", "admin"]);
    let reader = issue(&["reader", "--role", "readonly"]);
    let file = home.join("qsuited.toml");
    fs::write(&file, settings).unwrap();
    let cfg = config::load(Some(file.clone())).unwrap().0.auth.unwrap();
    let mut jobs_cfg = JobsConfig::new(config::resolve(Some(file)).unwrap());
    jobs_cfg.worker.local_enabled = false;
    let manager = JobManager::new(jobs_cfg).unwrap();
    manager.disable_auto_dispatch();
    let service = AuthService::from_config(cfg, &manager.layout().home_dir).unwrap();
    let router = build_router_with_auth(manager, home.join("web"), service);
    let (headers, _) = call(
        &router,
        "POST",
        "/api/auth/login",
        "",
        "",
        json!({"username":"admin","password":"secret"}),
        200,
    )
    .await;
    let cookie = headers[header::SET_COOKIE]
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap();
    let me = "/api/auth/me";
    assert_eq!(
        bearer(&router, "GET", me, &research, cookie).await,
        (
            200,
            json!({"enabled":true,"authenticated":true,"username":"team \"A\"","role":"research","via_token":true})
        )
    );
    assert_eq!(
        bearer(&router, "GET", me, "bad", cookie).await,
        (
            200,
            json!({"enabled":true,"authenticated":false,"username":null,"role":null,"via_token":false})
        )
    );
    assert_eq!(
        bearer(&router, "GET", "/api/status", "bad", cookie).await,
        (
            401,
            json!({"error":{"code":"unauthorized","message":"invalid API token"}})
        )
    );
    assert_eq!(
        bearer(&router, "GET", "/api/status", &reader, "").await.0,
        403
    );
    assert_eq!(
        bearer(&router, "GET", "/api/capabilities", &reader, "")
            .await
            .0,
        200
    );
    assert_eq!(
        bearer(&router, "GET", "/api/status", &admin, "").await.0,
        200
    );
    let advance = "/api/studies/missing/advance";
    for (method, path, token) in [
        ("POST", advance, &research),
        ("POST", "/api/jobs", &research),
        ("DELETE", "/api/strategies/t", &research),
        ("PUT", "/api/settings/site", &research),
        ("POST", "/api/studies", &reader),
    ] {
        let (status, body) = bearer(&router, method, path, token, cookie).await;
        assert_eq!(status, 403, "{path} {body}");
        assert_eq!(body["error"]["code"], "forbidden_role");
        if path == advance {
            assert_eq!(
                body["error"]["message"],
                "study advance requires admin role (perform in Web console)"
            );
        }
    }
    let (status, body) = bearer(&router, "POST", advance, &admin, "").await;
    assert!(matches!(status, 400 | 404), "{body}");
    assert_eq!(
        body,
        call(&router, "POST", advance, cookie, "", json!({}), status)
            .await
            .1
    );

    let mut create = json!({
        "name": "rbac_status_guard",
        "universe": "000300.SH",
        "neutralize": "sector",
        "segments": [
            {"name": "train", "start_date": "2024-01-02", "end_date": "2024-06-28"},
            {"name": "holdout", "start_date": "2024-07-01", "end_date": "2024-12-31"}
        ],
        "phases": [
            {"phase_kind": "factor_screening", "segment_seq": 1},
            {"phase_kind": "holdout_audit", "segment_seq": 2}
        ]
    });
    create["set_default"] = json!(true);
    let mut admin_input = create.clone();
    admin_input["name"] = json!("admin_default");
    let (admin_status, default) =
        bearer_body(&router, "POST", "/api/studies", &admin, "", admin_input).await;
    assert_eq!(admin_status, 201);
    assert_eq!(default["is_default"], true);
    let (status, denied) = bearer_body(
        &router,
        "POST",
        "/api/studies",
        &research,
        "",
        create.clone(),
    )
    .await;
    assert_eq!(status, 403);
    assert_eq!(denied["error"]["code"], "forbidden_role");
    create["set_default"] = json!(false);
    let (status, created) = bearer_body(
        &router,
        "POST",
        "/api/studies",
        &research,
        "",
        create.clone(),
    )
    .await;
    assert_eq!(status, 201, "{created}");
    assert_eq!(created["is_default"], false);
    let (_, unchanged) = bearer(
        &router,
        "GET",
        &format!("/api/studies/{}", default["id"]),
        &admin,
        "",
    )
    .await;
    assert_eq!(unchanged["study"]["is_default"], true);
    let study_url = format!("/api/studies/{}", created["id"]);

    let (status, updated) = bearer_body(
        &router,
        "PUT",
        &study_url,
        &research,
        "",
        json!({"description": "research metadata update"}),
    )
    .await;
    assert_eq!(status, 200, "{updated}");
    assert_eq!(updated["study"]["description"], "research metadata update");

    let (status, err) = bearer_body(
        &router,
        "PUT",
        &study_url,
        &research,
        "",
        json!({"status": "active"}),
    )
    .await;
    assert_eq!(status, 403, "active: {err}");
    assert_eq!(err["error"]["code"], "forbidden_role");

    let (status, current) = bearer(&router, "GET", &study_url, &research, "").await;
    assert_eq!(status, 200);
    assert_eq!(current["study"]["status"], "active");

    let (status, voided) = bearer_body(
        &router,
        "PUT",
        &study_url,
        &research,
        "",
        json!({"status": "voided"}),
    )
    .await;
    assert_eq!(status, 200, "{voided}");
    assert_eq!(voided["study"]["status"], "voided");

    // Reopening a voided study via research must still return 403 before 409.
    let (status, err) = bearer_body(
        &router,
        "PUT",
        &study_url,
        &research,
        "",
        json!({"status": "active"}),
    )
    .await;
    assert_eq!(status, 403, "reopen voided: {err}");
    assert_eq!(err["error"]["code"], "forbidden_role");

    let (status, range) = bearer_body(
        &router,
        "POST",
        "/api/mining-arenas",
        &admin,
        "",
        json!({
            "market": "cn_a",
            "bar_interval": "1d",
            "fee_bps": 0.0,
            "name": "rbac_range",
            "universe": "all-stock",
            "benchmark": "000300.SH",
            "min_list_days": 60,
            "neutralize": "industry",
            "exec_price": "open",
            "start_date": "2020-01-02",
            "end_date": "2024-12-31"
        }),
    )
    .await;
    assert_eq!(status, 201, "{range}");
    let rid = range["id"].as_i64().unwrap();

    // Research role is forbidden from mutating existing mining arenas, mining jobs, range GRU, or range factor status.
    for (method, path, body) in [
        (
            "PUT",
            format!("/api/mining-arenas/{rid}"),
            json!({"description": "x"}),
        ),
        (
            "POST",
            "/api/jobs".to_string(),
            json!({"mining_range_id": rid, "model_id": 1, "config_toml": "[llm]"}),
        ),
        (
            "POST",
            format!("/api/mining-arenas/{rid}/gru-runs"),
            json!({"mode": "train"}),
        ),
        (
            "PUT",
            format!("/api/mining-arenas/{rid}/factors/1"),
            json!({"status": "rejected"}),
        ),
    ] {
        let (st, err) = bearer_body(&router, method, &path, &research, "", body).await;
        assert_eq!(st, 403, "{method} {path}: {err}");
        assert_eq!(err["error"]["code"], "forbidden_role");
    }

    // Research role IS allowed to create global factors and submit/cancel range factor-evals.
    let (st, factor) = bearer_body(
        &router,
        "POST",
        "/api/factors",
        &research,
        "",
        json!({"market": "cn_a", "name": "res_f", "toml": "[steps]\noutput = 'close'"}),
    )
    .await;
    assert_eq!(st, 201, "{factor}");
    let (st, eval) = bearer_body(
        &router,
        "POST",
        &format!("/api/mining-arenas/{rid}/factor-evals"),
        &research,
        "",
        json!({"factor": factor["id"].to_string()}),
    )
    .await;
    assert_eq!(st, 202, "{eval}");
    let (st, cancel) = bearer_body(
        &router,
        "POST",
        &format!(
            "/api/mining-arenas/{rid}/factor-evals/{}/cancel",
            eval["eval_id"].as_str().unwrap()
        ),
        &research,
        "",
        json!({}),
    )
    .await;
    assert_eq!(st, 200, "{cancel}");
}

async fn bearer_status(router: &Router, method: &str, path: &str, token: &str) -> u16 {
    let req = Request::builder()
        .method(method)
        .uri(path)
        .header(header::HOST, "console.test")
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .body(Body::empty())
        .unwrap();
    router.clone().oneshot(req).await.unwrap().status().as_u16()
}

#[tokio::test]
async fn research_rbac_ownership_and_sanitization_matrix() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();
    let password_hash = String::from_utf8(hash(home, "secret").stdout).unwrap();
    let mut settings = format!(
        "[paths]\nhome_dir='data'\n[auth]\nusername='admin'\npassword_hash='{}'\n",
        password_hash.trim()
    );
    let mut issue = |args: &[&str]| {
        let output = generate(home, args);
        assert!(output.status.success(), "{:?}", output.stderr);
        let stdout = String::from_utf8(output.stdout).unwrap();
        let (line, snippet) = stdout.split_once("\n\n").unwrap();
        let token = line.split_whitespace().last().unwrap();
        settings.push_str(snippet);
        token.to_owned()
    };
    let research_a = issue(&["team-a"]);
    let research_b = issue(&["team-b"]);
    let admin = issue(&["ops", "--role", "admin"]);
    let reader = issue(&["reader", "--role", "readonly"]);
    let file = home.join("qsuited.toml");
    fs::write(&file, settings).unwrap();
    let cfg = config::load(Some(file.clone())).unwrap().0.auth.unwrap();
    let mut jobs_cfg = JobsConfig::new(config::resolve(Some(file)).unwrap());
    jobs_cfg.worker.local_enabled = false;
    let manager = JobManager::new(jobs_cfg).unwrap();
    manager.disable_auto_dispatch();
    let service = AuthService::from_config(cfg, &manager.layout().home_dir).unwrap();
    let router = build_router_with_auth(manager.clone(), home.join("web"), service);

    // 1. GET & HEAD denied on sensitive admin routes for ReadOnly and Research.
    for path in [
        "/api/status",
        "/api/workers",
        "/api/autoscaler",
        "/api/alerts",
        "/api/settings/site",
        "/api/llm/providers",
        "/api/pricing/sources",
        "/api/jobs",
    ] {
        for method in ["GET", "HEAD"] {
            assert_eq!(
                bearer_status(&router, method, path, &reader).await,
                403,
                "reader {method} {path}"
            );
            assert_eq!(
                bearer_status(&router, method, path, &research_a).await,
                403,
                "research {method} {path}"
            );
            assert_eq!(
                bearer_status(&router, method, path, &admin).await,
                200,
                "admin {method} {path}"
            );
        }
    }
    for path in ["/api/capabilities", "/api/studies", "/api/tasks"] {
        assert_eq!(bearer_status(&router, "GET", path, &reader).await, 200);
        assert_eq!(bearer_status(&router, "GET", path, &research_a).await, 200);
    }

    // 2. Unknown write fields are rejected with 400.
    let (status, study) = bearer_body(
        &router,
        "POST",
        "/api/studies",
        &admin,
        "",
        json!({
            "name": "rbac_owner_study",
            "universe": "all-stock",
            "neutralize": "sector",
            "set_default": true,
            "segments": [
                {"name": "train", "start_date": "2024-01-02", "end_date": "2024-06-28"},
                {"name": "holdout", "start_date": "2024-07-01", "end_date": "2024-12-31"}
            ],
            "phases": [
                {"phase_kind": "factor_screening", "segment_seq": 1},
                {"phase_kind": "factor_combine", "segment_seq": 1},
                {"phase_kind": "strategy_backtest", "segment_seq": 1},
                {"phase_kind": "holdout_audit", "segment_seq": 2}
            ]
        }),
    )
    .await;
    assert_eq!(status, 201, "{study}");
    let sid = study["id"].as_i64().unwrap();
    let (status, unknown) = bearer_body(
        &router,
        "PUT",
        &format!("/api/studies/{sid}"),
        &research_a,
        "",
        json!({"description": "ok", "unexpected_field": 1}),
    )
    .await;
    assert_eq!(status, 422, "{unknown}");
    assert_eq!(unknown["error"]["code"], "invalid_json");

    // Seed a factor and a strategy for domain submissions.
    let (status, factor) = bearer_body(
        &router,
        "POST",
        "/api/factors",
        &research_a,
        "",
        json!({"name": "rbac_f", "toml": "[steps]\noutput = 'close'"}),
    )
    .await;
    assert_eq!(status, 201, "{factor}");
    let fid = factor["id"].as_i64().unwrap();
    let (ro_attach_status, _) = bearer_body(
        &router,
        "POST",
        &format!("/api/studies/{sid}/factors"),
        &reader,
        "",
        json!({"factor": fid.to_string()}),
    )
    .await;
    assert_eq!(ro_attach_status, 403);
    let (attach_status, attached) = bearer_body(
        &router,
        "POST",
        &format!("/api/studies/{sid}/factors"),
        &research_a,
        "",
        json!({"factor": fid.to_string()}),
    )
    .await;
    assert_eq!(attach_status, 201, "{attached}");
    let _fid = fid;
    let (status, strategy) = bearer_body(
        &router,
        "POST",
        "/api/strategies",
        &research_a,
        "",
        json!({"name": "rbac_strat", "source_code": "pub fn x() {}"}),
    )
    .await;
    assert_eq!(status, 201, "{strategy}");
    let strat_id = strategy["strategy"]["id"].as_i64().unwrap();

    // 3. Admin creates a mining range + mining job; verify non-Admin cannot see it in list/count/detail/events.
    let (r_status, range) = bearer_body(
        &router,
        "POST",
        "/api/mining-arenas",
        &admin,
        "",
        json!({
            "market": "cn_a",
            "bar_interval": "1d",
            "fee_bps": 0.0,
            "name": "rbac_owner_range",
            "universe": "all-stock",
            "benchmark": "000300.SH",
            "min_list_days": 60,
            "neutralize": "sector",
            "exec_price": "open",
            "start_date": "2024-01-02",
            "end_date": "2024-06-28"
        }),
    )
    .await;
    assert_eq!(r_status, 201, "{range}");
    let rid = range["id"].as_i64().unwrap();
    // Verify /api/mining-arenas/{id}/rejections RBAC: readable by Admin, Research, ReadOnly.
    for tok in [&admin, &research_a, &reader] {
        let (rej_status, rej_body) = bearer_body(
            &router,
            "GET",
            &format!("/api/mining-arenas/{rid}/rejections"),
            tok,
            "",
            json!(null),
        )
        .await;
        assert_eq!(rej_status, 200, "{rej_body}");
    }
    let (ro_post, _) = bearer_body(
        &router,
        "POST",
        "/api/mining-arenas",
        &reader,
        "",
        json!({"name": "ro_arena"}),
    )
    .await;
    assert_eq!(ro_post, 403);
    let (status, mining_job) = bearer_body(
        &router,
        "POST",
        "/api/jobs",
        &admin,
        "",
        json!({"mining_arena_id": rid, "model_id": 1, "config_toml": "[llm]\n[eval]\nuniverse='all-stock'\n", "cost_policy": {"max_cost_per_factor": "1", "window_secs": 60}}),
    )
    .await;
    assert_eq!(status, 202, "{mining_job}");
    let mining_id = mining_job["id"].as_i64().unwrap();
    let (status, tasks_research) = bearer(&router, "GET", "/api/tasks", &research_a, "").await;
    assert_eq!(status, 200);
    assert!(
        tasks_research["items"]
            .as_array()
            .unwrap()
            .iter()
            .all(|t| t["task_id"] != mining_id)
    );
    assert_eq!(
        bearer_status(
            &router,
            "GET",
            &format!("/api/tasks/{mining_id}"),
            &research_a
        )
        .await,
        404
    );
    assert_eq!(
        bearer_status(
            &router,
            "GET",
            &format!("/api/tasks/{mining_id}/events"),
            &reader
        )
        .await,
        404
    );
    for tok in [&research_a, &reader] {
        assert_eq!(
            bearer_status(&router, "GET", &format!("/api/tasks/{mining_id}/logs"), tok).await,
            404
        );
    }
    assert_eq!(
        bearer_body(
            &router,
            "POST",
            &format!("/api/tasks/{mining_id}/cancel"),
            &research_a,
            "",
            json!({"expected_state_version": 1}),
        )
        .await
        .0,
        404
    );

    // 4. research_a submits Seed, FactorEval, Combine, Gru, Backtest, Curation tasks.
    let (s, seed) = bearer_body(
        &router,
        "POST",
        &format!("/api/studies/{sid}/seed"),
        &research_a,
        "",
        json!({"auto_curate": false}),
    )
    .await;
    assert_eq!(s, 202, "{seed}");
    let seed_id = seed["id"].as_i64().unwrap();

    let (s, fe) = bearer_body(
        &router,
        "POST",
        &format!("/api/studies/{sid}/factor-evals"),
        &research_a,
        "",
        json!({"factor": "rbac_f"}),
    )
    .await;
    assert_eq!(s, 202, "{fe}");
    let fe_id = fe["eval_id"].as_str().unwrap().to_owned();
    let fe_task = fe["task_id"].as_i64().unwrap();

    manager
        .db_pool()
        .write_tx(|tx| {
            tx.execute(
                "INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at)
                 VALUES(?1,?2,'accepted','manual','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')
                 ON CONFLICT(study_id,factor_id) DO UPDATE SET status='accepted'",
                rusqlite::params![sid, _fid],
            )?;
            Ok::<_, rusqlite::Error>(())
        })
        .unwrap();
    let (s, fs) = bearer_body(
        &router,
        "POST",
        &format!("/api/studies/{sid}/factor-sets"),
        &research_a,
        "",
        json!({"name": "rbac_fs", "factor_ids": [_fid]}),
    )
    .await;
    assert_eq!(s, 201, "{fs}");
    let fsid = fs["id"].as_i64().unwrap();
    let (s, gru) = bearer_body(
        &router,
        "POST",
        &format!("/api/studies/{sid}/gru-combines"),
        &research_a,
        "",
        json!({"mode": "train", "device": "cpu", "name": "rbac_gru", "factor_set_id": fsid}),
    )
    .await;
    assert_eq!(s, 202, "{gru}");
    let gru_id = gru["id"].as_i64().unwrap();

    let (s, curation) = bearer_body(
        &router,
        "POST",
        "/api/curation/run",
        &research_a,
        "",
        json!({"mode": "incremental"}),
    )
    .await;
    assert_eq!(s, 202, "{curation}");
    let curation_task = curation["task_id"].as_i64().unwrap();

    // research_b gets 403 WITHOUT leaking target details on unified and domain cancel endpoints.
    for (path, body) in [
        (
            format!("/api/tasks/{seed_id}/cancel"),
            json!({"expected_state_version": 1}),
        ),
        (
            format!("/api/tasks/{fe_task}/cancel"),
            json!({"expected_state_version": 1}),
        ),
        (
            format!("/api/tasks/{gru_id}/cancel"),
            json!({"expected_state_version": 1}),
        ),
        (
            format!("/api/tasks/{curation_task}/cancel"),
            json!({"expected_state_version": 1}),
        ),
        (
            format!("/api/studies/{sid}/seed-runs/{seed_id}/cancel"),
            json!({}),
        ),
        (
            format!("/api/studies/{sid}/factor-evals/{fe_id}/cancel"),
            json!({}),
        ),
        (
            format!("/api/studies/{sid}/gru-combines/{gru_id}/cancel"),
            json!({}),
        ),
    ] {
        let (st, err) = bearer_body(&router, "POST", &path, &research_b, "", body).await;
        assert_eq!(st, 403, "{path}: {err}");
        assert_eq!(err["error"]["code"], "forbidden_role", "{path}: {err}");
        assert!(err.get("current").is_none(), "must not leak current: {err}");
    }

    // Legacy NULL-owner task cannot be cancelled by research_a (403).
    let legacy_task = manager
        .db_pool()
        .write_tx(|tx| {
            qsuite_storage::tasks::TaskStore::create_task_in(
                tx,
                qsuite_storage::tasks::TaskKind::Backtest,
                "legacy",
                Some(sid),
                qsuite_storage::tasks::TaskPriority::Normal,
                None,
                "2026-01-01T00:00:00Z",
            )
        })
        .unwrap();
    let (st, err) = bearer_body(
        &router,
        "POST",
        &format!("/api/tasks/{legacy_task}/cancel"),
        &research_a,
        "",
        json!({"expected_state_version": 1}),
    )
    .await;
    assert_eq!(st, 403, "{err}");

    // Stale expected_state_version returns 409 with sanitized current summary to owner.
    let (st, conflict) = bearer_body(
        &router,
        "POST",
        &format!("/api/tasks/{seed_id}/cancel"),
        &research_a,
        "",
        json!({"expected_state_version": 999}),
    )
    .await;
    assert_eq!(st, 409, "{conflict}");
    assert_eq!(conflict["task"]["task_id"], seed_id);
    assert!(conflict["task"].get("submitted_by").is_none());

    // research_a can cancel own tasks via domain and unified endpoints.
    assert_eq!(
        bearer_body(
            &router,
            "POST",
            &format!("/api/studies/{sid}/seed-runs/{seed_id}/cancel"),
            &research_a,
            "",
            json!({}),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        bearer_body(
            &router,
            "POST",
            &format!("/api/studies/{sid}/factor-evals/{fe_id}/cancel"),
            &research_a,
            "",
            json!({}),
        )
        .await
        .0,
        200
    );
    let gru_ver = bearer(
        &router,
        "GET",
        &format!("/api/tasks/{gru_id}"),
        &research_a,
        "",
    )
    .await
    .1["state_version"]
        .as_i64()
        .unwrap();
    assert_eq!(
        bearer_body(
            &router,
            "POST",
            &format!("/api/tasks/{gru_id}/cancel"),
            &research_a,
            "",
            json!({"expected_state_version": gru_ver}),
        )
        .await
        .0,
        200
    );
    // Ended GRU run still returns 403 (not 409) to research_b (single-tx auth before status check).
    assert_eq!(
        bearer_body(
            &router,
            "POST",
            &format!("/api/studies/{sid}/gru-combines/{gru_id}/cancel"),
            &research_b,
            "",
            json!({}),
        )
        .await
        .0,
        403
    );

    // 5. Sentinel host-path & Bearer token sanitization in task, event, and strategy outputs.
    let sentinel_path = "/Users/secret-host/private/file.rs";
    let sentinel_tok = "Bearer sk-secret123";
    manager
        .db_pool()
        .write_tx(|tx| {
            tx.execute(
                "UPDATE tasks SET error_message=?1 WHERE task_id=?2",
                rusqlite::params![format!("failed at {sentinel_path} with {sentinel_tok}"), seed_id],
            )?;
            tx.execute(
                "INSERT INTO task_events(task_id,run_epoch,event_kind,detail_json,created_at) VALUES(?1,0,'error',?2,'2026-01-01T00:00:00Z')",
                rusqlite::params![seed_id, json!({"path": sentinel_path, "auth": sentinel_tok}).to_string()],
            )?;
            tx.execute(
                "UPDATE strategies SET last_compile_output=?1 WHERE id=?2",
                rusqlite::params![format!("rustc error {sentinel_path} {sentinel_tok}"), strat_id],
            )?;
            Ok::<_, rusqlite::Error>(())
        })
        .unwrap();

    for role_tok in [&research_a, &reader] {
        let (_, task_json) = bearer(
            &router,
            "GET",
            &format!("/api/tasks/{seed_id}"),
            role_tok,
            "",
        )
        .await;
        let (_, events_json) = bearer(
            &router,
            "GET",
            &format!("/api/tasks/{seed_id}/events"),
            role_tok,
            "",
        )
        .await;
        let (logs_status, logs_json) = bearer(
            &router,
            "GET",
            &format!("/api/tasks/{seed_id}/logs"),
            role_tok,
            "",
        )
        .await;
        assert_eq!(logs_status, 200, "{logs_json}");
        let (_, strat_json) =
            bearer(&router, "GET", "/api/strategies/rbac_strat", role_tok, "").await;
        let (_, seed_json) = bearer(
            &router,
            "GET",
            &format!("/api/studies/{sid}/seed-runs/{seed_id}"),
            role_tok,
            "",
        )
        .await;
        for (label, v) in [
            ("task", task_json),
            ("events", events_json),
            ("logs", logs_json),
            ("strategy", strat_json),
            ("seed", seed_json),
        ] {
            let text = v.to_string();
            assert!(!text.contains(sentinel_path), "{label} leaked path: {text}");
            assert!(
                !text.contains("sk-secret123"),
                "{label} leaked token: {text}"
            );
        }
    }
    let (_, admin_strat) = bearer(&router, "GET", "/api/strategies/rbac_strat", &admin, "").await;
    assert!(
        admin_strat["strategy"]["last_compile_output"]
            .as_str()
            .unwrap()
            .contains(sentinel_path)
    );
}

#[tokio::test]
async fn study_data_routes_allow_research_and_deny_readonly() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();
    let password_hash = String::from_utf8(hash(home, "secret").stdout).unwrap();
    let mut settings = format!(
        "[paths]\nhome_dir='data'\n[auth]\nusername='admin'\npassword_hash='{}'\n",
        password_hash.trim()
    );
    let mut issue = |args: &[&str]| {
        let output = generate(home, args);
        assert!(output.status.success(), "{:?}", output.stderr);
        let stdout = String::from_utf8(output.stdout).unwrap();
        let (line, snippet) = stdout.split_once("\n\n").unwrap();
        let token = line.split_whitespace().last().unwrap();
        settings.push_str(snippet);
        token.to_owned()
    };
    let rs_tok = issue(&["team-rs"]);
    let ro_tok = issue(&["reader-ro", "--role", "readonly"]);
    let file = home.join("qsuited.toml");
    fs::write(&file, settings).unwrap();
    let cfg = config::load(Some(file.clone())).unwrap().0.auth.unwrap();
    let mut jobs_cfg = JobsConfig::new(config::resolve(Some(file)).unwrap());
    jobs_cfg.worker.local_enabled = false;
    let manager = JobManager::new(jobs_cfg).unwrap();
    manager.disable_auto_dispatch();
    let service = AuthService::from_config(cfg, &manager.layout().home_dir).unwrap();
    let router = build_router_with_auth(manager, home.join("web"), service);

    for (method, path, body) in [
        (
            "GET",
            "/api/studies/1/data/index?symbols=000300.SH&start=2024-01-01",
            "",
        ),
        (
            "POST",
            "/api/studies/1/data/market-stats",
            r#"{"start_date":"2024-01-01"}"#,
        ),
        ("GET", "/api/studies/1/data/market-stats/ms_1", ""),
        ("POST", "/api/studies/1/data/market-stats/ms_1/cancel", "{}"),
        ("GET", "/api/studies/1/data/market-stats/ms_1/chunks/0", ""),
    ] {
        let (st_ro, v_ro) = bearer(&router, method, path, &ro_tok, body).await;
        assert_eq!(st_ro, 403, "{method} {path}: {v_ro}");
        let (st_rs, v_rs) = bearer(&router, method, path, &rs_tok, body).await;
        assert_ne!(
            st_rs, 403,
            "research should pass auth on {method} {path}: {v_rs}"
        );
    }
}

#[tokio::test]
async fn new_research_routes_enforce_three_role_matrix() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();
    let password_hash = String::from_utf8(hash(home, "secret").stdout).unwrap();
    let mut settings = format!(
        "[paths]\nhome_dir='data'\n[auth]\nusername='admin'\npassword_hash='{}'\n",
        password_hash.trim()
    );
    let mut issue = |args: &[&str]| {
        let output = generate(home, args);
        assert!(output.status.success(), "{:?}", output.stderr);
        let stdout = String::from_utf8(output.stdout).unwrap();
        let (line, snippet) = stdout.split_once("\n\n").unwrap();
        let token = line.split_whitespace().last().unwrap();
        settings.push_str(snippet);
        token.to_owned()
    };
    let admin = issue(&["ops", "--role", "admin"]);
    let research = issue(&["team-rs"]);
    let reader = issue(&["reader-ro", "--role", "readonly"]);
    let file = home.join("qsuited.toml");
    fs::write(&file, settings).unwrap();
    let cfg = config::load(Some(file.clone())).unwrap().0.auth.unwrap();
    let mut jobs_cfg = JobsConfig::new(config::resolve(Some(file)).unwrap());
    jobs_cfg.worker.local_enabled = false;
    let manager = JobManager::new(jobs_cfg).unwrap();
    manager.disable_auto_dispatch();
    let service = AuthService::from_config(cfg, &manager.layout().home_dir).unwrap();
    let router = build_router_with_auth(manager.clone(), home.join("web"), service);

    let (st, study) = bearer_body(
        &router,
        "POST",
        "/api/studies",
        &admin,
        "",
        json!({
            "name": "rbac_new_routes",
            "universe": "all-stock",
            "neutralize": "sector",
            "set_default": true,
            "segments": [
                {"name": "train", "start_date": "2024-01-02", "end_date": "2024-06-28"},
                {"name": "holdout", "start_date": "2024-07-01", "end_date": "2024-12-31"}
            ],
            "phases": [
                {"phase_kind": "factor_screening", "segment_seq": 1},
                {"phase_kind": "factor_combine", "segment_seq": 1},
                {"phase_kind": "strategy_backtest", "segment_seq": 1},
                {"phase_kind": "holdout_audit", "segment_seq": 2}
            ]
        }),
    )
    .await;
    assert_eq!(st, 201, "{study}");
    let sid = study["id"].as_i64().unwrap();

    let mut fids = Vec::new();
    for (fname, expr) in [
        ("rbac_new_f1", "[steps]\noutput = 'close'"),
        ("rbac_new_f2", "[steps]\noutput = 'open'"),
    ] {
        let (st, factor) = bearer_body(
            &router,
            "POST",
            "/api/factors",
            &research,
            "",
            json!({"name": fname, "toml": expr}),
        )
        .await;
        assert_eq!(st, 201, "{factor}");
        let fid = factor["id"].as_i64().unwrap();
        manager
            .db_pool()
            .write_tx(|tx| {
                tx.execute(
                    "INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at)
                     VALUES(?1,?2,'accepted','manual','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')
                     ON CONFLICT(study_id,factor_id) DO UPDATE SET status='accepted'",
                    rusqlite::params![sid, fid],
                )?;
                Ok::<_, rusqlite::Error>(())
            })
            .unwrap();
        fids.push(fid);
    }

    let (st, fset) = bearer_body(
        &router,
        "POST",
        &format!("/api/studies/{sid}/factor-sets"),
        &research,
        "",
        json!({"name": "rbac_new_fs", "factor_ids": fids}),
    )
    .await;
    assert_eq!(st, 201, "{fset}");
    let fsid = fset["id"].as_i64().unwrap();

    let (st, combo) = bearer_body(
        &router,
        "POST",
        &format!("/api/studies/{sid}/combine-runs"),
        &research,
        "",
        json!({"factor_set_id": fsid, "combine_config": {"lgbm": {"max_depth": 3}}}),
    )
    .await;
    assert_eq!(st, 202, "{combo}");
    let cid = combo["id"].as_i64().unwrap();

    // Seed a strategy, a completed solo backtest run ("solo_bt"), and a phase-sweep group ("grp_rbac").
    let bt_store = manager.backtest_store();
    let strat = bt_store
        .create_strategy(&qsuite_backtest_store::CreateStrategyInput {
            name: "rbac_bt_strat".into(),
            market: "cn_a".into(),
            description: String::new(),
            factor_slots: vec![],
            param_specs: vec![],
            source_code: "fn main() {}".into(),
        })
        .unwrap();
    let build = bt_store
        .record_strategy_build_success(
            strat.strategy.id,
            &qsuite_backtest_store::RecordBuildSuccessInput {
                source_code: "fn main() {}".into(),
                source_sha256: "b".repeat(64),
                meta_name: "rbac_bt_strat".into(),
                meta_version: "0.1.0".into(),
                meta_description: String::new(),
                factor_slots: vec![],
                param_specs: vec![],
                compiler_output: String::new(),
                compile_duration_ms: 1,
                diagnostics: vec![],
            },
        )
        .unwrap();
    let solo_task = bt_store
        .create_backtest_task(
            sid,
            1,
            Some("solo_bt"),
            strat.strategy.id,
            build.id,
            &qsuite_backtest_store::BacktestTaskRequest::default(),
        )
        .unwrap();
    let make_grp_req = |off: u8| qsuite_backtest_store::BacktestTaskRequest {
        phase: Some(qsuite_backtest_store::BacktestPhase {
            group_id: "grp_rbac".into(),
            manifest_id: "m_rbac".into(),
            offset: off,
            count: 2,
            group_name: Some("grp_rbac_name".into()),
        }),
        ..Default::default()
    };
    let g0 = bt_store
        .create_backtest_task(sid, 1, None, strat.strategy.id, build.id, &make_grp_req(0))
        .unwrap();
    let g1 = bt_store
        .create_backtest_task(sid, 1, None, strat.strategy.id, build.id, &make_grp_req(1))
        .unwrap();
    // Explicitly mark synthetic tasks running before save_and_complete_backtest_task.
    manager
        .db_pool()
        .write_tx(|tx| {
            tx.execute(
                "UPDATE tasks SET status='running' WHERE task_id IN (?1, ?2, ?3) AND status='queued'",
                rusqlite::params![solo_task.id, g0.id, g1.id],
            )?;
            Ok::<_, rusqlite::Error>(())
        })
        .unwrap();
    let make_run = |cagr: f64, sharpe: f64| {
        let start: qsuite_core::TradeDate = "2024-01-02".parse().unwrap();
        let end: qsuite_core::TradeDate = "2024-01-03".parse().unwrap();
        qsuite_backtest_types::BacktestRunInput {
            market: "cn_a".into(),
            bar_interval: "1d".into(),
            quote_currency: "CNY".into(),
            max_leverage: 1.into(),
            total_funding_pnl: 0.into(),
            liquidation_count: 0,
            strategy_name: "rbac_bt_strat".into(),
            strategy_version: "0.1.0".into(),
            strategy_description: String::new(),
            start_date: start,
            end_date: end,
            data_latest_date: end,
            benchmark: None,
            initial_cash: 1_000_000.into(),
            config_json: json!({}),
            params: Default::default(),
            metrics: qsuite_backtest_types::BacktestMetrics {
                trading_days: 2,
                start_date: start,
                end_date: end,
                initial_cash: 1_000_000.into(),
                final_equity: 1_010_000.into(),
                total_return: Some(0.01),
                cagr: Some(cagr),
                benchmark_total_return: None,
                benchmark_annualized_return: None,
                excess_return: None,
                annualized_excess_return: None,
                volatility: Some(0.1),
                sharpe: Some(sharpe),
                sortino: None,
                max_drawdown: 0.02,
                max_drawdown_peak_date: Some(start),
                max_drawdown_trough_date: Some(end),
                max_drawdown_recovery_date: None,
                max_drawdown_days: 1,
                calmar: Some(cagr / 0.02),
                information_ratio: None,
                daily_win_rate: None,
                total_fills: 0,
                closed_trades: 0,
                trade_win_rate: None,
                profit_loss_ratio: None,
                avg_daily_turnover: None,
                turnover: Some(1.0),
                utilization: None,
                min_utilization: None,
                utilization_error: None,
                capacity_wan: None,
                cost_ratio: None,
                trades_per_year: None,
                total_commission: 0.into(),
                total_stamp_duty: 0.into(),
                total_dividend_tax: 0.into(),
                total_transfer_fee: 0.into(),
                total_slippage_cost: 0.into(),
                reject_stats: Default::default(),
                notices: Vec::new(),
                yearly: Vec::new(),
            },
            equity_curve: Vec::new(),
            trades: Vec::new(),
            timing: None,
            holdings_attribution: None,
        }
    };
    let solo_run = bt_store
        .save_and_complete_backtest_task(solo_task.id, "solo_bt", make_run(0.12, 1.2))
        .unwrap();
    bt_store
        .save_and_complete_backtest_task(g0.id, "grp_p0", make_run(0.10, 1.0))
        .unwrap();
    bt_store
        .save_and_complete_backtest_task(g1.id, "grp_p1", make_run(0.20, 2.0))
        .unwrap();

    // 1-4: ResearchOnly write routes (ReadOnly -> 403, Research -> 200, Admin -> 200).
    let dry_run_path = format!("/api/studies/{sid}/combine-runs/dry-run");
    let bt_meta_path = format!("/api/studies/{sid}/backtests/targets/solo_bt/meta");
    let cb_meta_path = format!("/api/studies/{sid}/combine-runs/{cid}/meta");
    let fs_meta_path = format!("/api/studies/{sid}/factor-sets/{fsid}/meta");
    for (method, path, payload) in [
        (
            "POST",
            dry_run_path.as_str(),
            json!({"factor_set_id": fsid, "combine_config": {"window_mode": "expanding"}}),
        ),
        (
            "PATCH",
            bt_meta_path.as_str(),
            json!({"add_tags": ["keep"], "note": "bt"}),
        ),
        (
            "PATCH",
            cb_meta_path.as_str(),
            json!({"add_tags": ["cand"], "note": "cb"}),
        ),
        (
            "PATCH",
            fs_meta_path.as_str(),
            json!({"add_tags": ["base"], "note": "fs"}),
        ),
    ] {
        let (st_ro, err_ro) =
            bearer_body(&router, method, path, &reader, "", payload.clone()).await;
        assert_eq!(st_ro, 403, "ReadOnly {method} {path}: {err_ro}");
        assert_eq!(err_ro["error"]["code"], "forbidden_role");

        let (st_rs, body_rs) =
            bearer_body(&router, method, path, &research, "", payload.clone()).await;
        assert_eq!(st_rs, 200, "Research {method} {path}: {body_rs}");
        if path == dry_run_path {
            assert_eq!(body_rs["valid"], true);
        }

        let (st_ad, body_ad) = bearer_body(&router, method, path, &admin, "", payload).await;
        assert_eq!(st_ad, 200, "Admin {method} {path}: {body_ad}");
    }

    // 5-7: ReadAll GET routes (ReadOnly -> 200, Research -> 200, Admin -> 200).
    for path in [
        format!("/api/studies/{sid}/backtest-groups/grp_rbac"),
        format!("/api/studies/{sid}/backtests/resolve/solo_bt"),
        format!("/api/studies/{sid}/backtests/resolve/grp_rbac_name"),
        format!("/api/tasks/{cid}/logs"),
    ] {
        for (role_name, tok) in [
            ("ReadOnly", &reader),
            ("Research", &research),
            ("Admin", &admin),
        ] {
            let (st, body) = bearer(&router, "GET", &path, tok, "").await;
            assert_eq!(st, 200, "{role_name} GET {path}: {body}");
        }
    }

    // AdminOnly destructive routes remain 403 for Research and ReadOnly.
    for (method, path) in [
        (
            "DELETE",
            format!("/api/studies/{sid}/backtests/{}", solo_run.id),
        ),
        ("DELETE", format!("/api/studies/{sid}/factor-sets/{fsid}")),
        ("POST", format!("/api/studies/{sid}/advance")),
    ] {
        for (role_name, tok) in [("ReadOnly", &reader), ("Research", &research)] {
            let (st, err) = bearer(&router, method, &path, tok, "").await;
            assert_eq!(st, 403, "{role_name} {method} {path}: {err}");
            assert_eq!(err["error"]["code"], "forbidden_role");
        }
    }
}

#[tokio::test]
async fn closed_study_readonly_hard_lock_full_http_rbac_matrix() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();
    let password_hash = String::from_utf8(hash(home, "secret").stdout).unwrap();
    let mut settings = format!(
        "[paths]\nhome_dir='data'\n[auth]\nusername='admin'\npassword_hash='{}'\n",
        password_hash.trim()
    );
    let mut issue = |args: &[&str]| {
        let output = generate(home, args);
        assert!(output.status.success(), "{:?}", output.stderr);
        let stdout = String::from_utf8(output.stdout).unwrap();
        let (line, snippet) = stdout.split_once("\n\n").unwrap();
        let token = line.split_whitespace().last().unwrap();
        settings.push_str(snippet);
        token.to_owned()
    };
    let admin = issue(&["adm-lock", "--role", "admin"]);
    let research = issue(&["res-lock", "--role", "research"]);
    let research_other = issue(&["res-other", "--role", "research"]);
    let file = home.join("qsuited.toml");
    fs::write(&file, settings).unwrap();
    let cfg = config::load(Some(file.clone())).unwrap().0.auth.unwrap();
    let layout = config::resolve(Some(file)).unwrap();
    let dates = workbench::market_fixture(&layout, 6, false);
    let mut jobs_cfg = JobsConfig::new(layout);
    jobs_cfg.worker.local_enabled = false;
    let manager = JobManager::new(jobs_cfg).unwrap();
    manager.disable_auto_dispatch();
    let service = AuthService::from_config(cfg, &manager.layout().home_dir).unwrap();
    let router = build_router_with_auth(manager.clone(), home.join("web"), service);

    // Seed strategy & build once for backtests.
    let bt_store = manager.backtest_store();
    let strat = bt_store
        .create_strategy(&qsuite_backtest_store::CreateStrategyInput {
            name: "lock_bt_strat".into(),
            market: "cn_a".into(),
            description: String::new(),
            factor_slots: vec![],
            param_specs: vec![],
            source_code: "fn main() {}".into(),
        })
        .unwrap();
    let build = bt_store
        .record_strategy_build_success(
            strat.strategy.id,
            &qsuite_backtest_store::RecordBuildSuccessInput {
                source_code: "fn main() {}".into(),
                source_sha256: "e".repeat(64),
                meta_name: "lock_bt_strat".into(),
                meta_version: "0.1.0".into(),
                meta_description: String::new(),
                factor_slots: vec![],
                param_specs: vec![],
                compiler_output: String::new(),
                compile_duration_ms: 1,
                diagnostics: vec![],
            },
        )
        .unwrap();

    // Seed two global factors (and an unattached one for attach test).
    let mut fids = Vec::new();
    for (name, expr) in [
        ("lock_f1", "[steps]\noutput='open'"),
        ("lock_f2", "[steps]\noutput='close'"),
    ] {
        let (st, created) = bearer_body(
            &router,
            "POST",
            "/api/factors",
            &research,
            "",
            json!({"toml": expr, "name": name}),
        )
        .await;
        assert_eq!(st, 201, "{created}");
        fids.push(created["id"].as_i64().unwrap());
    }
    let (st, unattached) = bearer_body(
        &router,
        "POST",
        "/api/factors",
        &research,
        "",
        json!({"toml": "[steps]\noutput='high'", "name": "lock_f_extra"}),
    )
    .await;
    assert_eq!(st, 201, "{unattached}");
    let extra_fid = unattached["id"].as_i64().unwrap();

    let s1_start = dates[0].to_string();
    let s1_end = dates[60].to_string();
    let s2_start = dates[61].to_string();
    let s2_end = dates[110].to_string();

    for target_terminal in ["completed", "voided"] {
        let study_name = format!("lock_study_{target_terminal}");
        let (st, study) = bearer_body(
            &router,
            "POST",
            "/api/studies",
            &admin,
            "",
            json!({
                "name": study_name,
                "description": "original description",
                "universe": "all-stock",
                "benchmark": "000300.SH",
                "min_list_days": 0,
                "neutralize": "none",
                "exec_price": "open",
                "segments": [
                    {"name": "研发段", "start_date": s1_start, "end_date": s1_end},
                    {"name": "留出段", "start_date": s2_start, "end_date": s2_end}
                ],
                "phases": [
                    {"phase_kind": "factor_screening", "segment_seq": 1},
                    {"phase_kind": "factor_combine", "segment_seq": 1},
                    {"phase_kind": "strategy_backtest", "segment_seq": 1},
                    {"phase_kind": "holdout_audit", "segment_seq": 2}
                ]
            }),
        )
        .await;
        assert_eq!(st, 201, "{study}");
        let sid = study["id"].as_i64().unwrap();

        for &fid in &fids {
            manager
                .db_pool()
                .write_tx(|tx| {
                    tx.execute(
                        "INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at)
                         VALUES(?1,?2,'accepted','manual','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')",
                        rusqlite::params![sid, fid],
                    )?;
                    Ok::<_, rusqlite::Error>(())
                })
                .unwrap();
        }
        let (st, fset) = bearer_body(
            &router,
            "POST",
            &format!("/api/studies/{sid}/factor-sets"),
            &research,
            "",
            json!({"name": format!("fs_{target_terminal}"), "factor_ids": fids}),
        )
        .await;
        assert_eq!(st, 201, "{fset}");
        let fsid = fset["id"].as_i64().unwrap();

        let (st, combo) = bearer_body(
            &router,
            "POST",
            &format!("/api/studies/{sid}/combine-runs"),
            &research,
            "",
            json!({"factor_set_id": fsid, "combine_config": {"lgbm": {"max_depth": 3}}}),
        )
        .await;
        assert_eq!(st, 202, "{combo}");
        let cid = combo["id"].as_i64().unwrap();

        let bt_task = bt_store
            .create_backtest_task(
                sid,
                1,
                Some(&format!("bt_{target_terminal}")),
                strat.strategy.id,
                build.id,
                &qsuite_backtest_store::BacktestTaskRequest::default(),
            )
            .unwrap();
        manager
            .db_pool()
            .write_tx(|tx| {
                tx.execute(
                    "UPDATE tasks SET status='running' WHERE task_id=?1",
                    [bt_task.id],
                )?;
                Ok::<_, rusqlite::Error>(())
            })
            .unwrap();
        let start_d = dates[0];
        let end_d = dates[10];
        let bt_run = bt_store
            .save_and_complete_backtest_task(
                bt_task.id,
                &format!("bt_hash_{target_terminal}"),
                qsuite_backtest_types::BacktestRunInput {
                    market: "cn_a".into(),
                    bar_interval: "1d".into(),
                    quote_currency: "CNY".into(),
                    max_leverage: 1.into(),
                    total_funding_pnl: 0.into(),
                    liquidation_count: 0,
                    strategy_name: "lock_bt_strat".into(),
                    strategy_version: "0.1.0".into(),
                    strategy_description: String::new(),
                    start_date: start_d,
                    end_date: end_d,
                    data_latest_date: end_d,
                    benchmark: None,
                    initial_cash: 1_000_000.into(),
                    config_json: json!({}),
                    params: Default::default(),
                    metrics: qsuite_backtest_types::BacktestMetrics {
                        trading_days: 10,
                        start_date: start_d,
                        end_date: end_d,
                        initial_cash: 1_000_000.into(),
                        final_equity: 1_010_000.into(),
                        total_return: Some(0.01),
                        cagr: Some(0.1),
                        benchmark_total_return: None,
                        benchmark_annualized_return: None,
                        excess_return: None,
                        annualized_excess_return: None,
                        volatility: Some(0.1),
                        sharpe: Some(1.0),
                        sortino: None,
                        max_drawdown: 0.02,
                        max_drawdown_peak_date: Some(start_d),
                        max_drawdown_trough_date: Some(end_d),
                        max_drawdown_recovery_date: None,
                        max_drawdown_days: 1,
                        calmar: Some(5.0),
                        information_ratio: None,
                        daily_win_rate: None,
                        total_fills: 0,
                        closed_trades: 0,
                        trade_win_rate: None,
                        profit_loss_ratio: None,
                        avg_daily_turnover: None,
                        turnover: Some(1.0),
                        utilization: None,
                        min_utilization: None,
                        utilization_error: None,
                        capacity_wan: None,
                        cost_ratio: None,
                        trades_per_year: None,
                        total_commission: 0.into(),
                        total_stamp_duty: 0.into(),
                        total_dividend_tax: 0.into(),
                        total_transfer_fee: 0.into(),
                        total_slippage_cost: 0.into(),
                        reject_stats: Default::default(),
                        notices: Vec::new(),
                        yearly: Vec::new(),
                    },
                    equity_curve: Vec::new(),
                    trades: Vec::new(),
                    timing: None,
                    holdings_attribution: None,
                },
            )
            .unwrap();
        let bt_run_id = bt_run.run_id.unwrap();

        if target_terminal == "completed" {
            // Advance to final segment (seg 2) before marking completed.
            let (st, adv) = bearer_body(
                &router,
                "POST",
                &format!("/api/studies/{sid}/advance"),
                &admin,
                "",
                json!({}),
            )
            .await;
            assert_eq!(st, 200, "{adv}");
        }

        // Seed 1 write eval task + 3 read-only export tasks before sealing.
        let seg_now = if target_terminal == "completed" { 2 } else { 1 };
        let base_tid = if target_terminal == "completed" {
            8100_i64
        } else {
            8200_i64
        };
        manager
            .db_pool()
            .write_tx(|tx| {
                for (off, req_json) in [
                    (0_i64, r#"{"factor_name":"lock_f1","effective_params":{},"include_series":false}"#),
                    (1_i64, r#"{"kind":"score_export","factor_name":"lock_f1"}"#),
                    (2_i64, r#"{"kind":"factor_corr","factor_ids":[1]}"#),
                    (3_i64, r#"{"kind":"market_stats","start_date":"2024-01-02"}"#),
                ] {
                    tx.execute(
                        "INSERT INTO tasks(task_id, kind, title, study_id, priority, status, created_at, enqueued_at, updated_at)
                         VALUES(?1, 'factor_eval', 't', ?2, 2, 'queued', '2026-01-01', '2026-01-01', '2026-01-01')",
                        rusqlite::params![base_tid + off, sid],
                    )?;
                    tx.execute(
                        "INSERT INTO factor_eval_tasks(task_id, study_id, segment_seq, factor_id, target_kind, request_json, created_at, updated_at)
                         VALUES(?1, ?2, ?3, ?4, 'expr', ?5, '2026-01-01', '2026-01-01')",
                        rusqlite::params![base_tid + off, sid, seg_now, fids[0], req_json],
                    )?;
                }
                Ok::<_, rusqlite::Error>(())
            })
            .unwrap();

        // Verify active HoldoutAudit DELETE returns 409 (!is_editable_study) and active editable missing set returns 404.
        if target_terminal == "completed" {
            let (st_ho_del, ho_del) = bearer_body(
                &router,
                "DELETE",
                &format!("/api/studies/{sid}/factor-sets/{fsid}"),
                &admin,
                "",
                json!({}),
            )
            .await;
            assert_eq!(st_ho_del, 409, "{ho_del}");
        } else {
            let (st_nf, nf_body) = bearer_body(
                &router,
                "DELETE",
                &format!("/api/studies/{sid}/factor-sets/999999"),
                &admin,
                "",
                json!({}),
            )
            .await;
            assert_eq!(st_nf, 404, "{nf_body}");
        }

        // Also verify active-study DELETE with a queued build task cancels the build and deletes the set.
        if target_terminal == "voided" {
            let (st_tmp, tmp_fs) = bearer_body(
                &router,
                "POST",
                &format!("/api/studies/{sid}/factor-sets"),
                &research,
                "",
                json!({"name": "tmp_del_fs", "factor_ids": fids}),
            )
            .await;
            assert_eq!(st_tmp, 201, "{tmp_fs}");
            let tmp_fsid = tmp_fs["id"].as_i64().unwrap();
            let tmp_tid = base_tid + 7;
            manager
                .db_pool()
                .write_tx(|tx| {
                    tx.execute(
                        "INSERT INTO tasks(task_id, kind, title, study_id, priority, status, state_version, created_at, enqueued_at, updated_at)
                         VALUES(?1, 'factor_set', 'tmp_fs_build', ?2, 2, 'queued', 1, '2026-01-01', '2026-01-01', '2026-01-01')",
                        rusqlite::params![tmp_tid, sid],
                    )?;
                    tx.execute(
                        "INSERT INTO study_factor_set_tasks(task_id, study_id, set_id, segment_seq)
                         VALUES(?1, ?2, ?3, 1)",
                        rusqlite::params![tmp_tid, sid, tmp_fsid],
                    )?;
                    Ok::<_, rusqlite::Error>(())
                })
                .unwrap();
            let (st_del, del_body) = bearer_body(
                &router,
                "DELETE",
                &format!("/api/studies/{sid}/factor-sets/{tmp_fsid}"),
                &admin,
                "",
                json!({}),
            )
            .await;
            assert_eq!(st_del, 200, "{del_body}");
            let tmp_status: String = manager
                .db_pool()
                .read()
                .query_row(
                    "SELECT status FROM tasks WHERE task_id=?1",
                    [tmp_tid],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(tmp_status, "cancelled");

            // Also verify active-study DELETE with an inactive `running` build task finalizes atomically in the same write_tx.
            let (st_tmp2, tmp_fs2) = bearer_body(
                &router,
                "POST",
                &format!("/api/studies/{sid}/factor-sets"),
                &research,
                "",
                json!({"name": "tmp_del_fs_running", "factor_ids": fids}),
            )
            .await;
            assert_eq!(st_tmp2, 201, "{tmp_fs2}");
            let tmp_fsid2 = tmp_fs2["id"].as_i64().unwrap();
            let tmp_tid2 = base_tid + 8;
            manager
                .db_pool()
                .write_tx(|tx| {
                    tx.execute(
                        "INSERT INTO tasks(task_id, kind, title, study_id, priority, status, wait_reason, state_version, created_at, enqueued_at, updated_at)
                         VALUES(?1, 'factor_set', 'tmp_fs_running', ?2, 2, 'running', 'backoff', 1, '2026-01-01', '2026-01-01', '2026-01-01')",
                        rusqlite::params![tmp_tid2, sid],
                    )?;
                    tx.execute(
                        "INSERT INTO study_factor_set_tasks(task_id, study_id, set_id, segment_seq)
                         VALUES(?1, ?2, ?3, 1)",
                        rusqlite::params![tmp_tid2, sid, tmp_fsid2],
                    )?;
                    Ok::<_, rusqlite::Error>(())
                })
                .unwrap();
            let (st_del2, del_body2) = bearer_body(
                &router,
                "DELETE",
                &format!("/api/studies/{sid}/factor-sets/{tmp_fsid2}"),
                &admin,
                "",
                json!({}),
            )
            .await;
            assert_eq!(st_del2, 200, "{del_body2}");
            let tmp_status2: String = manager
                .db_pool()
                .read()
                .query_row(
                    "SELECT status FROM tasks WHERE task_id=?1",
                    [tmp_tid2],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(tmp_status2, "cancelled");
        }

        // Verify resuming a paused study task succeeds while study is active.
        let active_resume_tid = base_tid + 9;
        manager
            .db_pool()
            .write_tx(|tx| {
                tx.execute(
                    "INSERT INTO tasks(task_id, kind, title, study_id, priority, status, state_version, created_at, enqueued_at, updated_at)
                     VALUES(?1, 'gp', 'active_paused_task', ?2, 2, 'paused', 1, '2026-01-01', '2026-01-01', '2026-01-01')",
                    rusqlite::params![active_resume_tid, sid],
                )?;
                Ok::<_, rusqlite::Error>(())
            })
            .unwrap();
        let (st_res, resumed) = bearer_body(
            &router,
            "POST",
            &format!("/api/tasks/{active_resume_tid}/resume"),
            &admin,
            "",
            json!({"expected_state_version": 1}),
        )
        .await;
        assert_eq!(st_res, 200, "{resumed}");
        assert_eq!(resumed["status"], "queued");

        // Seal study.
        let (st, closed) = bearer_body(
            &router,
            "PUT",
            &format!("/api/studies/{sid}"),
            &admin,
            "",
            json!({"status": target_terminal}),
        )
        .await;
        assert_eq!(st, 200, "{closed}");
        assert_eq!(closed["study"]["status"], target_terminal);
        let frozen_updated_at = closed["study"]["updated_at"].as_str().unwrap().to_owned();

        // Verify write eval cancelled, 3 read-only export tasks preserved!
        let check_task_status = |tid: i64| -> String {
            manager
                .db_pool()
                .read()
                .query_row("SELECT status FROM tasks WHERE task_id=?1", [tid], |r| {
                    r.get(0)
                })
                .unwrap()
        };
        assert_eq!(check_task_status(base_tid), "cancelled");
        assert_eq!(check_task_status(base_tid + 1), "queued");
        assert_eq!(check_task_status(base_tid + 2), "queued");
        assert_eq!(check_task_status(base_tid + 3), "queued");

        // Grab research token's principal_id from its own combine task so owner vs non-owner RBAC precedence is exact.
        let research_pid: String = manager
            .db_pool()
            .read()
            .query_row(
                "SELECT submitted_by FROM tasks WHERE task_id=?1",
                [cid],
                |r| r.get(0),
            )
            .unwrap();

        // Prepare synthetic residual tasks on the sealed study:
        // - paused_tid (`gp`, paused) -> test /resume 409 + RBAC 403
        // - queued_gp_tid (`gp`, queued) -> test /pause, /priority 409 + RBAC 403, then /cancel 200 (safe cleanup)
        // - backoff_tid (`factor_set`, running+backoff, owned by `research`) -> test factor-sets/{id}/retry 409/403 + DELETE zero-side-effects 409
        // - seed_backoff_tid (`seed`, running+backoff, owned by `research`) -> test seed-runs/{id}/retry 409/403 + zero DB mutation
        let paused_tid = base_tid + 10;
        let backoff_tid = base_tid + 11;
        let seed_backoff_tid = base_tid + 12;
        let queued_gp_tid = base_tid + 13;
        manager
            .db_pool()
            .write_tx(|tx| {
                tx.execute(
                    "INSERT INTO tasks(task_id, kind, title, study_id, priority, status, state_version, created_at, enqueued_at, updated_at)
                     VALUES(?1, 'gp', 'paused_study_task', ?2, 2, 'paused', 3, '2026-01-01', '2026-01-01', '2026-01-01')",
                    rusqlite::params![paused_tid, sid],
                )?;
                tx.execute(
                    "INSERT INTO tasks(task_id, kind, title, study_id, priority, status, state_version, created_at, enqueued_at, updated_at)
                     VALUES(?1, 'gp', 'queued_study_task', ?2, 2, 'queued', 1, '2026-01-01', '2026-01-01', '2026-01-01')",
                    rusqlite::params![queued_gp_tid, sid],
                )?;
                tx.execute(
                    "INSERT INTO tasks(task_id, kind, title, study_id, priority, status, wait_reason, state_version, submitted_by, created_at, enqueued_at, updated_at)
                     VALUES(?1, 'factor_set', 'backoff_fs', ?2, 2, 'running', 'backoff', 2, ?3, '2026-01-01', '2026-01-01', '2026-01-01')",
                    rusqlite::params![backoff_tid, sid, research_pid],
                )?;
                tx.execute(
                    "INSERT INTO study_factor_set_tasks(task_id, study_id, set_id, segment_seq)
                     VALUES(?1, ?2, ?3, ?4)",
                    rusqlite::params![backoff_tid, sid, fsid, seg_now],
                )?;
                tx.execute(
                    "INSERT INTO tasks(task_id, kind, title, study_id, priority, status, wait_reason, error_message, state_version, submitted_by, created_at, enqueued_at, updated_at)
                     VALUES(?1, 'seed', 'backoff_seed', ?2, 2, 'running', 'backoff', 'transient worker err', 2, ?3, '2026-01-01', '2026-01-01', '2026-01-01')",
                    rusqlite::params![seed_backoff_tid, sid, research_pid],
                )?;
                tx.execute(
                    "INSERT INTO study_seed_runs(task_id, study_id, segment_seq, options_json, consecutive_failures)
                     VALUES(?1, ?2, ?3, '{}', 2)",
                    rusqlite::params![seed_backoff_tid, sid, seg_now],
                )?;
                Ok::<_, rusqlite::Error>(())
            })
            .unwrap();

        // 1. All research-accessible + admin write endpoints must return 409 Conflict for BOTH roles.
        let both_role_writes = vec![
            (
                "PUT",
                format!("/api/studies/{sid}"),
                json!({"name": "hijack_name"}),
            ),
            (
                "PUT",
                format!("/api/studies/{sid}"),
                json!({"description": "hijack_desc"}),
            ),
            (
                "PUT",
                format!("/api/studies/{sid}"),
                json!({"status": target_terminal}),
            ),
            ("POST", format!("/api/studies/{sid}/seed"), json!({})),
            (
                "POST",
                "/api/factors".to_owned(),
                json!({"toml": "[steps]\noutput='low'", "study": sid.to_string()}),
            ),
            (
                "POST",
                format!("/api/studies/{sid}/factors"),
                json!({"factor": extra_fid.to_string()}),
            ),
            (
                "PUT",
                format!("/api/factors/{}?study_id={sid}", fids[0]),
                json!({"name": "hijacked_global_name"}),
            ),
            (
                "PUT",
                format!("/api/factors/{}?study_id={sid}", fids[0]),
                json!({"status": "rejected"}),
            ),
            (
                "POST",
                format!("/api/studies/{sid}/factor-evals"),
                json!({"factor": fids[0].to_string()}),
            ),
            (
                "POST",
                format!("/api/studies/{sid}/holdout-evals"),
                json!({}),
            ),
            (
                "POST",
                format!("/api/studies/{sid}/factor-sets"),
                json!({"name": "blocked_fs", "factor_ids": fids}),
            ),
            (
                "PUT",
                format!("/api/studies/{sid}/factor-sets/{fsid}"),
                json!({"name": "renamed_fs"}),
            ),
            (
                "PATCH",
                format!("/api/studies/{sid}/factor-sets/{fsid}/meta"),
                json!({"add_tags": ["blocked"], "note": "blocked", "archived": true}),
            ),
            (
                "POST",
                format!("/api/studies/{sid}/factor-sets/{fsid}/retry"),
                json!({}),
            ),
            (
                "POST",
                format!("/api/studies/{sid}/seed-runs/{seed_backoff_tid}/retry"),
                json!({}),
            ),
            (
                "POST",
                format!("/api/studies/{sid}/combine-runs"),
                json!({"factor_set_id": fsid, "combine_config": {"lgbm": {"max_depth": 2}}}),
            ),
            (
                "POST",
                format!("/api/studies/{sid}/combine-runs/dry-run"),
                json!({"factor_set_id": fsid, "combine_config": {"lgbm": {"max_depth": 2}}}),
            ),
            (
                "PATCH",
                format!("/api/studies/{sid}/combine-runs/{cid}/meta"),
                json!({"add_tags": ["blocked"], "note": "blocked", "archived": true}),
            ),
            (
                "POST",
                format!("/api/studies/{sid}/gru-combines"),
                json!({"mode": "train", "factor_set_id": fsid}),
            ),
            (
                "POST",
                format!("/api/studies/{sid}/backtest-tasks"),
                json!({"strategy": strat.strategy.id, "strategy_build_id": build.id}),
            ),
            (
                "POST",
                format!("/api/studies/{sid}/holdout-backtests"),
                json!({"source_run_ids": [bt_run_id]}),
            ),
            (
                "PATCH",
                format!("/api/studies/{sid}/backtests/targets/{bt_run_id}/meta"),
                json!({"add_tags": ["blocked"], "note": "blocked", "archived": true}),
            ),
        ];
        for (method, path, payload) in &both_role_writes {
            for (role_name, tok) in [("Admin", &admin), ("Research", &research)] {
                let (st, err) = bearer_body(&router, method, path, tok, "", payload.clone()).await;
                assert_eq!(
                    st, 409,
                    "{target_terminal} {role_name} {method} {path}: {err}"
                );
                assert_eq!(err["error"]["code"], "conflict");
            }
        }

        // Non-owner research calling factor-sets/{id}/retry or seed-runs/{id}/retry on a closed study must get 403 (RBAC before 409).
        for retry_path in [
            format!("/api/studies/{sid}/factor-sets/{fsid}/retry"),
            format!("/api/studies/{sid}/seed-runs/{seed_backoff_tid}/retry"),
        ] {
            let (st_other, err_other) =
                bearer_body(&router, "POST", &retry_path, &research_other, "", json!({})).await;
            assert_eq!(
                st_other, 403,
                "{target_terminal} non-owner Research POST {retry_path}: {err_other}"
            );
        }
        // Verify seed_backoff_tid was NOT mutated by the rejected retry calls.
        let (seed_failures, seed_wait, seed_err, seed_upd): (
            i64,
            Option<String>,
            Option<String>,
            String,
        ) = manager
            .db_pool()
            .read()
            .query_row(
                "SELECT sr.consecutive_failures, t.wait_reason, t.error_message, t.updated_at
                 FROM study_seed_runs sr JOIN tasks t ON t.task_id = sr.task_id
                 WHERE sr.task_id = ?1",
                [seed_backoff_tid],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();
        assert_eq!(seed_failures, 2);
        assert_eq!(seed_wait.as_deref(), Some("backoff"));
        assert_eq!(seed_err.as_deref(), Some("transient worker err"));
        assert_eq!(seed_upd, "2026-01-01");

        // Snapshot tasks, task_events, and task_stats BEFORE DELETE /factor-sets/{fsid} to prove zero side effects on 409.
        let snapshot_delete_tables = || -> ((String, i64, Option<String>, String), i64, i64) {
            let conn = manager.db_pool().read();
            let backoff_row: (String, i64, Option<String>, String) = conn
                .query_row(
                    "SELECT status, state_version, wait_reason, updated_at FROM tasks WHERE task_id = ?1",
                    [backoff_tid],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
                )
                .unwrap();
            let events_cnt: i64 = conn
                .query_row("SELECT COUNT(*) FROM task_events", [], |r| r.get(0))
                .unwrap();
            let stats_cnt: i64 = conn
                .query_row("SELECT COUNT(*) FROM task_stats", [], |r| r.get(0))
                .unwrap();
            (backoff_row, events_cnt, stats_cnt)
        };
        let pre_del_snap = snapshot_delete_tables();

        // 2. Admin-only write routes must return 409 Conflict for Admin (and 403 for Research).
        let admin_only_writes = vec![
            (
                "PUT",
                format!("/api/studies/{sid}"),
                json!({"status": "active"}),
            ),
            ("POST", format!("/api/studies/{sid}/advance"), json!({})),
            ("POST", format!("/api/studies/{sid}/set-default"), json!({})),
            (
                "DELETE",
                format!("/api/studies/{sid}/factor-sets/{fsid}"),
                json!({}),
            ),
            (
                "DELETE",
                format!("/api/studies/{sid}/backtests/{bt_run_id}"),
                json!({}),
            ),
            (
                "POST",
                format!("/api/tasks/{queued_gp_tid}/pause"),
                json!({"expected_state_version": 1}),
            ),
            (
                "POST",
                format!("/api/tasks/{paused_tid}/resume"),
                json!({"expected_state_version": 3}),
            ),
            (
                "POST",
                format!("/api/tasks/{cid}/retry"),
                json!({"expected_state_version": 2, "op_id": format!("retry_{target_terminal}")}),
            ),
            (
                "PUT",
                format!("/api/tasks/{queued_gp_tid}/priority"),
                json!({"priority": "high", "expected_state_version": 1}),
            ),
        ];
        for (method, path, payload) in &admin_only_writes {
            let (st_ad, err_ad) =
                bearer_body(&router, method, path, &admin, "", payload.clone()).await;
            assert_eq!(
                st_ad, 409,
                "{target_terminal} Admin {method} {path}: {err_ad}"
            );
            assert_eq!(err_ad["error"]["code"], "conflict");
            if path.ends_with("/pause") || path.ends_with("/resume") || path.ends_with("/priority")
            {
                assert!(
                    err_ad["error"]["message"]
                        .as_str()
                        .is_some_and(|m| m.contains("read-only")),
                    "expected study read-only conflict on {path}, got: {err_ad}"
                );
            }

            let (st_rs, err_rs) =
                bearer_body(&router, method, path, &research, "", payload.clone()).await;
            assert_eq!(
                st_rs, 403,
                "{target_terminal} Research {method} {path}: {err_rs}"
            );
        }

        // DELETE /factor-sets/{fsid} and all rejected task controls must leave tasks/task_events/task_stats untouched!
        assert_eq!(snapshot_delete_tables(), pre_del_snap);
        let (q_status, q_prio, q_ver): (String, i64, i64) = manager
            .db_pool()
            .read()
            .query_row(
                "SELECT status, priority, state_version FROM tasks WHERE task_id = ?1",
                [queued_gp_tid],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!((q_status.as_str(), q_prio, q_ver), ("queued", 2, 1));

        // Safe cleanup: cancelling a residual non-readonly task on a closed study IS allowed (200 OK).
        let (st_cancel, cancelled) = bearer_body(
            &router,
            "POST",
            &format!("/api/tasks/{queued_gp_tid}/cancel"),
            &admin,
            "",
            json!({"expected_state_version": 1}),
        )
        .await;
        assert_eq!(st_cancel, 200, "{cancelled}");
        assert_eq!(cancelled["status"], "cancelled");

        // Retrying an old cancelled Seed task with a brand-new op_id while another Seed is `cancelling`
        // on the same closed study must return 409 Conflict (study read-only), NEVER 500 UNIQUE constraint error!
        let seed_old_tid = base_tid + 14;
        manager
            .db_pool()
            .write_tx(|tx| {
                tx.execute(
                    "UPDATE tasks SET status='cancelling' WHERE task_id=?1",
                    [seed_backoff_tid],
                )?;
                tx.execute(
                    "INSERT INTO tasks(task_id, kind, title, study_id, priority, status, state_version, created_at, enqueued_at, updated_at)
                     VALUES(?1, 'seed', 'old_cancelled_seed', ?2, 2, 'cancelled', 2, '2026-01-01', '2026-01-01', '2026-01-01')",
                    rusqlite::params![seed_old_tid, sid],
                )?;
                tx.execute(
                    "INSERT INTO study_seed_runs(task_id, study_id, segment_seq, options_json, consecutive_failures)
                     VALUES(?1, ?2, ?3, '{}', 0)",
                    rusqlite::params![seed_old_tid, sid, seg_now],
                )?;
                Ok::<_, rusqlite::Error>(())
            })
            .unwrap();
        let pre_retry_tasks: i64 = manager
            .db_pool()
            .read()
            .query_row("SELECT COUNT(*) FROM tasks WHERE study_id=?1", [sid], |r| {
                r.get(0)
            })
            .unwrap();
        let (st_seed_retry_rs, err_seed_retry_rs) = bearer_body(
            &router,
            "POST",
            &format!("/api/tasks/{seed_old_tid}/retry"),
            &research,
            "",
            json!({"expected_state_version": 2, "op_id": format!("seed_retry_rs_{target_terminal}")}),
        )
        .await;
        assert_eq!(st_seed_retry_rs, 403, "{err_seed_retry_rs}");
        let (st_seed_retry_ad, err_seed_retry_ad) = bearer_body(
            &router,
            "POST",
            &format!("/api/tasks/{seed_old_tid}/retry"),
            &admin,
            "",
            json!({"expected_state_version": 2, "op_id": format!("seed_retry_ad_{target_terminal}")}),
        )
        .await;
        assert_eq!(st_seed_retry_ad, 409, "{err_seed_retry_ad}");
        assert!(
            err_seed_retry_ad["error"]["message"]
                .as_str()
                .is_some_and(|m| m.contains("read-only")),
            "expected read-only conflict on closed-study seed retry, got: {err_seed_retry_ad}"
        );
        let post_retry_tasks: i64 = manager
            .db_pool()
            .read()
            .query_row("SELECT COUNT(*) FROM tasks WHERE study_id=?1", [sid], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(post_retry_tasks, pre_retry_tasks);

        // Verify zero DB mutations on the sealed study and its assets.
        let (st, after) = bearer(&router, "GET", &format!("/api/studies/{sid}"), &admin, "").await;
        assert_eq!(st, 200);
        assert_eq!(after["study"]["updated_at"], frozen_updated_at);
        assert_eq!(after["study"]["name"], study_name);
        assert_eq!(after["study"]["description"], "original description");
        let (st, global_f) = bearer(
            &router,
            "GET",
            &format!("/api/factors/{}", fids[0]),
            &admin,
            "",
        )
        .await;
        assert_eq!(st, 200);
        assert_eq!(global_f["factor"]["name"], "lock_f1");

        // 3. Zero-harm read-only & export verification on completed study!
        if target_terminal == "completed" {
            for path in [
                format!("/api/studies/{sid}"),
                format!("/api/factors?study_id={sid}"),
                format!("/api/studies/{sid}/factor-sets"),
                format!("/api/studies/{sid}/combine-runs"),
                format!("/api/studies/{sid}/backtests"),
                format!("/api/studies/{sid}/holdout-backtests"),
            ] {
                for tok in [&admin, &research] {
                    let (st, body) = bearer(&router, "GET", &path, tok, "").await;
                    assert_eq!(st, 200, "GET {path}: {body}");
                }
            }
            // GET /data/index returns raw parquet/csv bytes (200 OK).
            let idx_req = Request::builder()
                .method("GET")
                .uri(format!(
                    "/api/studies/{sid}/data/index?symbols=000300.SH&start={s1_start}&end={s1_end}&format=csv"
                ))
                .header("authorization", format!("Bearer {research}"))
                .body(Body::empty())
                .unwrap();
            let idx_resp = router.clone().oneshot(idx_req).await.unwrap();
            assert_eq!(idx_resp.status(), 200);

            // POST read-only / export endpoints must stay 100% available on completed study.
            let (st, prev) = bearer_body(
                &router,
                "POST",
                &format!("/api/studies/{sid}/factor-sets/preview"),
                &research,
                "",
                json!({}),
            )
            .await;
            assert_eq!(st, 200, "preview on completed study: {prev}");

            let (st, exp) = bearer_body(
                &router,
                "POST",
                &format!("/api/studies/{sid}/factor-score-exports"),
                &research,
                "",
                json!({"factor": fids[0].to_string(), "segment_seq": 1}),
            )
            .await;
            assert_eq!(st, 202, "score export on completed study: {exp}");

            let (st, corr) = bearer_body(
                &router,
                "POST",
                &format!("/api/studies/{sid}/factor-corrs"),
                &research,
                "",
                json!({"factor_ids": fids, "segment_seq": 1}),
            )
            .await;
            assert_eq!(st, 202, "factor corr on completed study: {corr}");

            let (st, ms) = bearer_body(
                &router,
                "POST",
                &format!("/api/studies/{sid}/data/market-stats"),
                &research,
                "",
                json!({"start_date": s1_start, "end_date": s1_end}),
            )
            .await;
            assert!(
                st == 200 || st == 202,
                "market-stats on completed study: status={st} body={ms}"
            );

            // Adjusting priority on a read-only export task of a completed study is NOT blocked.
            let (st_ro_prio, ro_prio_body) = bearer_body(
                &router,
                "PUT",
                &format!("/api/tasks/{}/priority", base_tid + 1),
                &admin,
                "",
                json!({"priority": "high", "expected_state_version": 1}),
            )
            .await;
            assert_eq!(
                st_ro_prio, 200,
                "priority on readonly export task: {ro_prio_body}"
            );
        }
    }
}

#[tokio::test]
async fn delete_factor_set_and_seed_retry_atomic_under_concurrent_seal() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();
    let password_hash = String::from_utf8(hash(home, "secret").stdout).unwrap();
    let mut settings = format!(
        "[paths]\nhome_dir='data'\n[auth]\nusername='admin'\npassword_hash='{}'\n",
        password_hash.trim()
    );
    let mut issue = |args: &[&str]| {
        let output = generate(home, args);
        assert!(output.status.success(), "{:?}", output.stderr);
        let stdout = String::from_utf8(output.stdout).unwrap();
        let (line, snippet) = stdout.split_once("\n\n").unwrap();
        let token = line.split_whitespace().last().unwrap();
        settings.push_str(snippet);
        token.to_owned()
    };
    let admin = issue(&["adm-race", "--role", "admin"]);
    let research = issue(&["res-race", "--role", "research"]);
    let file = home.join("qsuited.toml");
    fs::write(&file, settings).unwrap();
    let cfg = config::load(Some(file.clone())).unwrap().0.auth.unwrap();
    let layout = config::resolve(Some(file)).unwrap();
    let mut jobs_cfg = JobsConfig::new(layout);
    jobs_cfg.worker.local_enabled = false;
    let manager = JobManager::new(jobs_cfg).unwrap();
    manager.disable_auto_dispatch();
    let service = AuthService::from_config(cfg, &manager.layout().home_dir).unwrap();
    let router = build_router_with_auth(manager.clone(), home.join("web"), service);

    let mut fids = Vec::new();
    for (name, expr) in [
        ("race_f1", "[steps]\noutput='close'"),
        ("race_f2", "[steps]\noutput='open'"),
    ] {
        let (st, f) = bearer_body(
            &router,
            "POST",
            "/api/factors",
            &research,
            "",
            json!({"name": name, "toml": expr}),
        )
        .await;
        assert_eq!(st, 201, "{f}");
        fids.push(f["id"].as_i64().unwrap());
    }

    // 1. Concurrent interleaving: DELETE building factor set vs seal (voided) must be strictly atomic per round.
    for round in 0..8_i64 {
        let (st, study) = bearer_body(
            &router,
            "POST",
            "/api/studies",
            &admin,
            "",
            json!({
                "name": format!("race_del_study_{round}"),
                "universe": "all-stock",
                "neutralize": "none",
                "set_default": false,
                "segments": [
                    {"name": "s1", "start_date": "2024-01-02", "end_date": "2024-06-28"},
                    {"name": "s2", "start_date": "2024-07-01", "end_date": "2024-12-31"}
                ],
                "phases": [
                    {"phase_kind": "factor_screening", "segment_seq": 1},
                    {"phase_kind": "factor_combine", "segment_seq": 1},
                    {"phase_kind": "holdout_audit", "segment_seq": 2}
                ]
            }),
        )
        .await;
        assert_eq!(st, 201, "{study}");
        let sid = study["id"].as_i64().unwrap();
        manager
            .db_pool()
            .write_tx(|tx| {
                for &fid in &fids {
                    tx.execute(
                        "INSERT INTO study_factors(study_id, factor_id, status, origin, added_at, updated_at)
                         VALUES(?1, ?2, 'accepted', 'manual', '2026-01-01', '2026-01-01')",
                        rusqlite::params![sid, fid],
                    )?;
                }
                Ok::<_, rusqlite::Error>(())
            })
            .unwrap();
        let (st, fset) = bearer_body(
            &router,
            "POST",
            &format!("/api/studies/{sid}/factor-sets"),
            &research,
            "",
            json!({"name": format!("race_fs_{round}"), "factor_ids": fids}),
        )
        .await;
        assert_eq!(st, 201, "{fset}");
        let fsid = fset["id"].as_i64().unwrap();
        let build_tid = 9400 + round;
        let init_status = if round % 2 == 0 { "running" } else { "queued" };
        manager
            .db_pool()
            .write_tx(|tx| {
                tx.execute(
                    "INSERT INTO tasks(task_id, kind, title, study_id, priority, status, state_version, created_at, enqueued_at, updated_at)
                     VALUES(?1, 'factor_set', 'race_fs_build', ?2, 2, ?3, 1, '2026-01-01', '2026-01-01', '2026-01-01')",
                    rusqlite::params![build_tid, sid, init_status],
                )?;
                tx.execute(
                    "INSERT INTO study_factor_set_tasks(task_id, study_id, set_id, segment_seq)
                     VALUES(?1, ?2, ?3, 1)",
                    rusqlite::params![build_tid, sid, fsid],
                )?;
                Ok::<_, rusqlite::Error>(())
            })
            .unwrap();

        let del_path = format!("/api/studies/{sid}/factor-sets/{fsid}");
        let seal_path = format!("/api/studies/{sid}");
        let (del_res, seal_res) = tokio::join!(
            bearer_body(&router, "DELETE", &del_path, &admin, "", json!({})),
            bearer_body(
                &router,
                "PUT",
                &seal_path,
                &admin,
                "",
                json!({"status": "voided"}),
            ),
        );
        assert_eq!(seal_res.0, 200, "round {round} seal: {:?}", seal_res.1);
        assert!(
            del_res.0 == 200 || del_res.0 == 409,
            "round {round} DELETE must be 200 or 409, got {}: {:?}",
            del_res.0,
            del_res.1
        );

        let conn = manager.db_pool().read();
        let fs_exists: bool = conn
            .prepare("SELECT 1 FROM study_factor_sets WHERE id=?1")
            .unwrap()
            .exists([fsid])
            .unwrap();
        let (task_status, task_err): (String, Option<String>) = conn
            .query_row(
                "SELECT status, error_message FROM tasks WHERE task_id=?1",
                [build_tid],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        if del_res.0 == 200 {
            assert!(
                !fs_exists,
                "round {round}: 200 DELETE must remove factor set"
            );
            assert_eq!(task_status, "cancelled");
            assert_eq!(
                task_err.as_deref(),
                Some("因子集已删除，自动取消关联构建任务")
            );
        } else {
            assert!(
                fs_exists,
                "round {round}: 409 DELETE must leave factor set intact"
            );
            assert_ne!(
                task_err.as_deref(),
                Some("因子集已删除，自动取消关联构建任务"),
                "round {round}: 409 DELETE must NEVER partially cancel task before rollback"
            );
        }
    }

    // 2. Active study with an in-flight `cancelling` Seed task: retrying an old `cancelled` Seed
    // with a brand-new op_id must return 409 Conflict (never 500 UNIQUE constraint violation).
    let (st, active_study) = bearer_body(
        &router,
        "POST",
        "/api/studies",
        &admin,
        "",
        json!({
            "name": "active_seed_conflict_study",
            "universe": "all-stock",
            "neutralize": "none",
            "set_default": false,
            "segments": [
                {"name": "s1", "start_date": "2024-01-02", "end_date": "2024-12-31"}
            ],
            "phases": [
                {"phase_kind": "factor_screening", "segment_seq": 1}
            ]
        }),
    )
    .await;
    assert_eq!(st, 201, "{active_study}");
    let active_sid = active_study["id"].as_i64().unwrap();
    let (old_seed, cancelling_seed) = (9501_i64, 9502_i64);
    manager
        .db_pool()
        .write_tx(|tx| {
            for (tid, status) in [(old_seed, "cancelled"), (cancelling_seed, "cancelling")] {
                tx.execute(
                    "INSERT INTO tasks(task_id, kind, title, study_id, priority, status, state_version, created_at, enqueued_at, updated_at)
                     VALUES(?1, 'seed', 'seed_t', ?2, 2, ?3, 2, '2026-01-01', '2026-01-01', '2026-01-01')",
                    rusqlite::params![tid, active_sid, status],
                )?;
                tx.execute(
                    "INSERT INTO study_seed_runs(task_id, study_id, segment_seq, options_json, consecutive_failures)
                     VALUES(?1, ?2, 1, '{}', 0)",
                    rusqlite::params![tid, active_sid],
                )?;
            }
            Ok::<_, rusqlite::Error>(())
        })
        .unwrap();
    let (st_act_retry, body_act_retry) = bearer_body(
        &router,
        "POST",
        &format!("/api/tasks/{old_seed}/retry"),
        &admin,
        "",
        json!({"expected_state_version": 2, "op_id": "active_seed_new_op"}),
    )
    .await;
    assert_eq!(st_act_retry, 409, "{body_act_retry}");
    let active_seed_count: i64 = manager
        .db_pool()
        .read()
        .query_row(
            "SELECT COUNT(*) FROM tasks WHERE study_id=?1",
            [active_sid],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(active_seed_count, 2);
}

#[tokio::test]
async fn mining_arena_create_rbac_matrix_and_validation_guards() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();
    let password_hash = String::from_utf8(hash(home, "secret").stdout).unwrap();
    let mut settings = format!(
        "[paths]\nhome_dir='data'\n[llm.api_keys]\ndeepseek='test-key'\n[auth]\nusername='admin'\npassword_hash='{}'\n",
        password_hash.trim()
    );
    let mut issue = |args: &[&str]| {
        let output = generate(home, args);
        assert!(output.status.success(), "{:?}", output.stderr);
        let stdout = String::from_utf8(output.stdout).unwrap();
        let (line, snippet) = stdout.split_once("\n\n").unwrap();
        let token = line.split_whitespace().last().unwrap();
        settings.push_str(snippet);
        token.to_owned()
    };
    let admin = issue(&["ops", "--role", "admin"]);
    let research = issue(&["team-rs"]);
    let reader = issue(&["reader-ro", "--role", "readonly"]);
    let file = home.join("qsuited.toml");
    fs::write(&file, settings).unwrap();
    let cfg = config::load(Some(file.clone())).unwrap().0.auth.unwrap();
    let mut jobs_cfg = JobsConfig::new(config::resolve(Some(file)).unwrap());
    jobs_cfg.worker.local_enabled = false;
    let manager = JobManager::new(jobs_cfg).unwrap();
    manager.disable_auto_dispatch();
    let service = AuthService::from_config(cfg, &manager.layout().home_dir).unwrap();
    let router = build_router_with_auth(manager.clone(), home.join("web"), service);

    let count_arenas = || -> i64 {
        manager
            .db_pool()
            .read()
            .query_row("SELECT COUNT(*) FROM mining_arenas", [], |row| row.get(0))
            .unwrap()
    };

    // 1. Unauthenticated and readonly requests are rejected with 401 / 403 and zero DB writes.
    let cn_a_payload = json!({
        "market": "cn_a",
        "bar_interval": "1d",
        "fee_bps": 5.0,
        "name": "rs_cn_a_sector_size_2020_2024",
        "description": "research created cn_a arena",
        "universe": "all-stock",
        "benchmark": "000300.SH",
        "min_list_days": 60,
        "neutralize": "sector_size",
        "exec_price": "open",
        "start_date": "2020-01-02",
        "end_date": "2024-12-31",
        "max_two_sided_turnover": 0.6,
        "min_margin_bps": 15.0,
        "min_rank_autocorr_1d": -0.1
    });
    let (_, unauth) = call(
        &router,
        "POST",
        "/api/mining-arenas",
        "",
        "",
        cn_a_payload.clone(),
        401,
    )
    .await;
    assert_eq!(unauth["error"]["code"], "unauthorized");

    let (ro_st, ro_err) = bearer_body(
        &router,
        "POST",
        "/api/mining-arenas",
        &reader,
        "",
        cn_a_payload.clone(),
    )
    .await;
    assert_eq!(ro_st, 403, "{ro_err}");
    assert_eq!(ro_err["error"]["code"], "forbidden_role");
    assert_eq!(count_arenas(), 0);

    // 2. Research token creates cn_a arena (sector_size + all admission gates) -> 201 and persisted.
    let (st, created_cn_a) = bearer_body(
        &router,
        "POST",
        "/api/mining-arenas",
        &research,
        "",
        cn_a_payload,
    )
    .await;
    assert_eq!(st, 201, "{created_cn_a}");
    let cn_a_id = created_cn_a["id"].as_i64().unwrap();
    let (st, detail_cn_a) = bearer(
        &router,
        "GET",
        &format!("/api/mining-arenas/{cn_a_id}"),
        &research,
        "",
    )
    .await;
    assert_eq!(st, 200, "{detail_cn_a}");
    assert_eq!(detail_cn_a["arena"]["market"], "cn_a");
    assert_eq!(
        detail_cn_a["arena"]["name"],
        "rs_cn_a_sector_size_2020_2024"
    );
    assert_eq!(detail_cn_a["arena"]["neutralize"], "sector_size");
    assert_eq!(detail_cn_a["arena"]["fee_bps"], 5.0);
    assert_eq!(detail_cn_a["arena"]["max_two_sided_turnover"], 0.6);
    assert_eq!(detail_cn_a["arena"]["min_margin_bps"], 15.0);
    assert_eq!(detail_cn_a["arena"]["min_rank_autocorr_1d"], -0.1);
    assert_eq!(detail_cn_a["arena"]["start_date"], "2020-01-02");
    assert_eq!(detail_cn_a["arena"]["end_date"], "2024-12-31");
    assert_eq!(detail_cn_a["arena"]["status"], "active");

    // 3. Research token creates crypto arena -> 201 and persisted.
    let (st, created_crypto) = bearer_body(
        &router,
        "POST",
        "/api/mining-arenas",
        &research,
        "",
        json!({
            "market": "crypto",
            "bar_interval": "1h",
            "fee_bps": 5.0,
            "name": "rs_crypto_btc_2023",
            "description": "research created crypto arena",
            "universe": "BTCUSDT-PERP.BINANCE",
            "benchmark": "BTCUSDT.BINANCE",
            "min_list_days": 0,
            "neutralize": "none",
            "exec_price": "open",
            "start_date": "2023-01-01",
            "end_date": "2023-12-31"
        }),
    )
    .await;
    assert_eq!(st, 201, "{created_crypto}");
    let crypto_id = created_crypto["id"].as_i64().unwrap();
    let (st, detail_crypto) = bearer(
        &router,
        "GET",
        &format!("/api/mining-arenas/{crypto_id}"),
        &research,
        "",
    )
    .await;
    assert_eq!(st, 200, "{detail_crypto}");
    assert_eq!(detail_crypto["arena"]["market"], "crypto");
    assert_eq!(detail_crypto["arena"]["bar_interval"], "1h");
    assert_eq!(detail_crypto["arena"]["fee_bps"], 5.0);
    assert_eq!(detail_crypto["arena"]["universe"], "BTCUSDT-PERP.BINANCE");
    assert_eq!(detail_crypto["arena"]["benchmark"], "BTCUSDT.BINANCE");
    assert!(detail_crypto["arena"]["max_two_sided_turnover"].is_null());
    assert!(detail_crypto["arena"]["min_margin_bps"].is_null());
    assert!(detail_crypto["arena"]["min_rank_autocorr_1d"].is_null());
    assert_eq!(count_arenas(), 2);

    // 4. Research token invalid payloads are rejected with 400 (or 422 for unknown fields) and zero DB writes.
    for (label, expected_status, payload) in [
        (
            "crypto with cross-sectional max_two_sided_turnover",
            400,
            json!({
                "market": "crypto",
                "bar_interval": "1h",
                "fee_bps": 5.0,
                "name": "bad_crypto_turnover",
                "universe": "BTCUSDT-PERP.BINANCE",
                "benchmark": "BTCUSDT.BINANCE",
                "min_list_days": 0,
                "neutralize": "none",
                "exec_price": "open",
                "start_date": "2023-01-01",
                "end_date": "2023-12-31",
                "max_two_sided_turnover": 0.6
            }),
        ),
        (
            "crypto with min_margin_bps",
            400,
            json!({
                "market": "crypto",
                "bar_interval": "1h",
                "fee_bps": 5.0,
                "name": "bad_crypto_margin",
                "universe": "BTCUSDT-PERP.BINANCE",
                "benchmark": "BTCUSDT.BINANCE",
                "min_list_days": 0,
                "neutralize": "none",
                "exec_price": "open",
                "start_date": "2023-01-01",
                "end_date": "2023-12-31",
                "min_margin_bps": 10.0
            }),
        ),
        (
            "start_date > end_date",
            400,
            json!({
                "market": "cn_a",
                "name": "bad_date_order",
                "universe": "all-stock",
                "benchmark": "000300.SH",
                "neutralize": "sector_size",
                "start_date": "2024-12-31",
                "end_date": "2020-01-02"
            }),
        ),
        (
            "negative fee_bps",
            400,
            json!({
                "market": "cn_a",
                "fee_bps": -1.0,
                "name": "bad_fee_neg",
                "universe": "all-stock",
                "benchmark": "000300.SH",
                "start_date": "2020-01-02",
                "end_date": "2024-12-31"
            }),
        ),
        (
            "fee_bps > 500",
            400,
            json!({
                "market": "cn_a",
                "fee_bps": 500.1,
                "name": "bad_fee_high",
                "universe": "all-stock",
                "benchmark": "000300.SH",
                "start_date": "2020-01-02",
                "end_date": "2024-12-31"
            }),
        ),
        (
            "out-of-range max_two_sided_turnover",
            400,
            json!({
                "market": "cn_a",
                "name": "bad_turnover",
                "universe": "all-stock",
                "benchmark": "000300.SH",
                "start_date": "2020-01-02",
                "end_date": "2024-12-31",
                "max_two_sided_turnover": 2.5
            }),
        ),
        (
            "out-of-range min_rank_autocorr_1d",
            400,
            json!({
                "market": "cn_a",
                "name": "bad_autocorr",
                "universe": "all-stock",
                "benchmark": "000300.SH",
                "start_date": "2020-01-02",
                "end_date": "2024-12-31",
                "min_rank_autocorr_1d": 1.2
            }),
        ),
        (
            "unknown field rejected",
            422,
            json!({
                "market": "cn_a",
                "name": "bad_unknown_field",
                "universe": "all-stock",
                "benchmark": "000300.SH",
                "start_date": "2020-01-02",
                "end_date": "2024-12-31",
                "unexpected_extra": true
            }),
        ),
    ] {
        let (st, err) = bearer_body(
            &router,
            "POST",
            "/api/mining-arenas",
            &research,
            "",
            payload,
        )
        .await;
        assert_eq!(st, expected_status, "{label}: {err}");
    }
    assert_eq!(count_arenas(), 2, "invalid requests must insert zero rows");

    // 5. Research token cannot mutate/archive/delete existing arenas (all 403 forbidden_role, zero DB changes).
    let before_detail = bearer(
        &router,
        "GET",
        &format!("/api/mining-arenas/{cn_a_id}"),
        &admin,
        "",
    )
    .await
    .1;
    for (method, path, payload) in [
        (
            "PUT",
            format!("/api/mining-arenas/{cn_a_id}"),
            json!({"name": "renamed_by_research"}),
        ),
        (
            "PUT",
            format!("/api/mining-arenas/{cn_a_id}"),
            json!({"max_two_sided_turnover": 1.5, "min_margin_bps": 1.0, "min_rank_autocorr_1d": -0.9}),
        ),
        (
            "PUT",
            format!("/api/mining-arenas/{cn_a_id}"),
            json!({"status": "archived"}),
        ),
        (
            "PUT",
            format!("/api/mining-arenas/{cn_a_id}"),
            json!({"status": "active"}),
        ),
        (
            "POST",
            format!("/api/mining-arenas/{cn_a_id}/archive"),
            json!({}),
        ),
        (
            "POST",
            format!("/api/mining-arenas/{cn_a_id}/unarchive"),
            json!({}),
        ),
        ("DELETE", format!("/api/mining-arenas/{cn_a_id}"), json!({})),
        (
            "PUT",
            format!("/api/mining-arenas/{cn_a_id}/factors/1"),
            json!({"status": "rejected"}),
        ),
    ] {
        for (role_name, tok) in [("Research", &research), ("ReadOnly", &reader)] {
            let (st, err) = bearer_body(&router, method, &path, tok, "", payload.clone()).await;
            assert_eq!(st, 403, "{role_name} {method} {path}: {err}");
            assert_eq!(err["error"]["code"], "forbidden_role");
        }
    }
    let after_detail = bearer(
        &router,
        "GET",
        &format!("/api/mining-arenas/{cn_a_id}"),
        &admin,
        "",
    )
    .await
    .1;
    assert_eq!(
        before_detail["arena"], after_detail["arena"],
        "denied PUT/archive/DELETE must leave arena completely unchanged"
    );

    // 6. High-privilege endpoints (llm-proposals approve/reject, study advance, POST /api/jobs, arena gru-runs)
    // remain strictly 403 forbidden_role for research.
    let (st, proposal) = bearer_body(
        &router,
        "POST",
        &format!("/api/mining-arenas/{cn_a_id}/llm-proposals"),
        &research,
        "",
        json!({"topic": "低换手基本面因子", "requested_model_id": 1}),
    )
    .await;
    assert_eq!(st, 201, "{proposal}");
    let proposal_id = proposal["id"].as_i64().unwrap();

    let (st, study) = bearer_body(
        &router,
        "POST",
        "/api/studies",
        &research,
        "",
        json!({
            "name": "rs_rbac_study",
            "universe": "000300.SH",
            "neutralize": "sector",
            "segments": [
                {"name": "train", "start_date": "2024-01-02", "end_date": "2024-06-28"},
                {"name": "holdout", "start_date": "2024-07-01", "end_date": "2024-12-31"}
            ],
            "phases": [
                {"phase_kind": "factor_screening", "segment_seq": 1},
                {"phase_kind": "holdout_audit", "segment_seq": 2}
            ]
        }),
    )
    .await;
    assert_eq!(st, 201, "{study}");
    let study_id = study["id"].as_i64().unwrap();

    for (method, path, payload) in [
        (
            "POST",
            format!("/api/llm-proposals/{proposal_id}/approve"),
            json!({}),
        ),
        (
            "POST",
            format!("/api/llm-proposals/{proposal_id}/reject"),
            json!({"review_note": "nope"}),
        ),
        (
            "POST",
            format!("/api/studies/{study_id}/advance"),
            json!({}),
        ),
        (
            "POST",
            "/api/jobs".to_string(),
            json!({"mining_arena_id": cn_a_id, "model_id": 1, "config_toml": "[llm]"}),
        ),
        (
            "POST",
            format!("/api/mining-arenas/{cn_a_id}/gru-runs"),
            json!({"mode": "train"}),
        ),
        (
            "POST",
            format!("/api/mining-arenas/{cn_a_id}/gru-runs/1/cancel"),
            json!({}),
        ),
    ] {
        let (st, err) = bearer_body(&router, method, &path, &research, "", payload).await;
        assert_eq!(st, 403, "Research {method} {path}: {err}");
        assert_eq!(err["error"]["code"], "forbidden_role");
    }
    let (st, prop_after) = bearer(
        &router,
        "GET",
        &format!("/api/llm-proposals/{proposal_id}"),
        &research,
        "",
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(prop_after["status"], "pending");

    // 7. Admin token can both create (POST) and update/archive (PUT) arenas normally.
    let (st, admin_arena) = bearer_body(
        &router,
        "POST",
        "/api/mining-arenas",
        &admin,
        "",
        json!({
            "market": "cn_a",
            "name": "admin_created_arena",
            "universe": "all-stock",
            "benchmark": "000300.SH",
            "neutralize": "sector_size",
            "start_date": "2020-01-02",
            "end_date": "2024-12-31",
            "max_two_sided_turnover": 0.8
        }),
    )
    .await;
    assert_eq!(st, 201, "{admin_arena}");
    let admin_aid = admin_arena["id"].as_i64().unwrap();

    let (st, updated_arena) = bearer_body(
        &router,
        "PUT",
        &format!("/api/mining-arenas/{admin_aid}"),
        &admin,
        "",
        json!({
            "name": "admin_renamed_arena",
            "max_two_sided_turnover": 0.5,
            "min_margin_bps": 12.0,
            "status": "archived"
        }),
    )
    .await;
    assert_eq!(st, 200, "{updated_arena}");
    assert_eq!(updated_arena["arena"]["name"], "admin_renamed_arena");
    assert_eq!(updated_arena["arena"]["max_two_sided_turnover"], 0.5);
    assert_eq!(updated_arena["arena"]["min_margin_bps"], 12.0);
    assert_eq!(updated_arena["arena"]["status"], "archived");
}
