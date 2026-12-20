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
        json!({"status":"ok"})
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
    let manager = JobManager::new(JobsConfig::new(config::resolve(Some(file)).unwrap())).unwrap();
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
            {"phase_kind": "factor_mining", "segment_seq": 1},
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

    for target_status in ["voided", "completed"] {
        let (status, err) = bearer_body(
            &router,
            "PUT",
            &study_url,
            &research,
            "",
            json!({"status": target_status}),
        )
        .await;
        assert_eq!(status, 403, "{target_status}: {err}");
        assert_eq!(err["error"]["code"], "forbidden_role");
    }
    let (status, current) = bearer(&router, "GET", &study_url, &research, "").await;
    assert_eq!(status, 200);
    assert_eq!(current["study"]["status"], "active");

    let (status, voided) = bearer_body(
        &router,
        "PUT",
        &study_url,
        &admin,
        "",
        json!({"status": "voided"}),
    )
    .await;
    assert_eq!(status, 200, "{voided}");
    assert_eq!(voided["study"]["status"], "voided");
}
