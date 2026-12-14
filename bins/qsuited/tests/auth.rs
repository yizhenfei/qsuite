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
        call(&public, "GET", me, "", "", Value::Null, 200).await.1["auth_enabled"],
        false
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
        json!({"auth_enabled":true,"authenticated":false,"username":null})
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
        json!({"authenticated":true,"auth_enabled":true,"username":"admin"})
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
