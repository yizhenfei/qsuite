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

    // Research role is forbidden from mutating mining ranges, mining jobs, range GRU, or range factor status.
    for (method, path, body) in [
        (
            "POST",
            "/api/mining-arenas".to_string(),
            json!({"name": "x"}),
        ),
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
    let (st, _) = bearer_body(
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
    assert_eq!(st, 200);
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
