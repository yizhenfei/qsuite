use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, header},
};
use qsuite_jobs::{JobManager, JobsConfig};
use qsuite_storage::config::{self, AuthConfig};
use qsuited::{auth::AuthService, http::build_router_with_auth};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::fs;
use tempfile::TempDir;
use tower::ServiceExt as _;

struct Fixture {
    _dir: TempDir,
    manager: JobManager,
    router: Router,
    admin: String,
    research: String,
    readonly: String,
}

fn setup_fixture() -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();
    let admin = "qs_pat_admin_study_update_rbac_test_token".to_owned();
    let research = "qs_pat_research_study_update_rbac_test_token".to_owned();
    let readonly = "qs_pat_readonly_study_update_rbac_test_token".to_owned();
    let settings = format!(
        r#"[paths]
home_dir = "data"

[auth]
username = ""
password_hash = ""

[[auth.api_tokens]]
name = "adm"
role = "admin"
token_hash = "sha256:{:x}"

[[auth.api_tokens]]
name = "res"
role = "research"
token_hash = "sha256:{:x}"

[[auth.api_tokens]]
name = "ro"
role = "readonly"
token_hash = "sha256:{:x}"
"#,
        Sha256::digest(admin.as_bytes()),
        Sha256::digest(research.as_bytes()),
        Sha256::digest(readonly.as_bytes()),
    );
    let file = home.join("qsuited.toml");
    fs::write(&file, settings).unwrap();
    let auth_cfg: AuthConfig = config::load(Some(file.clone())).unwrap().0.auth.unwrap();
    let mut jobs_cfg = JobsConfig::new(config::resolve(Some(file)).unwrap());
    jobs_cfg.worker.local_enabled = false;
    let manager = JobManager::new(jobs_cfg).unwrap();
    manager.disable_auto_dispatch();
    let auth = AuthService::from_config(auth_cfg, &manager.layout().home_dir).unwrap();
    let router = build_router_with_auth(manager.clone(), home.join("web"), auth);
    Fixture {
        _dir: dir,
        manager,
        router,
        admin,
        research,
        readonly,
    }
}

async fn send(
    router: &Router,
    method: &str,
    path: &str,
    token: Option<&str>,
    payload: Value,
) -> (u16, Value) {
    let mut req = Request::builder()
        .method(method)
        .uri(path)
        .header(header::HOST, "console.test")
        .header(header::CONTENT_TYPE, "application/json");
    if let Some(tok) = token {
        req = req.header(header::AUTHORIZATION, format!("Bearer {tok}"));
    }
    let response = router
        .clone()
        .oneshot(req.body(Body::from(payload.to_string())).unwrap())
        .await
        .unwrap();
    let (parts, body) = response.into_parts();
    let bytes = to_bytes(body, 1024 * 1024).await.unwrap();
    let parsed = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()))
    };
    (parts.status.as_u16(), parsed)
}

async fn create_two_segment_study(f: &Fixture, token: &str, name: &str, set_default: bool) -> i64 {
    let (st, created) = send(
        &f.router,
        "POST",
        "/api/studies",
        Some(token),
        json!({
            "name": name,
            "description": "initial desc",
            "universe": "000300.SH",
            "neutralize": "sector",
            "fee_bps": 5.0,
            "set_default": set_default,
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
    assert_eq!(st, 201, "create study {name}: {created}");
    created["id"].as_i64().unwrap()
}

fn study_row(manager: &JobManager, sid: i64) -> (String, String, String, f64, bool, String) {
    manager
        .db_pool()
        .read()
        .query_row(
            "SELECT name, description, status, fee_bps, is_default, updated_at FROM studies WHERE id=?1",
            [sid],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get::<_, i64>(4)? != 0,
                    r.get(5)?,
                ))
            },
        )
        .unwrap()
}

#[tokio::test]
async fn research_can_close_active_study_to_voided_and_preserves_non_status_updates() {
    let f = setup_fixture();
    let s_default = create_two_segment_study(&f, &f.admin, "study_default", true).await;
    let s_void = create_two_segment_study(&f, &f.research, "study_to_void", false).await;

    // Non-status updates by research remain allowed on active studies.
    let (st, updated) = send(
        &f.router,
        "PUT",
        &format!("/api/studies/{s_void}"),
        Some(&f.research),
        json!({"description": "research updated desc", "fee_bps": 10.0}),
    )
    .await;
    assert_eq!(st, 200, "{updated}");
    assert_eq!(updated["study"]["description"], "research updated desc");
    assert_eq!(updated["study"]["fee_bps"], 10.0);

    // Seed a global factor, an in-flight write eval task, and a read-only score export task.
    let (st, fac) = send(
        &f.router,
        "POST",
        "/api/factors",
        Some(&f.research),
        json!({"name": "void_test_fac", "toml": "[steps]\noutput='close'"}),
    )
    .await;
    assert_eq!(st, 201, "{fac}");
    let fid = fac["id"].as_i64().unwrap();
    f.manager
        .db_pool()
        .write_tx(|tx| {
            for (tid, req_json) in [
                (
                    7001_i64,
                    r#"{"factor_name":"void_test_fac","effective_params":{},"include_series":false}"#,
                ),
                (7002_i64, r#"{"kind":"score_export","factor_name":"void_test_fac"}"#),
            ] {
                tx.execute(
                    "INSERT INTO tasks(task_id, kind, title, study_id, priority, status, created_at, enqueued_at, updated_at)
                     VALUES(?1, 'factor_eval', 't', ?2, 2, 'queued', '2026-01-01', '2026-01-01', '2026-01-01')",
                    rusqlite::params![tid, s_void],
                )?;
                tx.execute(
                    "INSERT INTO factor_eval_tasks(task_id, study_id, segment_seq, factor_id, target_kind, request_json, created_at, updated_at)
                     VALUES(?1, ?2, 1, ?3, 'expr', ?4, '2026-01-01', '2026-01-01')",
                    rusqlite::params![tid, s_void, fid, req_json],
                )?;
            }
            Ok::<_, rusqlite::Error>(())
        })
        .unwrap();

    // Research closes active study -> voided (200), cancelling write task while keeping read-only export.
    let (st, voided) = send(
        &f.router,
        "PUT",
        &format!("/api/studies/{s_void}"),
        Some(&f.research),
        json!({"status": "voided"}),
    )
    .await;
    assert_eq!(st, 200, "{voided}");
    assert_eq!(voided["study"]["status"], "voided");

    let task_status = |tid: i64| -> String {
        f.manager
            .db_pool()
            .read()
            .query_row("SELECT status FROM tasks WHERE task_id=?1", [tid], |r| {
                r.get(0)
            })
            .unwrap()
    };
    assert_eq!(task_status(7001), "cancelled");
    assert_eq!(task_status(7002), "queued");

    // Voiding the default study reassigns default to another active study.
    let s_fallback = create_two_segment_study(&f, &f.research, "study_fallback", false).await;
    let (st, voided_def) = send(
        &f.router,
        "PUT",
        &format!("/api/studies/{s_default}"),
        Some(&f.research),
        json!({"status": "voided"}),
    )
    .await;
    assert_eq!(st, 200, "{voided_def}");
    assert_eq!(voided_def["study"]["status"], "voided");
    assert_eq!(voided_def["study"]["is_default"], false);
    assert!(study_row(&f.manager, s_fallback).4);
}

#[tokio::test]
async fn research_can_close_active_study_to_completed_only_at_final_segment() {
    let f = setup_fixture();
    let sid = create_two_segment_study(&f, &f.research, "study_to_complete", false).await;
    let before = study_row(&f.manager, sid);

    // Before reaching final segment, research gets 400 (not 403), and DB is unchanged.
    let (st, err) = send(
        &f.router,
        "PUT",
        &format!("/api/studies/{sid}"),
        Some(&f.research),
        json!({"status": "completed"}),
    )
    .await;
    assert_eq!(st, 400, "{err}");
    assert_eq!(err["error"]["code"], "invalid_request");
    assert_eq!(study_row(&f.manager, sid), before);

    // Study advance remains strictly admin-only (403 for research).
    let (st, err) = send(
        &f.router,
        "POST",
        &format!("/api/studies/{sid}/advance"),
        Some(&f.research),
        json!({}),
    )
    .await;
    assert_eq!(st, 403, "{err}");
    assert_eq!(err["error"]["code"], "forbidden_role");

    // Admin advances study to final segment.
    let (st, adv) = send(
        &f.router,
        "POST",
        &format!("/api/studies/{sid}/advance"),
        Some(&f.admin),
        json!({}),
    )
    .await;
    assert_eq!(st, 200, "{adv}");
    assert_eq!(adv["study"]["current_segment_seq"], 2);

    // Research closes active study at final segment -> completed (200).
    let (st, done) = send(
        &f.router,
        "PUT",
        &format!("/api/studies/{sid}"),
        Some(&f.research),
        json!({"status": "completed"}),
    )
    .await;
    assert_eq!(st, 200, "{done}");
    assert_eq!(done["study"]["status"], "completed");
    assert_eq!(study_row(&f.manager, sid).2, "completed");
}

#[tokio::test]
async fn research_status_active_is_always_403_before_409_and_closed_repeat_is_409_no_write() {
    let f = setup_fixture();
    let s_active = create_two_segment_study(&f, &f.research, "s_active_guard", false).await;
    let s_voided = create_two_segment_study(&f, &f.research, "s_voided_guard", false).await;
    let s_completed = create_two_segment_study(&f, &f.research, "s_completed_guard", false).await;

    // Close s_voided and s_completed.
    assert_eq!(
        send(
            &f.router,
            "PUT",
            &format!("/api/studies/{s_voided}"),
            Some(&f.research),
            json!({"status": "voided"}),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send(
            &f.router,
            "POST",
            &format!("/api/studies/{s_completed}/advance"),
            Some(&f.admin),
            json!({}),
        )
        .await
        .0,
        200
    );
    assert_eq!(
        send(
            &f.router,
            "PUT",
            &format!("/api/studies/{s_completed}"),
            Some(&f.research),
            json!({"status": "completed"}),
        )
        .await
        .0,
        200
    );

    let snap_active = study_row(&f.manager, s_active);
    let snap_voided = study_row(&f.manager, s_voided);
    let snap_completed = study_row(&f.manager, s_completed);

    // 1. research sending status="active" (alone or with other fields) MUST return 403
    //    on active, voided, completed, and missing studies — strictly before 409 / 404.
    for (label, sid) in [
        ("active->active", s_active),
        ("voided->active", s_voided),
        ("completed->active", s_completed),
        ("missing->active", 999_999),
    ] {
        for payload in [
            json!({"status": "active"}),
            json!({"status": "active", "description": "reopen attempt"}),
            json!({"status": "active", "fee_bps": 12.0}),
        ] {
            let (st, err) = send(
                &f.router,
                "PUT",
                &format!("/api/studies/{sid}"),
                Some(&f.research),
                payload.clone(),
            )
            .await;
            assert_eq!(st, 403, "{label} {payload}: {err}");
            assert_eq!(err["error"]["code"], "forbidden_role");
        }
    }
    assert_eq!(study_row(&f.manager, s_active), snap_active);
    assert_eq!(study_row(&f.manager, s_voided), snap_voided);
    assert_eq!(study_row(&f.manager, s_completed), snap_completed);

    // 2. research sending status="completed"|"voided" or non-status edits on already-closed studies
    //    MUST return 409 conflict with zero DB mutation.
    for (label, sid, snap) in [
        ("voided", s_voided, &snap_voided),
        ("completed", s_completed, &snap_completed),
    ] {
        for payload in [
            json!({"status": "voided"}),
            json!({"status": "completed"}),
            json!({"description": "mutated"}),
            json!({"name": "mutated_name"}),
            json!({"fee_bps": 15.0}),
        ] {
            let (st, err) = send(
                &f.router,
                "PUT",
                &format!("/api/studies/{sid}"),
                Some(&f.research),
                payload.clone(),
            )
            .await;
            assert_eq!(st, 409, "{label} research {payload}: {err}");
            assert_eq!(err["error"]["code"], "conflict");
            assert_eq!(&study_row(&f.manager, sid), snap);
        }
    }

    // 3. Admin existing behavior on closed studies remains 409 (including status="active").
    for (sid, snap) in [(s_voided, &snap_voided), (s_completed, &snap_completed)] {
        for payload in [
            json!({"status": "active"}),
            json!({"status": "voided"}),
            json!({"status": "completed"}),
            json!({"description": "admin_edit"}),
        ] {
            let (st, err) = send(
                &f.router,
                "PUT",
                &format!("/api/studies/{sid}"),
                Some(&f.admin),
                payload.clone(),
            )
            .await;
            assert_eq!(st, 409, "admin closed {sid} {payload}: {err}");
            assert_eq!(err["error"]["code"], "conflict");
            assert_eq!(&study_row(&f.manager, sid), snap);
        }
    }
}

#[tokio::test]
async fn readonly_unauth_forbidden_endpoints_path_variants_and_admin_preserved() {
    let f = setup_fixture();
    let sid = create_two_segment_study(&f, &f.admin, "s_matrix_guard", true).await;
    let snap = study_row(&f.manager, sid);

    // 1. ReadOnly token gets 403 on all PUT /api/studies/{sid} payloads.
    for payload in [
        json!({"status": "voided"}),
        json!({"status": "completed"}),
        json!({"status": "active"}),
        json!({"description": "ro_edit"}),
    ] {
        let (st, err) = send(
            &f.router,
            "PUT",
            &format!("/api/studies/{sid}"),
            Some(&f.readonly),
            payload.clone(),
        )
        .await;
        assert_eq!(st, 403, "readonly {payload}: {err}");
        assert_eq!(err["error"]["code"], "forbidden_role");
    }

    // 2. Unauthenticated and invalid bearer tokens get 401.
    for tok in [None, Some("qs_pat_invalid_token")] {
        let (st, err) = send(
            &f.router,
            "PUT",
            &format!("/api/studies/{sid}"),
            tok,
            json!({"status": "voided"}),
        )
        .await;
        assert_eq!(st, 401, "unauth {tok:?}: {err}");
        assert_eq!(err["error"]["code"], "unauthorized");
    }

    // 3. Forbidden endpoints and path-variant bypass attempts by research.
    for (method, path, payload) in [
        ("POST", format!("/api/studies/{sid}/advance"), json!({})),
        ("POST", format!("/api/studies/{sid}/advance/"), json!({})),
        ("POST", format!("/api/studies/{sid}/Advance"), json!({})),
        ("POST", format!("/api/studies/{sid}/%61dvance"), json!({})),
        ("POST", format!("/api/studies/{sid}/set-default"), json!({})),
        ("DELETE", format!("/api/studies/{sid}"), json!({})),
        (
            "DELETE",
            format!("/api/studies/{sid}/factor-sets/1"),
            json!({}),
        ),
        (
            "DELETE",
            format!("/api/studies/{sid}/backtests/1"),
            json!({}),
        ),
        (
            "PUT",
            format!("/api/Studies/{sid}"),
            json!({"status": "voided"}),
        ),
        (
            "PUT",
            format!("/api/studies//{sid}"),
            json!({"status": "voided"}),
        ),
        (
            "PUT",
            "/api/studies/s_matrix%5Fguard".to_owned(),
            json!({"status": "active"}),
        ),
    ] {
        let (st, err) = send(&f.router, method, &path, Some(&f.research), payload).await;
        assert_eq!(st, 403, "research {method} {path}: {err}");
        assert_eq!(err["error"]["code"], "forbidden_role");
    }

    // Trailing slash variants on PUT /api/studies/{sid}/(/) must not bypass routing or mutate DB.
    for slash_path in [
        format!("/api/studies/{sid}/"),
        format!("/api/studies/{sid}//"),
    ] {
        let (st_slash, _) = send(
            &f.router,
            "PUT",
            &slash_path,
            Some(&f.research),
            json!({"status": "active"}),
        )
        .await;
        assert_eq!(st_slash, 404, "{slash_path}");
    }
    assert_eq!(study_row(&f.manager, sid), snap);

    // 4. Admin existing update/advance/close flow remains intact.
    let (st, upd) = send(
        &f.router,
        "PUT",
        &format!("/api/studies/{sid}"),
        Some(&f.admin),
        json!({"description": "admin desc", "fee_bps": 12.5}),
    )
    .await;
    assert_eq!(st, 200, "{upd}");
    assert_eq!(upd["study"]["description"], "admin desc");
    assert_eq!(upd["study"]["fee_bps"], 12.5);

    let (st, adv) = send(
        &f.router,
        "POST",
        &format!("/api/studies/{sid}/advance"),
        Some(&f.admin),
        json!({}),
    )
    .await;
    assert_eq!(st, 200, "{adv}");

    let (st, closed) = send(
        &f.router,
        "PUT",
        &format!("/api/studies/{sid}"),
        Some(&f.admin),
        json!({"status": "completed"}),
    )
    .await;
    assert_eq!(st, 200, "{closed}");
    assert_eq!(closed["study"]["status"], "completed");
}
