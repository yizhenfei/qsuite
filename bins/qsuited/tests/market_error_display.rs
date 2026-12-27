#![cfg(unix)]

mod common;
#[path = "support/workbench.rs"]
mod workbench;

use qsuite_jobs::{JobManager, JobsConfig};
use qsuite_storage::{
    PathSource, StorageLayout,
    config::{ApiTokenConfig, ApiTokenRole, AuthConfig},
    tasks::TaskStatus,
};
use qsuited::{auth::AuthService, http::build_router_with_auth};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{fs, process::Command, time::Duration};
use tokio::time::{sleep, timeout};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn market_errors_in_task_and_business_views() {
    let dir = tempfile::tempdir().unwrap();
    let mut layout = StorageLayout::new(dir.path().join("home"), PathSource::Cli);
    layout.market_dir = dir.path().join("custom mount (east)/私有行情");
    layout.ensure_dirs().unwrap();
    let days = workbench::market_fixture(&layout, 10, true);
    let lock = layout.market_dir.join(".lock");
    let mut config = JobsConfig::new(layout);
    config.qworker_bin = common::worker::binary();
    config.worker.compute_threads = Some(2);
    config.storage.job_log_max_bytes = 48;
    let manager = JobManager::new(config).unwrap();
    manager.disable_auto_dispatch();
    let token = |name: &str, role| ApiTokenConfig {
        name: name.into(),
        role,
        enabled: true,
        token_hash: format!("sha256:{:x}", Sha256::digest(name)),
    };
    let auth = AuthService::from_config(
        AuthConfig {
            api_tokens: vec![
                token("admin", ApiTokenRole::Admin),
                token("research", ApiTokenRole::Research),
                token("readonly", ApiTokenRole::ReadOnly),
            ],
            ..Default::default()
        },
        &manager.layout().home_dir,
    )
    .unwrap();
    let router = build_router_with_auth(manager.clone(), dir.path().join("web"), auth);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let http: ureq::Agent = ureq::Agent::config_builder()
        .proxy(None)
        .http_status_as_error(false)
        .timeout_global(Some(Duration::from_secs(90)))
        .build()
        .into();
    let api = |role: &str, path: &str, body: Option<Value>, status: u16| -> Value {
        let endpoint = format!("{url}{path}");
        let bearer = format!("Bearer {role}");
        let mut response = match body {
            None => http.get(endpoint).header("Authorization", bearer).call(),
            Some(body) => http
                .post(endpoint)
                .header("Authorization", bearer)
                .header("Content-Type", "application/json")
                .send(body.to_string()),
        }
        .unwrap();
        let raw = response.body_mut().read_to_string().unwrap();
        assert_eq!(response.status(), status, "{role} {path}: {raw}");
        serde_json::from_str(&raw).unwrap()
    };
    let post = |path: &str, body, status| api("research", path, Some(body), status);
    let study = post(
        "/api/studies",
        json!({
            "name":"market_display", "universe":"all-stock", "min_list_days":0, "neutralize":"none",
            "segments":[{"name":"train","start_date":days[70],"end_date":days[95]}],
            "phases":[{"phase_kind":"strategy_backtest","segment_seq":1},
                      {"phase_kind":"factor_screening","segment_seq":1}]
        }),
        201,
    )["id"]
        .to_string();
    let factor = post(
        "/api/factors",
        json!({
            "name":"alpha", "study":study, "toml":"[steps]\noutput = 'volume'"
        }),
        201,
    )["id"]
        .to_string();
    let arena = post(
        "/api/mining-arenas",
        json!({
            "name":"market_display", "universe":"all-stock", "benchmark":"000300.SH",
            "start_date":days[70],"end_date":days[95], "min_list_days":0
        }),
        201,
    )["id"]
        .to_string();
    post(
        "/api/strategies",
        json!({"name":"demo","template_key":"blank_skeleton"}),
        201,
    );
    let compiled = post("/api/strategies/demo/compile", json!({}), 200);
    assert!(compiled["latest_build"].is_object(), "{compiled}");

    let tasks = format!("/api/studies/{study}/backtest-tasks");
    let evals = format!("/api/studies/{study}/factor-evals");
    let range = format!("/api/mining-arenas/{arena}/factor-evals");
    let pending = post(&range, json!({"factor":factor}), 202);
    assert_eq!(pending["status"], "queued");
    assert!(pending["error"].is_null());
    let cancel = format!("{range}/{}/cancel", pending["eval_id"].as_str().unwrap());
    assert_eq!(post(&cancel, json!({}), 200)["status"], "cancelled");
    assert_eq!(
        api("readonly", &evals, Some(json!({"factor":factor})), 403)["error"]["code"],
        "forbidden_role"
    );
    assert_eq!(
        api("research", &format!("{tasks}?view=bad"), None, 400)["error"]["code"],
        "invalid_request"
    );
    assert_eq!(
        api("readonly", &format!("{evals}/fe_99999"), None, 404)["error"]["code"],
        "not_found"
    );
    let backtest = post(&tasks, json!({"strategy":"demo"}), 202)["task_id"]
        .as_i64()
        .unwrap();
    let eval = post(&evals, json!({"factor":factor}), 202)["task_id"]
        .as_i64()
        .unwrap();
    let arena_eval = post(&range, json!({"factor":factor}), 202)["task_id"]
        .as_i64()
        .unwrap();
    let ids = [backtest, eval, arena_eval];
    // Seed a separate historical failure before dispatch. The old layout
    // and message wording have no relation to the current configuration.
    let legacy = post(&evals, json!({"factor":factor}), 202)["task_id"]
        .as_i64()
        .unwrap();
    let pinned = post(&evals, json!({"factor":factor}), 202)["task_id"]
        .as_i64()
        .unwrap();
    let previous = "opening /retired-feed/snapshot store/.lock: permission denied (os error 13)";
    let digest = "d".repeat(64);
    let archive = format!("retired market/manifest.history/{digest}.json");
    let missing = qsuite_store::StoreError::ManifestNotFound(archive.clone().into());
    let checkpoint_error = format!("missing or corrupt pinned market snapshot {digest}: {missing}");
    let updated = manager
        .db_pool()
        .write_tx(|tx| {
            let mut statement = tx.prepare(
                "UPDATE tasks SET status='failed', error_message=?1
                 WHERE task_id=?2 AND status='queued'",
            )?;
            let first = statement.execute(rusqlite::params![previous, legacy])?;
            let second = statement.execute(rusqlite::params![checkpoint_error, pinned])?;
            Ok::<_, rusqlite::Error>(first + second)
        })
        .unwrap();
    assert_eq!(updated, 2);

    let strategy_line = "2024/04/03 000300.SH 持仓 1/2, src/strategy.rs:9\n";
    let log = manager.backtest_task_log_path(backtest);
    fs::create_dir_all(log.parent().unwrap()).unwrap();
    fs::write(log, strategy_line).unwrap();

    // Fail at first snapshot binding, after the submissions have passed validation.
    fs::remove_file(&lock).unwrap();
    fs::create_dir(&lock).unwrap();
    let (stop, shutdown) = tokio::sync::watch::channel(false);
    let scheduler = {
        let m = manager.clone();
        tokio::spawn(async move { m.run_scheduler(shutdown).await })
    };
    timeout(Duration::from_secs(60), async {
        while ids
            .iter()
            .any(|&id| manager.task(id).unwrap().status != TaskStatus::Failed)
        {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    stop.send_replace(true);
    scheduler.await.unwrap().unwrap();

    // A historical event from an unrelated storage layout must use the
    // same projection even though its mount and message format differ.
    let event = json!({"details":[{
        "cause":"failed opening /old-volume/a b/manifest.json: denied",
        "sdk":"src/strategy.rs:9", "route":"/api/tasks/7"
    }]});
    manager
        .db_pool()
        .write_tx(|tx| {
            tx.execute(
                "INSERT INTO task_events(task_id,run_epoch,event_kind,detail_json,created_at)
                 VALUES(?1,1,'error',?2,'2026-01-01T00:00:00Z')",
                rusqlite::params![eval, event.to_string()],
            )
        })
        .unwrap();

    let cli_bin = workbench::build_bin("qsuite");
    let cli = |role: &str, args: &str, exit: i32| -> Value {
        let result = Command::new(&cli_bin)
            .current_dir(dir.path())
            .env("QSUITE_URL", &url)
            .env("QSUITE_TOKEN", role)
            .env("QSUITE_STUDY", &study)
            .env_remove("QSUITE_PROFILE")
            .env("QSUITE_CLIENT_CONFIG", dir.path().join("unused.toml"))
            .args(args.split_whitespace())
            .arg("--json")
            .output()
            .unwrap();
        assert_eq!(
            result.status.code(),
            Some(exit),
            "{role} {args}: {result:?}"
        );
        assert!(!String::from_utf8_lossy(&result.stderr).contains("私有行情"));
        serde_json::from_slice(&result.stdout).unwrap()
    };
    let get = |role, path: &str| api(role, path, None, 200);
    let raw = |id| manager.task(id).unwrap().error_message.unwrap();
    let original = ids.map(raw);
    for role in ["admin", "readonly", "research"] {
        let page = get(role, "/api/tasks?status=failed");
        assert_eq!(page["total"], 5);
        assert_eq!(
            page["items"],
            cli(role, "tasks list --status failed", 0)["items"]
        );
        let events = cli(role, &format!("tasks events {eval}"), 0);
        let shown: Value =
            serde_json::from_str(events["items"][0]["detail_json"].as_str().unwrap()).unwrap();
        let mut expected = event.clone();
        if role != "admin" {
            expected["details"][0]["cause"] = json!("failed opening [REDACTED_PATH]: denied");
            assert!(!page.to_string().contains("私有行情"));
            assert!(!page.to_string().contains("retired-feed"));
            assert!(!page.to_string().contains("manifest.history"));
        }
        assert_eq!(shown, expected);
        let cause = if role == "admin" {
            previous
        } else {
            "opening [REDACTED_PATH]: permission denied (os error 13)"
        };
        assert_eq!(get(role, &format!("{evals}/fe_{legacy}"))["error"], cause);
        assert_eq!(
            cli(role, &format!("tasks show {legacy}"), 0)["error_message"],
            cause
        );
        let expected = if role == "admin" {
            checkpoint_error.clone()
        } else {
            checkpoint_error.replace(&archive, "[REDACTED_PATH]")
        };
        assert_eq!(
            get(role, &format!("/api/tasks/{pinned}"))["error_message"],
            expected
        );
        assert_eq!(
            get(role, &format!("{evals}/fe_{pinned}"))["error"],
            expected
        );
        assert_eq!(
            cli(role, &format!("factor eval-show fe_{pinned}"), 0)["error"],
            expected
        );
        let wait = cli(role, &format!("tasks wait {pinned}"), 1);
        assert_eq!(wait["error"]["code"], "task_failed");
        assert!(
            wait["error"]["message"]
                .as_str()
                .unwrap()
                .ends_with(&expected)
        );
    }
    for (id, message) in ids.into_iter().zip(&original) {
        assert!(
            message.contains("market lock must be a regular file"),
            "{message}"
        );
        assert!(message.contains(lock.to_str().unwrap()), "{message}");
        for role in ["admin", "readonly", "research"] {
            let task = get(role, &format!("/api/tasks/{id}"));
            let expected = if role == "admin" {
                message.clone()
            } else {
                message.replace(lock.to_str().unwrap(), "[REDACTED_PATH]")
            };
            let route = task["detail_route"].as_str().unwrap();
            let detail = get(role, route);
            let field = if id == backtest {
                "error_message"
            } else {
                "error"
            };
            let logs = get(role, &format!("/api/tasks/{id}/logs"));
            if role != "admin" {
                assert!(!logs.to_string().contains("私有行情"));
                assert!(!detail.to_string().contains("私有行情"));
            }
            assert_eq!(task["error_message"], expected, "{role} {id}");
            assert_eq!(task["status"], "failed");
            assert_eq!(detail[field], expected, "{role} {route}");
            assert!(
                logs["content"].as_str().unwrap().contains(&expected),
                "{role} {logs}"
            );
            let shown = cli(role, &format!("tasks show {id}"), 0);
            assert_eq!(shown["error_message"], expected);
            let wait = cli(role, &format!("tasks wait {id}"), 1);
            assert_eq!(wait["error"]["code"], "task_failed");
            assert_eq!(wait["error"]["task_status"], "failed");
            assert_eq!(wait["error"]["task_id"], id.to_string());
            assert!(
                wait["error"]["message"]
                    .as_str()
                    .unwrap()
                    .ends_with(&expected)
            );
            if id == eval {
                assert_eq!(
                    cli(role, &format!("factor eval-show fe_{id}"), 0)["error"],
                    expected
                );
            }
            if id == backtest {
                assert!(logs["content"].as_str().unwrap().starts_with(strategy_line));
                assert_eq!(get(role, &tasks)[0]["error_message"], expected);
                assert_eq!(get(role, &format!("{tasks}/{id}/logs")), logs);
                assert_eq!(cli(role, &format!("tasks logs {id}"), 0), logs);
                let mut offset = 0;
                let mut assembled = String::new();
                while offset < logs["file_size"].as_u64().unwrap() {
                    let part = get(role, &format!("{tasks}/{id}/logs?offset={offset}&limit=7"));
                    assert_eq!(part["offset"], offset);
                    assert_eq!(part["file_size"], logs["file_size"]);
                    let next = part["next_offset"].as_u64().unwrap();
                    assert!(next > offset);
                    assembled.push_str(part["content"].as_str().unwrap());
                    offset = next;
                }
                assert_eq!(assembled, logs["content"]);
                assert_eq!(cli(role, &format!("backtest wait {id}"), 1), wait);
                let summary = get(role, &format!("{tasks}?view=summary&status=failed"));
                assert_eq!(
                    summary["items"][0]["error_message"],
                    message.replace(lock.to_str().unwrap(), "[REDACTED_PATH]")
                );
            }
        }
    }
    assert_eq!(ids.map(raw), original);
    assert_eq!(raw(legacy), previous);
    assert_eq!(raw(pinned), checkpoint_error);
    server.abort();
    let _ = server.await;
}
