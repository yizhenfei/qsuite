use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Method, Request, StatusCode, header},
};
#[path = "support/workbench.rs"]
mod workbench;
use qsuite_core::{Decimal, TradeDate};
use qsuite_factor_store::{CreateFactorInput, FactorSource, FactorStore};
use qsuite_jobs::{JobManager, JobsConfig};
use qsuite_storage::{PathSource, StorageLayout};
use qsuite_store::DataStore;
use qsuited::http::build_router;
use serde_json::{Value, json};
use std::{fs, time::Duration};
use tokio::time::timeout;
use tower::ServiceExt as _;
use workbench::{build_bin, market_fixture};

async fn request(
    router: &Router,
    method: Method,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, String, String) {
    let mut request = Request::builder().method(method).uri(uri);
    if body.is_some() {
        request = request.header(header::CONTENT_TYPE, "application/json");
    }
    let response = router
        .clone()
        .oneshot(
            request
                .body(body.map_or_else(Body::empty, |body| Body::from(body.to_string())))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let mime = response
        .headers()
        .get(header::CONTENT_TYPE)
        .map_or("", |value| value.to_str().unwrap())
        .to_owned();
    let bytes = to_bytes(response.into_body(), 2 * 1024 * 1024)
        .await
        .unwrap();
    (status, mime, String::from_utf8(bytes.to_vec()).unwrap())
}

async fn api(
    router: &Router,
    method: Method,
    uri: &str,
    body: Option<Value>,
    expected: StatusCode,
) -> Value {
    let (status, mime, raw) = request(router, method, uri, body).await;
    assert_eq!(status, expected, "{uri}: {raw}");
    assert!(mime.starts_with("application/json"), "{uri}: {mime}");
    serde_json::from_str(&raw).unwrap()
}

async fn get(router: &Router, uri: &str) -> Value {
    api(router, Method::GET, uri, None, StatusCode::OK).await
}

fn remote(manager: &JobManager, bin: &std::path::Path) -> tokio::process::Child {
    let dir = &manager.layout().home_dir;
    let path = dir.join("remote.toml");
    let addr = manager.cluster_status().worker_server_addr.unwrap();
    fs::write(&path,format!("[node]\nmaster='{addr}'\nauth_token='secret'\n[cas]\ncache_dir='{}'\n[worker]\ncompute_threads=2\n",dir.join("remote").display())).unwrap();
    tokio::process::Command::new(bin)
        .arg("--config")
        .arg(path)
        .kill_on_drop(true)
        .spawn()
        .unwrap()
}

async fn compile(router: &Router) -> (i64, i64, Value) {
    let templates = get(router, "/api/strategy-templates").await;
    assert_eq!(templates.as_array().unwrap().len(), 6);
    let body = json!({"name":"momentum", "template_key":"factor_topk_rebalance"});
    let created = api(
        router,
        Method::POST,
        "/api/strategies",
        Some(body.clone()),
        StatusCode::CREATED,
    )
    .await;
    api(
        router,
        Method::POST,
        "/api/strategies",
        Some(body),
        StatusCode::CONFLICT,
    )
    .await;
    let id = created["strategy"]["id"].as_i64().unwrap();
    let uri = format!("/api/strategies/{id}");
    let compiled = api(
        router,
        Method::POST,
        &format!("{uri}/compile"),
        Some(json!({"source_code":created["strategy"]["source_code"].as_str().unwrap().replace("self.params = params;",r#"_ctx.info("remote strategy init"); self.params = params;"#)})),
        StatusCode::OK,
    )
    .await;
    let build = &compiled["latest_build"];
    assert_eq!(build["build_seq"], 1, "{compiled}");
    let build_id = build["id"].as_i64().unwrap();
    let source = build["source_code"].clone();
    assert!(source.as_str().unwrap().contains("remote strategy init"));
    assert_eq!(
        get(
            router,
            "/api/strategies?status=ready&q=mom&limit=1&offset=0"
        )
        .await["total"],
        1
    );
    api(
        router,
        Method::PUT,
        &uri,
        Some(json!({"description":"draft"})),
        StatusCode::OK,
    )
    .await;
    let failed = api(
        router,
        Method::POST,
        &format!("{uri}/compile"),
        Some(
            json!({"source_code":"fn broken() { let a = ; }", "factor_slots":[], "param_specs":[]}),
        ),
        StatusCode::OK,
    )
    .await;
    assert_eq!(failed["strategy"]["last_compile_status"], "failed");
    assert!(
        failed["strategy"]["last_diagnostics"]
            .as_array()
            .unwrap()
            .iter()
            .any(|d| d["line"] == 1)
    );
    assert_eq!(failed["latest_build"], *build);
    assert_eq!(
        get(router, &format!("{uri}/builds/{build_id}")).await,
        *build
    );
    assert_eq!(get(router, &uri).await["strategy"]["description"], "draft");
    (id, build_id, source)
}

async fn study(router: &Router, name: &str, days: &[TradeDate]) -> i64 {
    let templates = get(router, "/api/study-templates").await;
    let template = templates
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["key"] == "standard_2seg")
        .unwrap();
    let study = api(router, Method::POST, "/api/studies", Some(json!({
        "name":name, "universe":"000300.SH", "neutralize":"market", "min_list_days":2,
        "segments":[
            {"name":"research","start_date":days[72].to_string(),"end_date":days[92].to_string()},
            {"name":"holdout","start_date":days[93].to_string(),"end_date":days[115].to_string()}
        ],
        "phases":template["phases"]
    })), StatusCode::CREATED).await;
    study["id"].as_i64().unwrap()
}

async fn submit(router: &Router, tasks: &str, body: Value) -> i64 {
    let task = api(
        router,
        Method::POST,
        tasks,
        Some(body),
        StatusCode::ACCEPTED,
    )
    .await;
    assert_eq!(task["status"], "queued");
    assert_eq!(task["request"]["params"]["hold_buffer_k"], "30");
    assert_eq!(
        task["request"]["factor_bindings"][0]["factor_name"],
        "price"
    );
    task["id"].as_i64().unwrap()
}

async fn wait_task(manager: &JobManager, id: i64, waiting: bool) {
    use qsuite_backtest_store::BacktestTaskStatus::*;
    let store = manager.backtest_store();
    let mut changes = manager.backtest_updates();
    let path = manager.backtest_task_log_path(id);
    timeout(
        Duration::from_secs(30),
        changes.wait_for(|_| {
            let record = store.get_backtest_task(id).unwrap();
            matches!(record.status, Completed | Failed | Cancelled)
                || (waiting && fs::read_to_string(&path).is_ok_and(|s| s.contains("等待算力节点")))
        }),
    )
    .await
    .unwrap()
    .unwrap();
    if waiting {
        assert_eq!(store.get_backtest_task(id).unwrap().status, Running);
    }
}

fn task(list: &Value, id: i64) -> &Value {
    list.as_array()
        .unwrap()
        .iter()
        .find(|t| t["id"] == id)
        .unwrap()
}

fn completed(list: &Value, id: i64) -> i64 {
    let record = task(list, id);
    assert_eq!(record["status"], "completed", "{record}");
    record["run_id"].as_i64().unwrap()
}

#[test]
fn recovery_requeues_interrupted_backtests_and_preserves_the_queue() {
    use qsuite_backtest_store::{BacktestTaskStatus, CreateStrategyInput, RecordBuildSuccessInput};
    let dir = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(dir.path().to_owned(), PathSource::Cli);
    layout.ensure_dirs().unwrap();
    let cfg = JobsConfig::new(layout);
    let manager = JobManager::new(cfg.clone()).unwrap();
    let store = manager.backtest_store();
    let strategy = store
        .create_strategy(&CreateStrategyInput {
            name: "test".into(),
            source_code: "fn init() {}".into(),
            ..Default::default()
        })
        .unwrap()
        .strategy;
    let build = store
        .record_strategy_build_success(
            strategy.id,
            &RecordBuildSuccessInput {
                source_code: strategy.source_code,
                ..Default::default()
            },
        )
        .unwrap();
    let enqueue = || {
        store
            .create_backtest_task(1, 1, None, strategy.id, build.id, &Default::default())
            .unwrap()
            .id
    };
    let first = enqueue();
    let second = enqueue();
    let valid_pin = "a".repeat(64);
    let third = enqueue();
    let fourth = enqueue();
    manager
        .db_pool()
        .write_tx(|tx| {
            qsuite_storage::tasks::TaskStore::claim_next_task_in(tx, 10, "2026-01-01T00:00:00Z")
        })
        .unwrap()
        .unwrap();
    manager.db_pool().write_tx(|tx|{
        tx.execute("INSERT INTO task_checkpoints(task_id,commit_seq,schema_version,snapshot_ref,cursor_json,updated_at)
            VALUES(?1,1,1,?2,json_object('build',?3,'segment',1,'request',json('{}')),'t')",rusqlite::params![third,valid_pin,build.id])?;
        tx.execute("INSERT INTO task_checkpoints(task_id,commit_seq,schema_version,snapshot_ref,cursor_json,updated_at)
            VALUES(?1,1,1,'corrupt-ref',json_object('build',?2,'segment',1,'request',json('{}')),'t')",rusqlite::params![fourth,build.id])?;
        Ok::<_,qsuite_jobs::JobsError>(())
    }).unwrap();
    drop(manager);
    let restarted = JobManager::new(cfg).unwrap();
    let preserved_pin: Option<String> = restarted
        .db_pool()
        .read()
        .query_row(
            "SELECT snapshot_ref FROM task_checkpoints WHERE task_id=?",
            [third],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(preserved_pin.as_deref(), Some(valid_pin.as_str()));
    let preserved_corrupt: Option<String> = restarted
        .db_pool()
        .read()
        .query_row(
            "SELECT snapshot_ref FROM task_checkpoints WHERE task_id=?",
            [fourth],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(preserved_corrupt.as_deref(), Some("corrupt-ref"));
    let interrupted = store.get_backtest_task(first).unwrap();
    assert_eq!(interrupted.status, BacktestTaskStatus::Queued);
    assert!(interrupted.error_message.is_none());
    assert_eq!(
        store.get_backtest_task(second).unwrap().status,
        BacktestTaskStatus::Queued
    );
    restarted
        .db_pool()
        .write_tx(|tx| {
            qsuite_storage::tasks::TaskStore::claim_next_task_in(tx, 10, "2026-01-01T00:00:01Z")
        })
        .unwrap()
        .unwrap();
    restarted.recover_running_jobs().unwrap();
    assert_eq!(
        store.get_backtest_task(first).unwrap().status,
        BacktestTaskStatus::Queued
    );
}

#[tokio::test]
async fn strategy_workbench() {
    let dir = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(dir.path().join("home"), PathSource::Cli);
    layout.ensure_dirs().unwrap();
    let dates = market_fixture(&layout, 10, false);
    let mut cfg = JobsConfig::new(layout);
    cfg.worker.local_enabled = false;
    cfg.worker_server = Some(qsuite_storage::config::WorkerServerConfig {
        bind: Some("127.0.0.1:0".parse().unwrap()),
        auth_token: Some("secret".into()),
        heartbeat_interval_secs: 1,
        heartbeat_timeout_secs: 8,
        ..Default::default()
    });
    let worker_bin = build_bin("qworker");
    cfg.qworker_bin = worker_bin.clone();
    let manager = JobManager::new(cfg).unwrap();
    let (stop, shutdown) = tokio::sync::watch::channel(false);
    let scheduler = tokio::spawn({
        let manager = manager.clone();
        async move { manager.run_scheduler(shutdown).await }
    });
    let router = build_router(manager.clone(), dir.path().join("web"));
    let (strategy, build, source) = compile(&router).await;
    let study_id = study(&router, "primary", &dates).await;
    let other = study(&router, "other", &dates).await;
    let factor = FactorStore::open_pool_default(manager.layout().db_path())
        .unwrap()
        .create_factor_in_study(
            study_id,
            CreateFactorInput {
                name: Some("price"),
                expr_toml: "[steps]\noutput = 'close'",
                description: None,
                parents: &[],
                source: FactorSource::Manual,
                source_model: None,
                is_composite: false,
            },
        )
        .unwrap();
    let study = format!("/api/studies/{study_id}");
    let tasks = format!("{study}/backtest-tasks");
    let runs = format!("{study}/backtests");
    let binding = json!({"slot":"signal","factor_id":factor.id});
    let body = |name: &str| json!({"name":name,"strategy_id":strategy,"factor_bindings":[binding]});
    for invalid in [
        json!({"phase_sweep":1,"experiment":body("short")}),
        json!({"phase_sweep":21,"experiment":body("long")}),
        json!({"phase_sweep":5,"experiment":{"strategy_id":strategy,"factor_bindings":[binding],"end_date":dates[93].to_string()}}),
        json!({"phase_sweep":5,"experiment":{"strategy_id":strategy,"factor_bindings":[binding],"start_date":dates[91].to_string()}}),
        json!({"strategy_id":strategy,"factor_bindings":[binding],"slippage_bps":"10000"}),
        json!({"strategy_id":strategy,"factor_bindings":[binding],"risk_free_rate":"-1"}),
        json!({"strategy_id":strategy,"request":{"factor_bindings":[binding],"slippage_bps":"-0.01"}}),
        json!({"strategy_id":strategy,"request":{"factor_bindings":[binding],"risk_free_rate":"0.12345678901234567890123456789"}}),
        json!({"strategy_id":strategy}),
        json!({"strategy_id":strategy,"factor_bindings":[binding,binding]}),
        json!({"strategy_id":strategy,"factor_bindings":[binding],"end_date":dates[93].to_string()}),
        json!({"strategy_id":strategy,"factor_bindings":[binding],"start_date":"bad"}),
        json!({"strategy_id":strategy,"factor_bindings":[binding],"start_date":dates[86].to_string(),"end_date":dates[82].to_string()}),
    ] {
        api(
            &router,
            Method::POST,
            &tasks,
            Some(invalid),
            StatusCode::BAD_REQUEST,
        )
        .await;
    }
    fs::remove_dir_all(manager.layout().strategies_cache_dir()).unwrap();
    let mut costs = body("baseline");
    costs["slippage_bps"] = json!("15");
    costs["slippage_ticks"] = json!(1);
    costs["risk_free_rate"] = json!("0.02");
    let first = submit(&router, &tasks, costs).await;
    wait_task(&manager, first, true).await;
    assert!(manager.scheduler_demand().scalable_core_secs() > 0.);
    assert!(!manager.cluster_status().local_enabled);
    assert!(manager.cluster_status().workers.is_empty());
    assert_eq!(get(&router, &runs).await["total"], 0);
    let mut worker = remote(&manager, &worker_bin);
    let second = submit(
        &router,
        &tasks,
        json!({
            "name":"variation","strategy":"momentum","strategy_build_id":build,
            "request":{"factor_bindings":[binding],"params":{"top_k":"2"}}
        }),
    )
    .await;
    let mut bad_input = body("invalid");
    bad_input["params"] = json!({"top_k":"0"});
    let failed = submit(&router, &tasks, bad_input).await;
    for id in [first, second, failed] {
        wait_task(&manager, id, false).await;
    }
    let list = get(&router, &tasks).await;
    let a = completed(&list, first);
    let b = completed(&list, second);
    let priced = manager.backtest_store().get_run(&a.to_string()).unwrap();
    let config = &priced.summary.config;
    assert_eq!(config["slippage_bps"], "15");
    assert_eq!(config["slippage_ticks"], 1);
    assert_eq!(config["slippage_limit_policy"], "clamp");
    assert_eq!(config["risk_free_rate"], "0.02");
    assert_eq!(config["risk_free_daily_method"], "simple_252");
    let metrics = &priced.summary.metrics;
    assert!(metrics.total_slippage_cost > Decimal::ZERO);
    assert!(metrics.utilization.is_some() && metrics.min_utilization.is_some());
    assert!(metrics.yearly[0].cost_ratio.is_some());
    assert!(metrics.yearly[0].trades_per_year.is_some());
    let cluster = manager.cluster_status();
    assert!(
        cluster.workers[0]
            .telemetry
            .warm_scopes
            .iter()
            .any(|scope| scope.starts_with("bt:"))
    );
    let home = &manager.layout().home_dir;
    assert!(!manager.layout().local_worker_config_path().exists());
    let cache = home.join("remote");
    assert!(!cache.join("manifest.json").exists());
    let manifest_id = DataStore::new(manager.layout().market_dir())
        .current_manifest_id()
        .unwrap()
        .unwrap();
    let cached_manifest_path = cache.join("manifests").join(format!("{manifest_id}.json"));
    assert!(cached_manifest_path.is_file());
    let manifest: qsuite_store::Manifest =
        serde_json::from_slice(&std::fs::read(&cached_manifest_path).unwrap()).unwrap();
    let sha = &manifest.tables.daily_bar.unwrap().partitions[0].sha256;
    assert!(
        cache
            .join("blobs")
            .join(&sha[..2])
            .join(format!("{sha}.parquet"))
            .is_file()
    );
    let saved = manager.backtest_store().get_run(&b.to_string()).unwrap();
    assert_eq!(saved.equity_curve.len(), 21);
    assert_eq!(saved.equity_curve[0].trade_date, dates[72]);
    assert_eq!(saved.equity_curve[0].total_equity, Decimal::from(1_000_000));
    assert_eq!(
        saved.equity_curve[20].benchmark_close,
        Some(Decimal::from(1092))
    );
    assert_eq!(saved.trades.len(), saved.summary.metrics.total_fills);
    let export = get(&router, &format!("{runs}/{b}/export")).await;
    assert_eq!(export["equity_curve"], json!(saved.equity_curve));
    assert_eq!(export["trades"], json!(saved.trades));
    assert_eq!(export["summary"]["id"], b);
    let trade = &saved.trades[0];
    assert_eq!(trade.trade_date, dates[73].to_string());
    assert_eq!(trade.security_id, "600008.SH");
    assert_eq!(trade.price.parse::<Decimal>().unwrap(), Decimal::from(805));
    let logs = fs::read_to_string(manager.backtest_task_log_path(first)).unwrap();
    assert!(logs.contains("透明编译"), "{logs}");
    assert_eq!(
        manager
            .backtest_store()
            .get_strategy_detail("momentum")
            .unwrap()
            .latest_build
            .unwrap()
            .build_seq,
        1
    );
    assert!(logs.contains("remote strategy init"), "{logs}");
    assert_eq!(logs.matches("等待算力节点").count(), 1);
    worker.kill().await.unwrap();
    let slow = submit(&router, &tasks, body("slow")).await;
    wait_task(&manager, slow, true).await;
    let queued = submit(&router, &tasks, body("pending")).await;
    wait_task(&manager, queued, true).await;
    let list = get(&router, &tasks).await;

    assert_eq!(task(&list, second)["request"]["params"]["top_k"], "2");

    assert_eq!(task(&list, failed)["status"], "failed");
    assert_eq!(task(&list, slow)["status"], "running");
    assert_eq!(task(&list, queued)["status"], "running");
    assert!(
        get(&router, &format!("{tasks}/{queued}/logs")).await["file_size"]
            .as_u64()
            .unwrap()
            > 0
    );
    let logs = get(&router, &format!("{tasks}/{failed}/logs")).await;
    assert!(
        logs["content"]
            .as_str()
            .unwrap()
            .contains("参数 top_k 超出范围"),
        "{logs}"
    );
    assert_eq!(
        get(&router, &format!("{tasks}/{first}/logs")).await["eof"],
        true
    );
    assert_eq!(
        get(&router, "/api/tasks?kind=backtest&status=running").await["total"],
        2
    );
    let detail = get(&router, &study).await;
    assert!(
        detail["advance_warnings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w["code"] == "active_backtest_tasks")
    );
    assert_eq!(get(&router, &runs).await["total"], 2);
    let run = get(&router, &format!("{runs}/{a}")).await;
    let run_days = run["equity_curve"].as_array().unwrap().len() as i64;
    assert!(run_days > 0);
    let first_task_view = get(&router, &format!("/api/tasks/{first}")).await;
    assert_eq!(first_task_view["status"], "completed");
    assert_eq!(first_task_view["stage"], "保存报告");
    assert_eq!(first_task_view["progress"]["done"], run_days);
    assert_eq!(first_task_view["progress"]["total"], run_days);
    assert_eq!(first_task_view["progress"]["unit"], "交易日");
    let first_events = get(&router, &format!("/api/tasks/{first}/events")).await;
    let mut stages: Vec<_> = first_events["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["event_kind"] == "stage")
        .filter_map(|e| e["stage"].as_str())
        .collect();
    stages.reverse();
    assert_eq!(
        stages,
        vec![
            "准备数据",
            "因子信号生成",
            "行情数据装载",
            "策略回测循环",
            "保存报告",
        ]
    );
    assert_eq!(run["frozen_source_code"], source);
    let trades = get(&router, &format!("{runs}/{a}/trades?limit=1")).await;
    assert_eq!(trades["total"], run["trade_count"]);
    assert_eq!(trades["items"].as_array().unwrap().len(), 1);
    let comparison = get(&router, &format!("{runs}/compare?ids={b},{a}")).await;
    assert_eq!(comparison[0]["summary"]["id"], b);
    assert_eq!(comparison[1]["summary"]["id"], a);
    api(
        &router,
        Method::DELETE,
        &format!("/api/strategies/{strategy}"),
        None,
        StatusCode::CONFLICT,
    )
    .await;
    for suffix in [
        format!("backtests/{a}"),
        format!("backtests/{a}/trades"),
        format!("backtest-tasks/{slow}/logs"),
    ] {
        let error = api(
            &router,
            Method::GET,
            &format!("/api/studies/{other}/{suffix}"),
            None,
            StatusCode::NOT_FOUND,
        )
        .await;
        assert_eq!(error["error"]["code"], "not_found");
    }
    api(
        &router,
        Method::POST,
        &format!("/api/studies/{other}/backtest-tasks/{slow}/cancel"),
        None,
        StatusCode::NOT_FOUND,
    )
    .await;
    let advanced = api(
        &router,
        Method::POST,
        &format!("{study}/advance"),
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(advanced["study"]["current_segment_seq"], 2);

    let list = timeout(Duration::from_secs(5), async {
        loop {
            let list = get(&router, &tasks).await;
            if task(&list, slow)["status"] == "cancelled"
                && task(&list, queued)["status"] == "cancelled"
            {
                break list;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(task(&list, slow)["status"], "cancelled");
    assert_eq!(task(&list, queued)["status"], "cancelled");
    assert!(
        fs::read_to_string(manager.backtest_task_log_path(queued))
            .unwrap()
            .contains("回测任务已取消")
    );
    api(
        &router,
        Method::DELETE,
        &format!("{runs}/{a}"),
        None,
        StatusCode::CONFLICT,
    )
    .await;

    // Free-form backtest submission is frozen once advanced into holdout_audit.
    api(
        &router,
        Method::POST,
        &tasks,
        Some(body("holdout_free_blocked")),
        StatusCode::CONFLICT,
    )
    .await;
    // Before any holdout replay runs, study detail warns `no_holdout_backtests`.
    let pre_holdout_detail = get(&router, &study).await;
    assert!(
        pre_holdout_detail["complete_warnings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w["code"] == "no_holdout_backtests"),
        "expected no_holdout_backtests complete warning: {pre_holdout_detail}"
    );
    // Candidate picker lists upstream Segment 1 runs `a` and `b`.
    let holdout_cands = get(&router, &format!("{study}/holdout-backtest-candidates")).await;
    assert_eq!(holdout_cands["total"], 2);
    let holdout_replays = format!("{study}/holdout-backtests");
    // Unknown extra tuning fields are rejected on zero-tuning replay endpoint.
    api(
        &router,
        Method::POST,
        &holdout_replays,
        Some(json!({"source_run_ids": [a], "slippage_bps": "0"})),
        StatusCode::UNPROCESSABLE_ENTITY,
    )
    .await;
    let replay_resp = api(
        &router,
        Method::POST,
        &holdout_replays,
        Some(json!({"source_run_ids": [a]})),
        StatusCode::ACCEPTED,
    )
    .await;
    let third = replay_resp["tasks"][0]["id"].as_i64().unwrap();
    assert_eq!(replay_resp["tasks"][0]["source_run_id"], a);
    wait_task(&manager, third, true).await;
    let mut worker = remote(&manager, &worker_bin);
    wait_task(&manager, third, false).await;
    worker.kill().await.unwrap();

    // Duplicate replay of already-completed `a` is rejected with 409 Conflict.
    api(
        &router,
        Method::POST,
        &holdout_replays,
        Some(json!({"source_run_ids": [a]})),
        StatusCode::CONFLICT,
    )
    .await;

    let slow_resp = api(
        &router,
        Method::POST,
        &holdout_replays,
        Some(json!({"source_run_ids": [b]})),
        StatusCode::ACCEPTED,
    )
    .await;
    let slow = slow_resp["tasks"][0]["id"].as_i64().unwrap();
    wait_task(&manager, slow, true).await;
    let cancelled = api(
        &router,
        Method::POST,
        &format!("{tasks}/{slow}/cancel"),
        None,
        StatusCode::OK,
    )
    .await;
    assert!(
        matches!(cancelled["status"].as_str(), Some("running" | "cancelled")),
        "unexpected backtest cancel status: {cancelled}"
    );
    wait_task(&manager, slow, false).await;
    assert_eq!(
        get(&router, &format!("{tasks}/{slow}")).await["status"],
        "cancelled"
    );

    assert!(
        get(&router, &format!("{tasks}/{slow}/logs")).await["content"]
            .as_str()
            .unwrap()
            .contains("回测任务已取消")
    );
    let c = completed(&get(&router, &tasks).await, third);
    let paired_list = get(&router, &holdout_replays).await;
    assert_eq!(paired_list["total"], 1);
    assert_eq!(paired_list["items"][0]["holdout"]["id"], c);
    assert_eq!(paired_list["items"][0]["upstream"]["id"], a);
    let paired_detail = get(&router, &format!("{holdout_replays}/{c}")).await;
    assert_eq!(paired_detail["holdout"]["summary"]["source_run_id"], a);
    assert_eq!(
        paired_detail["holdout"]["summary"]["config"]["slippage_bps"],
        "15"
    );
    assert_eq!(paired_detail["upstream"]["summary"]["id"], a);

    assert_eq!(
        get(&router, &format!("{runs}?segment_seq=1")).await["total"],
        2
    );
    assert_eq!(
        get(&router, &format!("{runs}?segment_seq=2")).await["total"],
        1
    );
    for route in [&tasks, &runs] {
        let error = api(
            &router,
            Method::GET,
            &format!("{route}?segment_seq=99"),
            None,
            StatusCode::BAD_REQUEST,
        )
        .await;
        assert_eq!(error["error"]["message"], "segment is not unlocked");
    }
    // Deleting a completed holdout audit run is forbidden to prevent selective survivor cherry-picking.
    api(
        &router,
        Method::DELETE,
        &format!("{runs}/{c}"),
        None,
        StatusCode::CONFLICT,
    )
    .await;

    // Cancelled replay `b` can be re-submitted cleanly; verify scheduler stop & void cancellation.
    let slow = api(
        &router,
        Method::POST,
        &holdout_replays,
        Some(json!({"source_run_ids": [b]})),
        StatusCode::ACCEPTED,
    )
    .await["tasks"][0]["id"]
        .as_i64()
        .unwrap();
    wait_task(&manager, slow, true).await;
    stop.send_replace(true);

    timeout(Duration::from_secs(5), scheduler)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let list = get(&router, &tasks).await;
    assert_eq!(task(&list, slow)["status"], "running");
    assert!(task(&list, slow)["run_id"].is_null());

    // Cancel `slow` first so we can also verify voiding an active replay on a fresh scheduler.
    api(
        &router,
        Method::POST,
        &format!("{tasks}/{slow}/cancel"),
        None,
        StatusCode::OK,
    )
    .await;

    let (stop, shutdown) = tokio::sync::watch::channel(false);
    let scheduler = tokio::spawn({
        let manager = manager.clone();
        async move { manager.run_scheduler(shutdown).await }
    });
    wait_task(&manager, slow, false).await;
    let slow = api(
        &router,
        Method::POST,
        &holdout_replays,
        Some(json!({"source_run_ids": [b]})),
        StatusCode::ACCEPTED,
    )
    .await["tasks"][0]["id"]
        .as_i64()
        .unwrap();
    wait_task(&manager, slow, true).await;
    api(
        &router,
        Method::PUT,
        &study,
        Some(json!({"status":"voided"})),
        StatusCode::OK,
    )
    .await;

    timeout(Duration::from_secs(5), async {
        loop {
            if task(&get(&router, &tasks).await, slow)["status"] == "cancelled" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        task(&get(&router, &tasks).await, slow)["status"],
        "cancelled"
    );
    api(
        &router,
        Method::POST,
        &tasks,
        Some(body("blocked")),
        StatusCode::CONFLICT,
    )
    .await;
    let cli_adv_study = self::study(&router, "cli_adv", &dates).await;
    let cli_void_study = self::study(&router, "cli_void", &dates).await;
    let cli_store = FactorStore::open_pool_default(manager.layout().db_path()).unwrap();
    for sid in [cli_adv_study, cli_void_study] {
        cli_store
            .create_factor_in_study(
                sid,
                CreateFactorInput {
                    name: None,
                    expr_toml: "[steps]\noutput = 'close'",
                    description: None,
                    parents: &[],
                    source: FactorSource::Manual,
                    source_model: None,
                    is_composite: false,
                },
            )
            .unwrap();
    }
    let adv_tasks_url = format!("/api/studies/{cli_adv_study}/backtest-tasks");
    let void_tasks_url = format!("/api/studies/{cli_void_study}/backtest-tasks");
    let adv_bt = submit(&router, &adv_tasks_url, body("adv_inflight")).await;
    let void_bt = submit(&router, &void_tasks_url, body("void_inflight")).await;
    wait_task(&manager, adv_bt, true).await;
    wait_task(&manager, void_bt, true).await;

    cli_store.advance_study("cli_adv").unwrap();
    cli_store
        .update_study(
            "cli_void",
            qsuite_factor_store::UpdateStudyInput {
                status: Some(qsuite_factor_store::StudyStatus::Voided),
                ..Default::default()
            },
        )
        .unwrap();
    timeout(Duration::from_secs(5), async {
        loop {
            let a = get(&router, &format!("/api/tasks/{adv_bt}")).await;
            let b = get(&router, &format!("/api/tasks/{void_bt}")).await;
            if a["status"] == "cancelled" && b["status"] == "cancelled" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        get(&router, &format!("/api/tasks/{adv_bt}")).await["status"],
        "cancelled"
    );
    assert_eq!(
        get(&router, &format!("/api/tasks/{void_bt}")).await["status"],
        "cancelled"
    );

    let control_study = self::study(&router, "cli_control", &dates).await;
    cli_store
        .create_factor_in_study(
            control_study,
            CreateFactorInput {
                name: None,
                expr_toml: "[steps]\noutput = 'close'",
                description: None,
                parents: &[],
                source: FactorSource::Manual,
                source_model: None,
                is_composite: false,
            },
        )
        .unwrap();
    let control_tasks_url = format!("/api/studies/{control_study}/backtest-tasks");
    let control_bt = submit(&router, &control_tasks_url, body("control_ok")).await;
    let mut late_worker = remote(&manager, &worker_bin);
    wait_task(&manager, control_bt, false).await;
    late_worker.kill().await.unwrap();
    let _ = late_worker.wait().await;
    assert_eq!(
        get(&router, &format!("/api/tasks/{control_bt}")).await["status"],
        "completed"
    );
    assert_eq!(
        get(&router, &format!("/api/studies/{cli_adv_study}/backtests")).await["total"],
        0
    );
    assert_eq!(
        get(&router, &format!("/api/studies/{cli_void_study}/backtests")).await["total"],
        0
    );

    stop.send_replace(true);
    timeout(Duration::from_secs(5), scheduler)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn external_factor_workflow() {
    use sha2::{Digest, Sha256};
    let dir = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(dir.path().join("home"), PathSource::Cli);
    layout.ensure_dirs().unwrap();
    let dates = market_fixture(&layout, 10, false);
    let mut cfg = JobsConfig::new(layout);
    cfg.qworker_bin = build_bin("qworker");
    let manager = JobManager::new(cfg).unwrap();
    let router = build_router(manager.clone(), dir.path().join("web"));
    let caps = get(&router, "/api/capabilities").await;
    assert_eq!(caps["build_id"], qsuite_worker_proto::QSUITE_BUILD_ID);
    assert_eq!(
        caps["protocol_version"],
        qsuite_worker_proto::PROTOCOL_VERSION
    );
    assert_eq!(caps["auth"]["role"], "admin");
    assert_eq!(caps["data_store"]["available"], true);
    assert!(
        !caps["factor_dsl"]["operators"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert!(
        !caps["strategy_sdk"]["templates"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    let sdk = get(&router, "/api/strategy-sdk").await;
    assert_eq!(
        sdk["sdk_fingerprint"],
        caps["strategy_sdk"]["sdk_fingerprint"]
    );
    let files = sdk["files"].as_array().unwrap();
    assert_eq!(
        files.len(),
        qsuite_strategy_compiler::embedded_sdk_files().len()
    );
    for f in files {
        assert_eq!(
            f["sha256"],
            format!(
                "{:x}",
                Sha256::digest(f["content"].as_str().unwrap().as_bytes())
            )
        );
    }
    let id = study(&router, "signals", &dates).await;
    let toml = "[params]\nwin = 2\n[steps]\noutput = 'ts_ret(close, win)'";
    let checked = api(
        &router,
        Method::POST,
        "/api/factors/check",
        Some(json!({"toml":toml,"params":{"win":"3"}})),
        StatusCode::OK,
    )
    .await;
    assert_eq!(checked["steps"][0]["shape"], "Panel");
    let invalid = api(
        &router,
        Method::POST,
        "/api/factors/check",
        Some(json!({"toml":"[steps]\noutput = 'close + volume'"})),
        StatusCode::UNPROCESSABLE_ENTITY,
    )
    .await;
    assert_eq!(invalid["error"]["code"], "invalid_factor");
    let body = json!({"study":"signals","name":"momentum","toml":toml});
    let factor = api(
        &router,
        Method::POST,
        "/api/factors",
        Some(body.clone()),
        StatusCode::CREATED,
    )
    .await;
    assert_eq!(factor["expr_hash"], checked["expr_hash"]);
    api(
        &router,
        Method::POST,
        "/api/factors",
        Some(body),
        StatusCode::CONFLICT,
    )
    .await;
    let path = format!("/api/studies/{id}/factor-evals");
    api(
        &router,
        Method::POST,
        &path,
        Some(json!({"factor":"momentum","segment_seq":2})),
        StatusCode::CONFLICT,
    )
    .await;
    api(
        &router,
        Method::POST,
        &path,
        Some(json!({"factor":"missing"})),
        StatusCode::NOT_FOUND,
    )
    .await;
    let (stop, shutdown) = tokio::sync::watch::channel(false);
    let scheduler = tokio::spawn({
        let m = manager.clone();
        async move { m.run_scheduler(shutdown).await }
    });
    let input = json!({
        "factor": "momentum", "params": {"win": "3"},
        "include_series": true, "overrides": {"decay": 1}
    });
    let job = api(
        &router,
        Method::POST,
        &path,
        Some(input),
        StatusCode::ACCEPTED,
    )
    .await;
    assert_eq!(job["status"], "queued");
    let url = format!("{path}/{}", job["eval_id"].as_str().unwrap());
    let result = timeout(Duration::from_secs(30), async {
        loop {
            let result = get(&router, &url).await;
            if result["finished_at"].is_string() {
                break result;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(result["status"], "succeeded", "{result}");
    assert!(!result["report"]["daily"].as_array().unwrap().is_empty());
    assert!(!result["report"]["ic_series"].as_array().unwrap().is_empty());
    let detail = manager
        .factor_store()
        .get_factor_detail_in_study(Some(id), "momentum")
        .unwrap();
    assert_eq!(detail.evals.len(), 1);
    api(
        &router,
        Method::PUT,
        &format!("/api/factors/{}?study_id={id}", detail.factor.id),
        Some(json!({"status": "accepted"})),
        StatusCode::OK,
    )
    .await;

    api(
        &router,
        Method::POST,
        &format!("/api/studies/{id}/advance"),
        None,
        StatusCode::OK,
    )
    .await;
    for rejected in [
        json!({"factor": "momentum", "params": {"win": "2"}}),
        json!({"factor": "momentum", "overrides": {"decay": 4}}),
        json!({"factor": "momentum", "overrides": {"neutralize": "industry"}}),
        json!({"factor": "momentum", "overrides": {"exec_price": "vwap"}}),
        json!({"factor": "momentum", "overrides": {"min_list_days": 10}}),
    ] {
        api(
            &router,
            Method::POST,
            &path,
            Some(rejected),
            StatusCode::CONFLICT,
        )
        .await;
    }
    let batch_eval = api(
        &router,
        Method::POST,
        &format!("/api/studies/{id}/holdout-evals"),
        Some(json!({})),
        StatusCode::ACCEPTED,
    )
    .await;
    assert_eq!(batch_eval["enqueued_count"], 1, "{batch_eval}");
    let fe_tid = batch_eval["factor_eval_task_ids"][0].as_i64().unwrap();
    let holdout_url = format!("{path}/fe_{fe_tid}");
    let holdout_res = timeout(Duration::from_secs(30), async {
        loop {
            let r = get(&router, &holdout_url).await;
            if r["finished_at"].is_string() {
                break r;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(holdout_res["status"], "succeeded", "{holdout_res}");
    assert_eq!(
        holdout_res["report"]["param_overrides_json"],
        r#"{"win":3}"#
    );
    assert_eq!(holdout_res["report"]["config"]["decay"], 1);
    // Second batch call is idempotent (0 remaining pending signals).
    let batch_eval_2 = api(
        &router,
        Method::POST,
        &format!("/api/studies/{id}/holdout-evals"),
        Some(json!({"signal_role": "factors"})),
        StatusCode::ACCEPTED,
    )
    .await;
    assert_eq!(batch_eval_2["enqueued_count"], 0);
    let after = manager
        .factor_store()
        .get_factor_detail_in_study(Some(id), "momentum")
        .unwrap();
    assert_eq!(after.segment_history.len(), 2);

    stop.send_replace(true);
    scheduler.await.unwrap().unwrap();
}

#[tokio::test]
async fn backtest_progress_heartbeat_and_phased_timing_api() {
    let dir = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(dir.path().join("home"), PathSource::Cli);
    layout.ensure_dirs().unwrap();
    let dates = market_fixture(&layout, 10, false);
    let mut cfg = JobsConfig::new(layout);
    cfg.worker.local_enabled = false;
    cfg.worker_server = Some(qsuite_storage::config::WorkerServerConfig {
        bind: Some("127.0.0.1:0".parse().unwrap()),
        auth_token: Some("secret".into()),
        heartbeat_interval_secs: 1,
        heartbeat_timeout_secs: 8,
        ..Default::default()
    });
    let worker_bin = build_bin("qworker");
    cfg.qworker_bin = worker_bin.clone();
    let manager = JobManager::new(cfg).unwrap();
    let (stop, shutdown) = tokio::sync::watch::channel(false);
    let scheduler = tokio::spawn({
        let manager = manager.clone();
        async move { manager.run_scheduler(shutdown).await }
    });
    let router = build_router(manager.clone(), dir.path().join("web"));
    let (strategy, _build, _source) = compile(&router).await;
    let study_id = study(&router, "telemetry", &dates).await;
    let factor = FactorStore::open_pool_default(manager.layout().db_path())
        .unwrap()
        .create_factor_in_study(
            study_id,
            CreateFactorInput {
                name: Some("price"),
                expr_toml: "[steps]\noutput = 'close'",
                description: None,
                parents: &[],
                source: FactorSource::Manual,
                source_model: None,
                is_composite: false,
            },
        )
        .unwrap();
    let study_path = format!("/api/studies/{study_id}");
    let tasks = format!("{study_path}/backtest-tasks");
    let binding = json!({"slot":"signal","factor_id":factor.id});
    let mut worker = remote(&manager, &worker_bin);

    let first = submit(
        &router,
        &tasks,
        json!({"name":"cold","strategy_id":strategy,"factor_bindings":[binding]}),
    )
    .await;
    wait_task(&manager, first, false).await;
    let second = submit(
        &router,
        &tasks,
        json!({"name":"warm","strategy_id":strategy,"factor_bindings":[binding]}),
    )
    .await;
    wait_task(&manager, second, false).await;

    let list = get(&router, &tasks).await;
    let run1 = completed(&list, first);
    let run2 = completed(&list, second);

    let events = get(&router, &format!("/api/tasks/{first}/events")).await;
    let mut stages: Vec<&str> = events["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["event_kind"] == "stage")
        .filter_map(|e| e["stage"].as_str())
        .collect();
    stages.reverse();
    assert_eq!(
        stages,
        vec![
            "准备数据",
            "因子信号生成",
            "行情数据装载",
            "策略回测循环",
            "保存报告",
        ]
    );

    let task1 = get(&router, &format!("/api/tasks/{first}")).await;
    assert_eq!(task1["stage"], "保存报告");
    assert_eq!(task1["progress"]["unit"], "交易日");
    assert_eq!(task1["progress"]["done"], 21);
    assert_eq!(task1["progress"]["total"], 21);
    let d1 = &task1["stage_durations"];
    let sum1 = d1["factor_signal_ms"].as_u64().unwrap()
        + d1["market_load_ms"].as_u64().unwrap()
        + d1["engine_exec_ms"].as_u64().unwrap();
    assert!(d1["worker_total_ms"].as_u64().unwrap() >= sum1, "{d1}");
    assert_eq!(task1["biz_counters"]["mounted_factor_count"], 1);
    assert_eq!(task1["biz_counters"]["market_cache_status"], "miss");

    let task2 = get(&router, &format!("/api/tasks/{second}")).await;
    assert_eq!(task2["biz_counters"]["factor_cache_hits"], 1);
    assert_eq!(task2["biz_counters"]["market_cache_status"], "hit");

    let detail1 = get(&router, &format!("{study_path}/backtests/{run1}")).await;
    let bt_task1 = get(&router, &format!("{tasks}/{first}")).await;
    let timing1 = &detail1["summary"]["timing"];
    assert_eq!(timing1, &bt_task1["timing"]);
    assert_eq!(timing1["factor_details"].as_array().unwrap().len(), 1);
    assert_eq!(timing1["worker_total_ms"], d1["worker_total_ms"]);
    assert_eq!(bt_task1["stage"], "保存报告");
    assert_eq!(bt_task1["progress_done"], 21);
    assert_eq!(bt_task1["progress_total"], 21);

    let detail2 = get(&router, &format!("{study_path}/backtests/{run2}")).await;
    assert_eq!(detail2["summary"]["timing"]["market_cache_status"], "hit");
    assert_eq!(detail2["summary"]["timing"]["factor_cache_hits"], 1);

    // #73: Run <-> task lineage, --run-id logs endpoint, and task summary contract
    assert_eq!(detail1["task_id"], first);
    assert_eq!(detail1["summary"]["task_id"], first);
    assert_eq!(detail2["task_id"], second);
    let runs_page = get(&router, &format!("{study_path}/backtests")).await;
    let run1_item = runs_page["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["id"] == run1)
        .unwrap();
    assert_eq!(run1_item["task_id"], first);

    let logs_by_task = get(&router, &format!("{tasks}/{first}/logs")).await;
    let logs_by_run = get(&router, &format!("{study_path}/backtests/{run1}/logs")).await;
    assert_eq!(logs_by_run, logs_by_task);
    let _ = api(
        &router,
        Method::GET,
        &format!("{study_path}/backtests/999999/logs"),
        None,
        StatusCode::NOT_FOUND,
    )
    .await;

    // Legacy list without view/status remains a raw array.
    assert!(list.is_array());
    let summary_resp = get(
        &router,
        &format!("{tasks}?view=summary&status=completed&limit=50"),
    )
    .await;
    let summary_items = summary_resp["items"].as_array().unwrap();
    assert_eq!(summary_items.len(), 2);
    assert!(summary_items[0].get("request").is_none());
    assert_eq!(summary_items[0]["task_id"], second);
    assert_eq!(summary_items[0]["run_id"], run2);

    for bad in [
        format!("{tasks}?view=bogus"),
        format!("{tasks}?status=completed"),
        format!("{tasks}?view=summary&status=failed,"),
        format!("{tasks}?view=summary&status=unknown"),
    ] {
        let _ = api(&router, Method::GET, &bad, None, StatusCode::BAD_REQUEST).await;
    }

    // #76: /backtests/summaries ordering + validation, and sweep-pinned expected_segment_seq conflict
    let summaries = get(
        &router,
        &format!("{study_path}/backtests/summaries?ids={run2},{run1}"),
    )
    .await;
    let sum_arr = summaries.as_array().unwrap();
    assert_eq!(sum_arr.len(), 2);
    assert_eq!(sum_arr[0]["id"], run2);
    assert_eq!(sum_arr[1]["id"], run1);
    assert_eq!(sum_arr[0]["task_id"], second);
    assert_eq!(sum_arr[1]["task_id"], first);
    for bad_sum in [
        format!("{study_path}/backtests/summaries?ids="),
        format!("{study_path}/backtests/summaries?ids={run1},{run1}"),
        format!("{study_path}/backtests/summaries?ids=notanid"),
    ] {
        let _ = api(
            &router,
            Method::GET,
            &bad_sum,
            None,
            StatusCode::BAD_REQUEST,
        )
        .await;
    }
    let before_tasks = get(&router, &tasks).await.as_array().unwrap().len();
    // Missing strategy_build_id rejected for sweep-pinned submission
    let _ = api(
        &router,
        Method::POST,
        &tasks,
        Some(json!({
            "name": "sweep-no-build",
            "strategy": {"strategy_id": strategy, "expected_segment_seq": 1},
            "factor_bindings": [binding]
        })),
        StatusCode::BAD_REQUEST,
    )
    .await;
    // Segment mismatch rejected with 409 and inserts 0 rows
    let _ = api(
        &router,
        Method::POST,
        &tasks,
        Some(json!({
            "name": "sweep-stale-seg",
            "strategy": {"strategy_id": strategy, "expected_segment_seq": 99},
            "strategy_build_id": _build,
            "factor_bindings": [binding]
        })),
        StatusCode::CONFLICT,
    )
    .await;
    let after_tasks = get(&router, &tasks).await.as_array().unwrap().len();
    assert_eq!(after_tasks, before_tasks);

    // Live CLI `qsuite backtest compare` (N-way with --baseline and --sort) and `sweep --dry-run`
    let qsuite_bin = build_bin("qsuite");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn({
        let router = router.clone();
        async move { axum::serve(listener, router).await.unwrap() }
    });
    let url = format!("http://{addr}");
    let cmp_out = tokio::task::spawn_blocking({
        let bin = qsuite_bin.clone();
        let url = url.clone();
        move || {
            std::process::Command::new(bin)
                .args([
                    "--url",
                    &url,
                    "--study",
                    &study_id.to_string(),
                    "--json",
                    "backtest",
                    "compare",
                    &run1.to_string(),
                    &run2.to_string(),
                    "--baseline",
                    &run2.to_string(),
                    "--sort",
                    "sharpe",
                ])
                .output()
                .unwrap()
        }
    })
    .await
    .unwrap();
    assert!(
        cmp_out.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&cmp_out.stderr)
    );
    let cmp_json: Value = serde_json::from_slice(&cmp_out.stdout).unwrap();
    assert_eq!(cmp_json["baseline_id"], run2.to_string());
    assert_eq!(cmp_json["rows"].as_array().unwrap().len(), 2);

    let dry_out = tokio::task::spawn_blocking({
        let bin = qsuite_bin.clone();
        let url = url.clone();
        let fid = factor.id.to_string();
        let bid = _build.to_string();
        move || {
            std::process::Command::new(bin)
                .args([
                    "--url",
                    &url,
                    "--study",
                    &study_id.to_string(),
                    "--json",
                    "backtest",
                    "sweep",
                    "--strategy",
                    &strategy.to_string(),
                    "--build-id",
                    &bid,
                    "--factor",
                    &format!("signal={fid}"),
                    "--grid",
                    "x=1,2",
                    "--baseline",
                    &run1.to_string(),
                    "--dry-run",
                ])
                .output()
                .unwrap()
        }
    })
    .await
    .unwrap();
    assert!(
        dry_out.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&dry_out.stderr)
    );
    let dry_json: Value = serde_json::from_slice(&dry_out.stdout).unwrap();
    assert_eq!(dry_json["dry_run"], true);
    assert_eq!(dry_json["cases"].as_array().unwrap().len(), 2);
    assert_eq!(
        get(&router, &tasks).await.as_array().unwrap().len(),
        before_tasks
    );

    // Live CLI sweep executing 2 cases with --max-concurrency 2 and --baseline
    let sweep_out = tokio::task::spawn_blocking({
        let bin = qsuite_bin.clone();
        let url = url.clone();
        let fid = factor.id.to_string();
        let bid = _build.to_string();
        move || {
            std::process::Command::new(bin)
                .args([
                    "--url",
                    &url,
                    "--study",
                    &study_id.to_string(),
                    "--poll-ms",
                    "100",
                    "--json",
                    "backtest",
                    "sweep",
                    "--strategy",
                    &strategy.to_string(),
                    "--build-id",
                    &bid,
                    "--factor",
                    &format!("signal={fid}"),
                    "--name",
                    "plateau",
                    "--grid",
                    "top_k=1,2",
                    "--max-concurrency",
                    "2",
                    "--baseline",
                    &run1.to_string(),
                ])
                .output()
                .unwrap()
        }
    })
    .await
    .unwrap();
    assert!(
        sweep_out.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&sweep_out.stdout),
        String::from_utf8_lossy(&sweep_out.stderr)
    );
    let sweep_json: Value = serde_json::from_slice(&sweep_out.stdout).unwrap();
    assert_eq!(sweep_json["ok"], true);
    assert_eq!(sweep_json["cases"].as_array().unwrap().len(), 2);
    assert!(sweep_json["cases"][0]["run_id"].is_i64());
    assert!(sweep_json["cases"][1]["run_id"].is_i64());
    assert_eq!(sweep_json["comparison"]["baseline_id"], run1);
    assert_eq!(
        sweep_json["comparison"]["rows"].as_array().unwrap().len(),
        3
    );
    server.abort();

    let _ = worker.kill().await;
    let _ = worker.wait().await;
    stop.send_replace(true);
    scheduler.await.unwrap().unwrap();
}

#[tokio::test]
async fn factor_score_export_isolation_bit_exact_and_cli() {
    let dir = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(dir.path().join("home"), PathSource::Cli);
    layout.ensure_dirs().unwrap();
    let dates = market_fixture(&layout, 10, false);
    let mut cfg = JobsConfig::new(layout.clone());
    cfg.worker.local_enabled = false;
    cfg.worker_server = Some(qsuite_storage::config::WorkerServerConfig {
        bind: Some("127.0.0.1:0".parse().unwrap()),
        auth_token: Some("secret".into()),
        heartbeat_interval_secs: 1,
        heartbeat_timeout_secs: 8,
        ..Default::default()
    });
    let worker_bin = build_bin("qworker");
    let qsuite_bin = build_bin("qsuite");
    cfg.qworker_bin = worker_bin.clone();
    let manager = JobManager::new(cfg).unwrap();
    let (stop, shutdown) = tokio::sync::watch::channel(false);
    let scheduler = tokio::spawn({
        let manager = manager.clone();
        async move { manager.run_scheduler(shutdown).await }
    });
    let router = build_router(manager.clone(), dir.path().join("web"));
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while manager.cluster_status().worker_server_addr.is_none() {
        assert!(
            std::time::Instant::now() < deadline,
            "worker server failed to bind"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let mut worker = remote(&manager, &worker_bin);

    let seg1_end = dates[92].to_string();
    let seg2_start = dates[93].to_string();
    let seg2_end = dates[115].to_string();
    let study_id = study(&router, "export-study", &dates).await;
    let other_study_id = study(&router, "other-export-study", &dates).await;
    let fs = FactorStore::open_pool_default(manager.layout().db_path()).unwrap();
    let factor = fs
        .create_factor_in_study(
            study_id,
            CreateFactorInput {
                name: Some("close_score"),
                expr_toml: "[steps]\noutput = 'close'",
                description: None,
                parents: &[],
                source: FactorSource::Manual,
                source_model: None,
                is_composite: false,
            },
        )
        .unwrap();
    let other_factor = fs
        .create_factor_in_study(
            other_study_id,
            CreateFactorInput {
                name: Some("other_score"),
                expr_toml: "[steps]\noutput = 'open'",
                description: None,
                parents: &[],
                source: FactorSource::Manual,
                source_model: None,
                is_composite: false,
            },
        )
        .unwrap();

    // Cross-study factor rejected with 404
    let _ = api(
        &router,
        Method::POST,
        &format!("/api/studies/{study_id}/factor-score-exports"),
        Some(json!({
            "factor": other_factor.id.to_string(),
            "top_k": 5,
            "format": "parquet"
        })),
        StatusCode::NOT_FOUND,
    )
    .await;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn({
        let router = router.clone();
        async move { axum::serve(listener, router).await.unwrap() }
    });
    let url = format!("http://{addr}");
    let out_dir = dir.path().join("exports");

    // 1. Out-of-segment date range and unlocked segment rejected with NO output file
    let bad_path = out_dir.join("should_not_exist.parquet");
    let bad_out = tokio::task::spawn_blocking({
        let bin = qsuite_bin.clone();
        let url = url.clone();
        let fid = factor.id.to_string();
        let p = bad_path.clone();
        let s2a = seg2_start.clone();
        let s2b = seg2_end.clone();
        move || {
            std::process::Command::new(bin)
                .args([
                    "--url",
                    &url,
                    "--study",
                    &study_id.to_string(),
                    "factor",
                    "export-scores",
                    &fid,
                    "--start",
                    &s2a,
                    "--end",
                    &s2b,
                    "--top-k",
                    "5",
                    "--out",
                    p.to_str().unwrap(),
                ])
                .output()
                .unwrap()
        }
    })
    .await
    .unwrap();
    assert!(!bad_out.status.success());
    assert!(!bad_path.exists());

    let locked_out = tokio::task::spawn_blocking({
        let bin = qsuite_bin.clone();
        let url = url.clone();
        let fid = factor.id.to_string();
        let p = bad_path.clone();
        move || {
            std::process::Command::new(bin)
                .args([
                    "--url",
                    &url,
                    "--study",
                    &study_id.to_string(),
                    "factor",
                    "export-scores",
                    &fid,
                    "--segment",
                    "2",
                    "--top-k",
                    "5",
                    "--out",
                    p.to_str().unwrap(),
                ])
                .output()
                .unwrap()
        }
    })
    .await
    .unwrap();
    assert!(!locked_out.status.success());
    assert!(!bad_path.exists());

    // 2. Valid Parquet export via live CLI
    let pq_path = out_dir.join("scores.parquet");
    let pq_out = tokio::task::spawn_blocking({
        let bin = qsuite_bin.clone();
        let url = url.clone();
        let fid = factor.id.to_string();
        let p = pq_path.clone();
        move || {
            std::process::Command::new(bin)
                .args([
                    "--url",
                    &url,
                    "--study",
                    &study_id.to_string(),
                    "--poll-ms",
                    "100",
                    "--json",
                    "factor",
                    "export-scores",
                    &fid,
                    "--top-k",
                    "5",
                    "--bottom-k",
                    "2",
                    "--format",
                    "parquet",
                    "--out",
                    p.to_str().unwrap(),
                ])
                .output()
                .unwrap()
        }
    })
    .await
    .unwrap();
    assert!(
        pq_out.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&pq_out.stdout),
        String::from_utf8_lossy(&pq_out.stderr)
    );
    let pq_json: Value = serde_json::from_slice(&pq_out.stdout).unwrap();
    let export_id = pq_json["export_id"].as_str().unwrap().to_owned();
    let task_id = pq_json["task_id"].as_i64().unwrap();
    let pq_bytes = std::fs::read(&pq_path).unwrap();
    assert!(pq_bytes.starts_with(b"PAR1") && pq_bytes.ends_with(b"PAR1"));
    assert_eq!(
        pq_bytes.len() as u64,
        pq_json["total_bytes"].as_u64().unwrap()
    );

    // Score export must NOT leak into /factor-evals/{eval_id}
    let _ = api(
        &router,
        Method::GET,
        &format!("/api/studies/{study_id}/factor-evals/fe_{task_id}"),
        None,
        StatusCode::NOT_FOUND,
    )
    .await;

    // 3. Re-running to existing --out refuses overwrite
    let dup_out = tokio::task::spawn_blocking({
        let bin = qsuite_bin.clone();
        let url = url.clone();
        let fid = factor.id.to_string();
        let p = pq_path.clone();
        move || {
            std::process::Command::new(bin)
                .args([
                    "--url",
                    &url,
                    "--study",
                    &study_id.to_string(),
                    "factor",
                    "export-scores",
                    &fid,
                    "--top-k",
                    "5",
                    "--out",
                    p.to_str().unwrap(),
                ])
                .output()
                .unwrap()
        }
    })
    .await
    .unwrap();
    assert!(!dup_out.status.success());
    assert_eq!(std::fs::read(&pq_path).unwrap(), pq_bytes);

    // 4. Valid CSV sub-range export
    let _ = &seg1_end;
    let sub_start = dates[75].to_string();
    let sub_end = dates[80].to_string();
    let csv_path = out_dir.join("sub.csv");
    let csv_out = tokio::task::spawn_blocking({
        let bin = qsuite_bin.clone();
        let url = url.clone();
        let fid = factor.id.to_string();
        let p = csv_path.clone();
        let a = sub_start.clone();
        let b = sub_end.clone();
        move || {
            std::process::Command::new(bin)
                .args([
                    "--url",
                    &url,
                    "--study",
                    &study_id.to_string(),
                    "--poll-ms",
                    "100",
                    "--json",
                    "factor",
                    "export-scores",
                    &fid,
                    "--start",
                    &a,
                    "--end",
                    &b,
                    "--top-k",
                    "4",
                    "--bottom-k",
                    "2",
                    "--out",
                    p.to_str().unwrap(),
                ])
                .output()
                .unwrap()
        }
    })
    .await
    .unwrap();
    assert!(
        csv_out.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&csv_out.stdout),
        String::from_utf8_lossy(&csv_out.stderr)
    );
    let csv_text = std::fs::read_to_string(&csv_path).unwrap();
    let mut lines = csv_text.lines();
    assert_eq!(
        lines.next().unwrap(),
        "trade_date,security_id,score,rank,valid_count"
    );
    let mut seen_rows = 0usize;
    for line in lines {
        let cols: Vec<&str> = line.split(',').collect();
        assert_eq!(cols.len(), 5);
        assert!(cols[0] >= sub_start.as_str() && cols[0] <= sub_end.as_str());
        assert!(cols[2].parse::<f64>().unwrap().is_finite());
        let rank: u32 = cols[3].parse().unwrap();
        let valid: u32 = cols[4].parse().unwrap();
        assert!(rank >= 1 && rank <= valid);
        seen_rows += 1;
    }
    assert!(seen_rows > 0);

    // 5. Unexpired chunk hash is protected by active_blob_hashes_in; expired returns 410 and drops from GC pins
    let chunk_sha = {
        let conn = rusqlite::Connection::open(manager.layout().db_path()).unwrap();
        let live = qsuite_jobs::maintenance::active_blob_hashes_in(&conn).unwrap();
        let res_json: String = conn
            .query_row(
                "SELECT result_summary_json FROM factor_eval_tasks WHERE task_id = ?1",
                [task_id],
                |r| r.get(0),
            )
            .unwrap();
        let res: Value = serde_json::from_str(&res_json).unwrap();
        let sha = res["chunks"][0]["sha256"].as_str().unwrap().to_owned();
        assert!(live.contains(&sha), "unexpired export chunk must be pinned");
        let expired = json!({
            "format": res["format"],
            "row_count": res["row_count"],
            "day_count": res["day_count"],
            "total_bytes": res["total_bytes"],
            "file_sha256": res["file_sha256"],
            "chunks": res["chunks"],
            "expires_at": "2020-01-01T00:00:00Z"
        });
        conn.execute(
            "UPDATE factor_eval_tasks SET result_summary_json = ?1 WHERE task_id = ?2",
            rusqlite::params![expired.to_string(), task_id],
        )
        .unwrap();
        let after = qsuite_jobs::maintenance::active_blob_hashes_in(&conn).unwrap();
        assert!(
            !after.contains(&sha),
            "expired export chunk must be GC-eligible"
        );
        sha
    };
    let _ = chunk_sha;
    let _ = api(
        &router,
        Method::GET,
        &format!("/api/studies/{study_id}/factor-score-exports/{export_id}/chunks/0"),
        None,
        StatusCode::GONE,
    )
    .await;

    server.abort();
    let _ = worker.kill().await;
    let _ = worker.wait().await;
    stop.send_replace(true);
    scheduler.await.unwrap().unwrap();
}

#[tokio::test]
async fn declarative_factor_set_and_exact_corr_cli_end_to_end() {
    let dir = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(dir.path().join("home"), PathSource::Cli);
    layout.ensure_dirs().unwrap();
    let dates = market_fixture(&layout, 10, false);
    let mut cfg = JobsConfig::new(layout.clone());
    cfg.worker.local_enabled = false;
    cfg.worker_server = Some(qsuite_storage::config::WorkerServerConfig {
        bind: Some("127.0.0.1:0".parse().unwrap()),
        auth_token: Some("secret".into()),
        heartbeat_interval_secs: 1,
        heartbeat_timeout_secs: 8,
        ..Default::default()
    });
    let worker_bin = build_bin("qworker");
    let qsuite_bin = build_bin("qsuite");
    cfg.qworker_bin = worker_bin.clone();
    let manager = JobManager::new(cfg).unwrap();
    let (stop, shutdown) = tokio::sync::watch::channel(false);
    let scheduler = tokio::spawn({
        let manager = manager.clone();
        async move { manager.run_scheduler(shutdown).await }
    });
    let router = build_router(manager.clone(), dir.path().join("web"));
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while manager.cluster_status().worker_server_addr.is_none() {
        assert!(
            std::time::Instant::now() < deadline,
            "worker server failed to bind"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let mut worker = remote(&manager, &worker_bin);

    let study_id = study(&router, "corr-study", &dates).await;
    let other_study_id = study(&router, "other-corr-study", &dates).await;
    let fs = FactorStore::open_pool_default(manager.layout().db_path()).unwrap();
    let add_eval = |sid: i64, name: &str, expr: &str, margin: f64| {
        let f = fs
            .create_factor_in_study(
                sid,
                CreateFactorInput {
                    name: Some(name),
                    expr_toml: expr,
                    description: None,
                    parents: &[],
                    source: FactorSource::Manual,
                    source_model: None,
                    is_composite: false,
                },
            )
            .unwrap();
        let conn = rusqlite::Connection::open(manager.layout().db_path()).unwrap();
        let now = "2024-01-01T00:00:00Z";
        conn.execute(
            "UPDATE study_factors SET status = 'evaluated', updated_at = ?1 WHERE study_id = ?2 AND factor_id = ?3",
            rusqlite::params![now, sid, f.id],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO factor_evals(factor_id, eval_config_hash, data_latest_date, start_date, end_date, trading_days, universe, benchmark, min_list_days, neutralize, exec_price, truncation, decay, booksize, ic_horizon, param_overrides_json, ic_periods, ir, fitness, rank_ic_mean, rank_ic_ir, excess_pnl, total_excess_return, ann_excess_return, ann_raw_return, max_drawdown, max_dd_days, win_days_ratio, avg_long_count, avg_pool_count, limit_up_blocked_count, limit_up_blocked_ratio, limit_down_blocked_count, suspended_blocked_count, two_sided_turnover, margin_bps, detail_json, evaluated_at)
             VALUES (?1, ?2, ?4, ?3, ?4, 10, 'all-a', '000300.SH', 60, 'market', 'open', 0.08, 0, 1.0, 1, '{}', 10, 1.5, 1.2, 0.05, 0.4, 0.0, 0.0, 0.1, 0.1, 0.0, 0, 0.5, 5.0, 10.0, 0, 0.0, 0, 0, 0.2, ?5, '{}', ?6)",
            rusqlite::params![f.id, f.expr_hash, dates[0].to_string(), dates[20].to_string(), margin, now],
        )
        .unwrap();
        let eval_id = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO study_segment_evals(study_id, segment_seq, factor_id, eval_id) VALUES (?1, 1, ?2, ?3)",
            rusqlite::params![sid, f.id, eval_id],
        )
        .unwrap();
        f.id
    };

    let f_close = add_eval(study_id, "close_f", "[steps]\noutput = 'close'", 30.0);
    let f_neg = add_eval(study_id, "neg_close_f", "[steps]\noutput = '-close'", 20.0);
    let f_const = add_eval(
        study_id,
        "const_f",
        "[steps]\noutput = 'close / close'",
        10.0,
    );
    let f_open = add_eval(study_id, "open_f", "[steps]\noutput = 'open'", 5.0);
    let other_f = add_eval(other_study_id, "other_f", "[steps]\noutput = 'high'", 15.0);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn({
        let router = router.clone();
        async move { axum::serve(listener, router).await.unwrap() }
    });
    let url = format!("http://{addr}");

    let eval_count_before: i64 = rusqlite::Connection::open(manager.layout().db_path())
        .unwrap()
        .query_row("SELECT COUNT(*) FROM factor_evals", [], |r| r.get(0))
        .unwrap();

    // 1. Declarative exact orthogonal factor set via live CLI (--spec --wait)
    let run_cli = |args: Vec<String>| {
        let bin = qsuite_bin.clone();
        tokio::task::spawn_blocking(move || {
            std::process::Command::new(bin).args(args).output().unwrap()
        })
    };
    let created = run_cli(vec![
        "--url".into(),
        url.clone(),
        "--study".into(),
        study_id.to_string(),
        "--poll-ms".into(),
        "100".into(),
        "--json".into(),
        "factor-set".into(),
        "create".into(),
        "--name".into(),
        "orth-set".into(),
        "--spec".into(),
        r#"{"priority":"margin","max_abs_rank_corr":0.8,"max_factors":2}"#.into(),
        "--wait".into(),
    ])
    .await
    .unwrap();
    assert!(
        created.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&created.stdout),
        String::from_utf8_lossy(&created.stderr)
    );
    let created_json: Value = serde_json::from_slice(&created.stdout).unwrap();
    assert_eq!(created_json["status"], "ready");
    assert_eq!(created_json["segment_seq"], 1);
    assert_eq!(created_json["spec"]["exact_orthogonal"], true);
    assert_eq!(created_json["spec"]["sort_by"], "margin");
    let set_id = created_json["id"].as_i64().unwrap();
    let members: Vec<i64> = created_json["factor_ids"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_i64().unwrap())
        .collect();
    // close_f kept first; neg_close_f and open_f folded (|corr| > 0.8); const_f rejected (0 overlap, not folded)
    assert!(members.contains(&f_close));
    assert!(!members.contains(&f_neg));
    assert!(!members.contains(&f_const));
    assert!(!members.contains(&f_open));
    assert_eq!(created_json["folded_count"], 2);

    // 2. Matrix corr mode via live CLI (identical, negated, constant)
    let corr_out = run_cli(vec![
        "--url".into(),
        url.clone(),
        "--study".into(),
        study_id.to_string(),
        "--poll-ms".into(),
        "100".into(),
        "--json".into(),
        "factor".into(),
        "corr".into(),
        "--factors".into(),
        format!("{f_close},{f_neg},{f_const}"),
    ])
    .await
    .unwrap();
    assert!(
        corr_out.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&corr_out.stdout),
        String::from_utf8_lossy(&corr_out.stderr)
    );
    let corr_json: Value = serde_json::from_slice(&corr_out.stdout).unwrap();
    let task_id = corr_json["task_id"].as_i64().unwrap();
    let mat = corr_json["result"]["corr"].as_array().unwrap();
    assert!((mat[0][0].as_f64().unwrap() - 1.0).abs() < 1e-12);
    assert!((mat[0][1].as_f64().unwrap() + 1.0).abs() < 1e-12);
    assert!((mat[1][0].as_f64().unwrap() + 1.0).abs() < 1e-12);
    assert!(mat[0][2].is_null());
    assert!(mat[2][2].is_null());

    // Corr query must NOT leak into /factor-evals or write factor_evals table
    let _ = api(
        &router,
        Method::GET,
        &format!("/api/studies/{study_id}/factor-evals/fe_{task_id}"),
        None,
        StatusCode::NOT_FOUND,
    )
    .await;
    let eval_count_after: i64 = rusqlite::Connection::open(manager.layout().db_path())
        .unwrap()
        .query_row("SELECT COUNT(*) FROM factor_evals", [], |r| r.get(0))
        .unwrap();
    assert_eq!(eval_count_before, eval_count_after);

    // 3. Against-set nearest neighbor excludes self
    let nn_out = run_cli(vec![
        "--url".into(),
        url.clone(),
        "--study".into(),
        study_id.to_string(),
        "--poll-ms".into(),
        "100".into(),
        "--json".into(),
        "factor".into(),
        "corr".into(),
        "--factors".into(),
        format!("{f_close},{f_neg}"),
        "--against-set".into(),
        set_id.to_string(),
    ])
    .await
    .unwrap();
    assert!(
        nn_out.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&nn_out.stdout),
        String::from_utf8_lossy(&nn_out.stderr)
    );
    let nn_json: Value = serde_json::from_slice(&nn_out.stdout).unwrap();
    let neighbors = nn_json["result"]["neighbors"].as_array().unwrap();
    // f_close is in set_id -> must exclude itself!
    assert_ne!(neighbors[0]["nearest_factor_id"].as_i64(), Some(f_close));
    // f_neg has |corr| == 1.0 with f_close
    assert_eq!(neighbors[1]["nearest_factor_id"].as_i64(), Some(f_close));
    assert!((neighbors[1]["max_abs_corr"].as_f64().unwrap() - 1.0).abs() < 1e-12);

    // 4. Reject unlocked segment, cross-study factor, and 201 IDs
    let _ = api(
        &router,
        Method::POST,
        &format!("/api/studies/{study_id}/factor-corrs"),
        Some(json!({"factor_ids": [f_close], "segment_seq": 2})),
        StatusCode::CONFLICT,
    )
    .await;
    let _ = api(
        &router,
        Method::POST,
        &format!("/api/studies/{study_id}/factor-corrs"),
        Some(json!({"factor_ids": [other_f]})),
        StatusCode::NOT_FOUND,
    )
    .await;
    let too_many: Vec<i64> = (1..=201).collect();
    let _ = api(
        &router,
        Method::POST,
        &format!("/api/studies/{study_id}/factor-corrs"),
        Some(json!({"factor_ids": too_many})),
        StatusCode::BAD_REQUEST,
    )
    .await;
    let _ = f_open;

    server.abort();
    let _ = worker.kill().await;
    let _ = worker.wait().await;
    stop.send_replace(true);
    scheduler.await.unwrap().unwrap();
}

#[tokio::test]
async fn study_data_index_and_market_stats_firewall_cache_and_cli() {
    let dir = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(dir.path().join("home"), PathSource::Cli);
    layout.ensure_dirs().unwrap();
    let dates = market_fixture(&layout, 6, false);

    // Add H00300.CSI close-only index bars to the fixture DataStore.
    let store = qsuite_store::DataStore::new(layout.market_dir());
    let mut secs = store.read_security_info().unwrap();
    let csi_id: qsuite_core::SecurityId = "H00300.CSI".parse().unwrap();
    secs.push(
        qsuite_core::SecurityInfo::index(csi_id, "沪深300（全收益）", dates[0], None).unwrap(),
    );
    secs.sort_by_key(|s| s.security_id);
    store.publish_security_info(&secs).unwrap();
    let mut idx_bars = store.read_index_daily_bar().unwrap();
    for (i, &dt) in dates.iter().enumerate() {
        let p = qsuite_core::Decimal::from(5000 + i as i64);
        idx_bars.push(qsuite_core::IndexDailyBar {
            index_id: csi_id,
            trade_date: dt,
            pre_close: qsuite_core::Decimal::from(4999 + i as i64),
            open: p,
            high: p,
            low: p,
            close: p,
            volume: 1000,
            amount: qsuite_core::Decimal::from(100_000),
        });
    }
    idx_bars.sort_by_key(|b| (b.index_id, b.trade_date));
    store.publish_index_daily_bar(&idx_bars).unwrap();

    let mut cfg = JobsConfig::new(layout.clone());
    cfg.worker.local_enabled = false;
    cfg.worker_server = Some(qsuite_storage::config::WorkerServerConfig {
        bind: Some("127.0.0.1:0".parse().unwrap()),
        auth_token: Some("secret".into()),
        heartbeat_interval_secs: 1,
        heartbeat_timeout_secs: 8,
        ..Default::default()
    });
    let worker_bin = build_bin("qworker");
    let qsuite_bin = build_bin("qsuite");
    cfg.qworker_bin = worker_bin.clone();
    let manager = JobManager::new(cfg).unwrap();
    let (stop, shutdown) = tokio::sync::watch::channel(false);
    let scheduler = tokio::spawn({
        let manager = manager.clone();
        async move { manager.run_scheduler(shutdown).await }
    });
    let router = build_router(manager.clone(), dir.path().join("web"));
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while manager.cluster_status().worker_server_addr.is_none() {
        assert!(std::time::Instant::now() < deadline);
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    let mut worker = remote(&manager, &worker_bin);

    // Create a cn_a study whose Segment 1 starts at dates[20] and ends at dates[92].
    let created = api(
        &router,
        Method::POST,
        "/api/studies",
        Some(json!({
            "name": "data-study",
            "universe": "all-stock",
            "benchmark": "H00300.CSI",
            "segments": [
                {"seq": 1, "name": "seg1", "start_date": dates[20].to_string(), "end_date": dates[92].to_string(), "purpose": "research"},
                {"seq": 2, "name": "holdout", "start_date": dates[93].to_string(), "end_date": dates[115].to_string(), "purpose": "holdout"}
            ],
            "phases": [
                {"phase_kind": "factor_screening", "segment_seq": 1},
                {"phase_kind": "factor_combine", "segment_seq": 1},
                {"phase_kind": "strategy_backtest", "segment_seq": 1},
                {"phase_kind": "holdout_audit", "segment_seq": 2}
            ]
        })),
        StatusCode::CREATED,
    )
    .await;
    let study_id = created["id"].as_i64().unwrap();

    // Unknown symbol and holdout-only range rejected with 400 (JobsError::Invalid).
    let _ = api(
        &router,
        Method::GET,
        &format!(
            "/api/studies/{study_id}/data/index?symbols=000999.CSI&start={}",
            dates[0]
        ),
        None,
        StatusCode::BAD_REQUEST,
    )
    .await;
    let _ = api(
        &router,
        Method::GET,
        &format!(
            "/api/studies/{study_id}/data/index?symbols=H00300.CSI&start={}&end={}",
            dates[93], dates[115]
        ),
        None,
        StatusCode::BAD_REQUEST,
    )
    .await;

    // Crypto study rejected with 400 (JobsError::Invalid).
    let crypto_study = api(
        &router,
        Method::POST,
        "/api/studies",
        Some(json!({
            "market": "crypto",
            "name": "crypto-data-study",
            "universe": "BTCUSDT.BINANCE",
            "segments": [
                {"seq": 1, "name": "s1", "start_date": "2024-01-01", "end_date": "2024-06-30", "purpose": "research"}
            ],
            "phases": [
                {"phase_kind": "factor_screening", "segment_seq": 1},
                {"phase_kind": "strategy_backtest", "segment_seq": 1}
            ]
        })),
        StatusCode::CREATED,
    )
    .await;
    let crypto_id = crypto_study["id"].as_i64().unwrap();
    let _ = api(
        &router,
        Method::GET,
        &format!("/api/studies/{crypto_id}/data/index?symbols=H00300.CSI&start=2024-01-01"),
        None,
        StatusCode::BAD_REQUEST,
    )
    .await;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn({
        let router = router.clone();
        async move { axum::serve(listener, router).await.unwrap() }
    });
    let url = format!("http://{addr}");
    let out_dir = dir.path().join("data_exports");
    fs::create_dir_all(&out_dir).unwrap();

    // 1. CLI `data index`: start BEFORE Segment 1 allowed, end AFTER Segment 1 hard-truncated.
    let idx_csv = out_dir.join("csi.csv");
    let idx_out = tokio::task::spawn_blocking({
        let bin = qsuite_bin.clone();
        let url = url.clone();
        let p = idx_csv.clone();
        let start = dates[0].to_string();
        let end = dates[115].to_string();
        move || {
            std::process::Command::new(bin)
                .args([
                    "--url",
                    &url,
                    "--study",
                    &study_id.to_string(),
                    "data",
                    "index",
                    "--symbols",
                    "H00300.CSI",
                    "--start",
                    &start,
                    "--end",
                    &end,
                    "--out",
                    p.to_str().unwrap(),
                ])
                .output()
                .unwrap()
        }
    })
    .await
    .unwrap();
    assert!(
        idx_out.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&idx_out.stdout),
        String::from_utf8_lossy(&idx_out.stderr)
    );
    let idx_stderr = String::from_utf8_lossy(&idx_out.stderr);
    assert!(
        idx_stderr.contains("truncated by study firewall"),
        "{idx_stderr}"
    );
    let idx_meta: Value = serde_json::from_slice(&idx_out.stdout).unwrap();
    assert_eq!(idx_meta["truncated_by_firewall"], true);
    assert_eq!(idx_meta["effective_end"], dates[92].to_string());
    assert_eq!(idx_meta["row_count"], 93);
    let csv_body = fs::read_to_string(&idx_csv).unwrap();
    assert_eq!(csv_body.lines().count(), 94);
    assert!(!csv_body.contains(&dates[93].to_string()));

    // 2. CLI `data market-stats`: real qworker execution + firewall truncation + cache hit.
    let ms_pq = out_dir.join("market_stats.parquet");
    let ms_out = tokio::task::spawn_blocking({
        let bin = qsuite_bin.clone();
        let url = url.clone();
        let p = ms_pq.clone();
        let start = dates[5].to_string();
        let end = dates[115].to_string();
        move || {
            std::process::Command::new(bin)
                .args([
                    "--url",
                    &url,
                    "--study",
                    &study_id.to_string(),
                    "data",
                    "market-stats",
                    "--start",
                    &start,
                    "--end",
                    &end,
                    "--out",
                    p.to_str().unwrap(),
                ])
                .output()
                .unwrap()
        }
    })
    .await
    .unwrap();
    assert!(
        ms_out.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&ms_out.stdout),
        String::from_utf8_lossy(&ms_out.stderr)
    );
    let ms_meta: Value = serde_json::from_slice(&ms_out.stdout).unwrap();
    assert_eq!(ms_meta["truncated_by_firewall"], true);
    assert_eq!(ms_meta["effective_end"], dates[92].to_string());
    assert_eq!(ms_meta["cache_hit"], false);
    assert_eq!(ms_meta["row_count"], 88);
    assert!(ms_pq.is_file());

    // Second identical submit hits CAS cache immediately with 200 OK.
    let hit_body = api(
        &router,
        Method::POST,
        &format!("/api/studies/{study_id}/data/market-stats"),
        Some(json!({
            "start_date": dates[5].to_string(),
            "end_date": dates[115].to_string(),
            "format": "parquet"
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(hit_body["cache_hit"], true);
    assert_eq!(hit_body["status"], "succeeded");
    let hit_id = hit_body["job_id"].as_str().unwrap().to_owned();

    // Active blob hash retained for GC; expired export returns 410 Gone.
    let active_hashes =
        qsuite_jobs::maintenance::active_blob_hashes_in(&manager.db_pool().read()).unwrap();
    assert!(!active_hashes.is_empty());

    let hit_tid = hit_body["task_id"].as_i64().unwrap();
    manager
        .db_pool()
        .write_tx(|tx| {
            tx.execute(
                "UPDATE factor_eval_tasks
                 SET result_summary_json = json_set(result_summary_json, '$.expires_at', '2000-01-01T00:00:00Z')
                 WHERE task_id = ?1",
                [hit_tid],
            )?;
            Ok::<_, qsuite_jobs::JobsError>(())
        })
        .unwrap();
    let _ = api(
        &router,
        Method::GET,
        &format!("/api/studies/{study_id}/data/market-stats/{hit_id}/chunks/0"),
        None,
        StatusCode::GONE,
    )
    .await;

    // Additional coverage: Parquet index export, validation errors, get, cancel, not-ready/missing chunk.
    let pq_resp = router
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .method(Method::GET)
                .uri(format!(
                    "/api/studies/{study_id}/data/index?symbols=H00300.CSI&start={}&end={}&format=parquet",
                    dates[0], dates[5]
                ))
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(pq_resp.status(), StatusCode::OK);
    let pq_mime = pq_resp
        .headers()
        .get(axum::http::header::CONTENT_TYPE)
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned();
    assert!(pq_mime.starts_with("application/octet-stream"));
    let pq_bytes = axum::body::to_bytes(pq_resp.into_body(), usize::MAX)
        .await
        .unwrap();
    assert!(pq_bytes.starts_with(b"PAR1"));

    for bad_q in [
        "symbols=,&start=1990-12-19",
        "symbols=INVALID&start=1990-12-19",
        "symbols=H00300.CSI&start=1991-02-01&end=1991-01-01",
        "symbols=H00300.CSI&start=1990-12-22&end=1990-12-22",
    ] {
        let _ = api(
            &router,
            Method::GET,
            &format!("/api/studies/{study_id}/data/index?{bad_q}"),
            None,
            StatusCode::BAD_REQUEST,
        )
        .await;
    }

    let got_hit = get(
        &router,
        &format!("/api/studies/{study_id}/data/market-stats/{hit_id}"),
    )
    .await;
    assert_eq!(got_hit["job_id"], hit_id);

    let _ = api(
        &router,
        Method::GET,
        &format!("/api/studies/{study_id}/data/market-stats/bad_id"),
        None,
        StatusCode::NOT_FOUND,
    )
    .await;
    let _ = api(
        &router,
        Method::GET,
        &format!("/api/studies/{study_id}/data/market-stats/ms_999999"),
        None,
        StatusCode::NOT_FOUND,
    )
    .await;
    let _ = api(
        &router,
        Method::GET,
        &format!("/api/studies/{study_id}/data/market-stats/{hit_id}/chunks/99"),
        None,
        StatusCode::GONE,
    )
    .await;
    // Out-of-range chunk on the first (non-expired) export returns 404.
    let first_id = ms_meta["job_id"].as_str().unwrap();
    let _ = api(
        &router,
        Method::GET,
        &format!("/api/studies/{study_id}/data/market-stats/{first_id}/chunks/99"),
        None,
        StatusCode::NOT_FOUND,
    )
    .await;

    // Submit a new CSV market-stats job with auto-dispatch disabled, check 409 chunk & cancel.
    manager.disable_auto_dispatch();
    let queued = api(
        &router,
        Method::POST,
        &format!("/api/studies/{study_id}/data/market-stats"),
        Some(json!({
            "start_date": dates[5].to_string(),
            "end_date": dates[20].to_string(),
            "format": "csv"
        })),
        StatusCode::ACCEPTED,
    )
    .await;
    let qid = queued["job_id"].as_str().unwrap();
    let _ = api(
        &router,
        Method::GET,
        &format!("/api/studies/{study_id}/data/market-stats/{qid}/chunks/0"),
        None,
        StatusCode::CONFLICT,
    )
    .await;
    let cancelled = api(
        &router,
        Method::POST,
        &format!("/api/studies/{study_id}/data/market-stats/{qid}/cancel"),
        Some(json!({})),
        StatusCode::OK,
    )
    .await;
    assert!(
        matches!(
            cancelled["status"].as_str(),
            Some("cancelled" | "cancelling")
        ),
        "{cancelled}"
    );

    server.abort();
    let _ = worker.kill().await;
    let _ = worker.wait().await;
    stop.send_replace(true);
    scheduler.await.unwrap().unwrap();
}
