use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Method, Request, StatusCode, header},
};
use qsuite_core::{
    Board, CALENDAR_START_DATE, DailyBar, Decimal, IndexConstituent, IndexDailyBar, RiskStatus,
    SecurityInfo, TradeDate, TradeStatus, TradingCalendar,
};
use qsuite_factor_store::{CreateFactorInput, FactorSource, FactorStore};
use qsuite_jobs::{JobManager, JobsConfig};
use qsuite_storage::{PathSource, StorageLayout};
use qsuite_store::DataStore;
use qsuited::http::build_router;
use serde_json::{Value, json};
use std::{collections::BTreeMap, fs, path::PathBuf, process::Command, time::Duration};
use tokio::time::timeout;
use tower::ServiceExt as _;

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

fn market_fixture(layout: &StorageLayout) -> Vec<TradeDate> {
    let store = DataStore::new(layout.market_dir());
    let first = CALENDAR_START_DATE.days_since_epoch();
    let dates: Vec<_> = (0..120)
        .map(|row| TradeDate::from_days_since_epoch(first + row + (row + 2) / 5 * 2).unwrap())
        .collect();
    store
        .publish_trading_calendar(&TradingCalendar::new(dates.clone()).unwrap())
        .unwrap();

    let index = "000300.SH".parse().unwrap();
    let mut securities = vec![SecurityInfo::index(index, "Benchmark", dates[0], None).unwrap()];
    let mut bars = BTreeMap::<_, Vec<_>>::new();
    let mut constituents = Vec::new();
    for col in 0..10 {
        let id = format!("6000{col:02}.SH").parse().unwrap();
        let list_row = if col == 9 { 61 } else { 0 };
        constituents.push(IndexConstituent::new(index, id, dates[list_row], None).unwrap());
        securities
            .push(SecurityInfo::stock(id, Board::Main, "Stock", dates[list_row], None).unwrap());
        let price = |row| Decimal::from(100 + col * 6 + row as i32 * (col + 1));
        for (row, &date) in dates.iter().enumerate().skip(list_row) {
            let close = price(row);
            bars.entry(date.year()).or_default().push(DailyBar {
                security_id: id,
                trade_date: date,
                pre_close: price(row.saturating_sub(1)),
                open: close,
                high: close,
                low: close,
                close,
                volume: 10_000,
                amount: close * Decimal::from(10_000),
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
            });
        }
    }
    let index_bars: Vec<_> = dates
        .iter()
        .enumerate()
        .map(|(row, &date)| {
            let price = Decimal::from(1000 + row as i32);
            IndexDailyBar::new(index, date, price, price, price, price, price, 100, price).unwrap()
        })
        .collect();
    store.publish_security_info(&securities).unwrap();
    store
        .publish_index_tables(&index_bars, &constituents)
        .unwrap();
    store.publish_market_tables(&[], &bars, true).unwrap();
    dates
}

fn binary(name: &str) -> PathBuf {
    let output = Command::new(env!("CARGO"))
        .args(["build", "--offline", "-p", name, "--message-format=json"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .find_map(|line| {
            let msg: Value = serde_json::from_str(line).ok()?;
            if msg["target"]["name"] == name {
                return msg["executable"].as_str().map(PathBuf::from);
            }
            None
        })
        .expect("compiled executable")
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
    assert_eq!(templates.as_array().unwrap().len(), 3);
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
        Some(json!({"source_code":created["strategy"]["source_code"].as_str().unwrap().replace("self.top_k = params",r#"_ctx.log(LogLevel::Info, "remote strategy init"); self.top_k = params"#)})),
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
    let task = api(router, Method::POST, tasks, Some(body), StatusCode::CREATED).await;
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
    store.claim_next_queued_backtest_task().unwrap().unwrap();
    manager.db_pool().write_tx(|tx|{
        tx.execute("INSERT INTO task_checkpoints(task_id,commit_seq,schema_version,snapshot_ref,cursor_json,updated_at)
            VALUES(?1,1,1,'artifacts/strategies/old.so',json_object('build',?2,'segment',1,'request',json('{}')),'t')",rusqlite::params![first,build.id])?;
        Ok::<_,qsuite_jobs::JobsError>(())
    }).unwrap();
    drop(manager);
    let restarted = JobManager::new(cfg).unwrap();
    let (reference,source):(Option<String>,String)=restarted.db_pool().read().query_row(
        "SELECT snapshot_ref,json_extract(cursor_json,'$.source_sha256') FROM task_checkpoints WHERE task_id=?",[first],|r|Ok((r.get(0)?,r.get(1)?))).unwrap();
    assert!(reference.is_none());
    assert_eq!(source, build.source_sha256);
    let interrupted = store.get_backtest_task(first).unwrap();
    assert_eq!(interrupted.status, BacktestTaskStatus::Queued);
    assert!(interrupted.error_message.is_none());
    assert_eq!(
        store.get_backtest_task(second).unwrap().status,
        BacktestTaskStatus::Queued
    );
    store.claim_next_queued_backtest_task().unwrap().unwrap();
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
    let dates = market_fixture(&layout);
    let mut cfg = JobsConfig::new(layout);
    cfg.max_concurrent_jobs = 0;
    cfg.worker_server = Some(qsuite_storage::config::WorkerServerConfig {
        bind: Some("127.0.0.1:0".parse().unwrap()),
        auth_token: Some("secret".into()),
        heartbeat_interval_secs: 1,
        heartbeat_timeout_secs: 8,
    });
    cfg.qbacktest_bin = binary("qbacktest");
    let worker_bin = binary("qworker");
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
    let factor = FactorStore::open_cli_default(manager.layout().db_path())
        .create_factor_in_study(
            study_id,
            CreateFactorInput {
                name: Some("price"),
                expr_toml: "[steps]\noutput = 'close'",
                description: None,
                parents: &[],
                source: FactorSource::Manual,
                source_model: None,
            },
        )
        .unwrap();
    let study = format!("/api/studies/{study_id}");
    let tasks = format!("{study}/backtest-tasks");
    let runs = format!("{study}/backtests");
    let binding = json!({"slot":"signal","factor_id":factor.id});
    let body = |name: &str| json!({"name":name,"strategy_id":strategy,"factor_bindings":[binding]});
    for invalid in [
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
    let first = submit(&router, &tasks, body("baseline")).await;
    wait_task(&manager, first, true).await;
    assert!(manager.scheduler_demand().scalable_core_secs() > 0.);
    assert_eq!(manager.cluster_status().local_max_concurrent_jobs, 0);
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
    let cluster = manager.cluster_status();
    assert!(
        cluster.workers[0]
            .telemetry
            .warm_scopes
            .iter()
            .any(|scope| scope.starts_with("backtest:"))
    );
    let home = &manager.layout().home_dir;
    assert!(!manager.layout().local_worker_config_path().exists());
    let cache = home.join("remote");
    let manifest = DataStore::new(&cache).read_manifest().unwrap();
    assert!(
        cache
            .join(&manifest.tables.daily_bar.unwrap().partitions[0].path)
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
            .contains("调仓参数超出范围"),
        "{logs}"
    );
    assert_eq!(
        get(&router, &format!("{tasks}/{first}/logs")).await["eof"],
        true
    );
    assert_eq!(manager.status().unwrap().active_background_tasks, 2);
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
    let stages: Vec<_> = first_events["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["event_kind"] == "stage")
        .filter_map(|e| e["stage"].as_str())
        .collect();
    for expected in ["准备数据", "执行", "保存报告"] {
        assert!(
            stages.contains(&expected),
            "missing stage {expected} in {stages:?}"
        );
    }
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

    let list = get(&router, &tasks).await;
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
    let third = submit(&router, &tasks, body("holdout")).await;
    wait_task(&manager, third, true).await;
    let mut worker = remote(&manager, &worker_bin);
    wait_task(&manager, third, false).await;
    worker.kill().await.unwrap();
    let slow = submit(&router, &tasks, body("slow")).await;
    wait_task(&manager, slow, true).await;
    let cancelled = api(
        &router,
        Method::POST,
        &format!("{tasks}/{slow}/cancel"),
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(cancelled["status"], "cancelled");

    assert!(
        get(&router, &format!("{tasks}/{slow}/logs")).await["content"]
            .as_str()
            .unwrap()
            .contains("回测任务已取消")
    );
    let c = completed(&get(&router, &tasks).await, third);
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
    api(
        &router,
        Method::DELETE,
        &format!("{runs}/{c}"),
        None,
        StatusCode::OK,
    )
    .await;

    let slow = submit(&router, &tasks, body("slow")).await;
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

    let (stop, shutdown) = tokio::sync::watch::channel(false);
    let scheduler = tokio::spawn({
        let manager = manager.clone();
        async move { manager.run_scheduler(shutdown).await }
    });
    let slow = submit(&router, &tasks, body("slow")).await;
    wait_task(&manager, slow, true).await;
    api(
        &router,
        Method::PUT,
        &study,
        Some(json!({"status":"voided"})),
        StatusCode::OK,
    )
    .await;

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
    let cli_store = FactorStore::open_cli_default(manager.layout().db_path());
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
