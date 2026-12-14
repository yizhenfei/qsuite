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
use std::{
    collections::BTreeMap,
    fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};
use tokio::{
    io::AsyncReadExt,
    net::{TcpListener, TcpStream},
    time::timeout,
};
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

fn qbacktest() -> PathBuf {
    let output = Command::new(env!("CARGO"))
        .args([
            "build",
            "--offline",
            "-p",
            "qbacktest",
            "--message-format=json",
        ])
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
            if msg["target"]["name"] == "qbacktest" {
                return msg["executable"].as_str().map(PathBuf::from);
            }
            None
        })
        .expect("qbacktest executable")
}

fn test_binary(dir: &Path, port: u16) -> PathBuf {
    let path = dir.join("qbacktest");
    fs::write(
        &path,
        format!(
            r#"#!/usr/bin/env python3
import os, socket, sys, time
args = sys.argv[1:]
if '--name' in args:
    name = args[args.index('--name') + 1]
    if name == 'slow':
        sock = socket.create_connection(('127.0.0.1', {port}))
        time.sleep(60)
        sys.exit(1)
    if name == 'bad-json':
        print('invalid')
        sys.exit(0)
    if name == 'bad-exit':
        sys.exit('error: synthetic failure')
os.execv({real}, [{real}] + args)
"#,
            real = serde_json::to_string(&qbacktest()).unwrap()
        ),
    )
    .unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
    path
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
        None,
        StatusCode::OK,
    )
    .await;
    let build = &compiled["latest_build"];
    assert_eq!(build["build_seq"], 1, "{compiled}");
    let build_id = build["id"].as_i64().unwrap();
    let source = build["source_code"].clone();
    assert_eq!(source, created["strategy"]["source_code"]);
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

async fn started(listener: &TcpListener) -> TcpStream {
    timeout(Duration::from_secs(45), listener.accept())
        .await
        .unwrap()
        .unwrap()
        .0
}

async fn terminated(mut socket: TcpStream) {
    assert_eq!(
        timeout(Duration::from_secs(5), socket.read(&mut [0]))
            .await
            .unwrap()
            .unwrap(),
        0
    );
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
fn recovery_fails_interrupted_tasks_and_preserves_the_queue() {
    use qsuite_backtest_store::{BacktestTaskStatus, CreateStrategyInput, RecordBuildSuccessInput};
    let dir = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(dir.path().to_owned(), PathSource::Cli);
    layout.ensure_dirs().unwrap();
    let cfg = JobsConfig::new(layout);
    let manager = JobManager::new(cfg.clone()).unwrap();
    let store = manager.backtest_store().unwrap();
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
    drop(manager);
    let restarted = JobManager::new(cfg).unwrap();
    let interrupted = store.get_backtest_task(first).unwrap();
    assert_eq!(interrupted.status, BacktestTaskStatus::Failed);
    assert_eq!(
        interrupted.error_message.as_deref(),
        Some("服务重启，在途回测任务已中断")
    );
    assert_eq!(
        store.get_backtest_task(second).unwrap().status,
        BacktestTaskStatus::Queued
    );
    store.claim_next_queued_backtest_task().unwrap().unwrap();
    restarted.recover_running_jobs().unwrap();
    assert_eq!(
        store.get_backtest_task(second).unwrap().status,
        BacktestTaskStatus::Failed
    );
}

#[tokio::test]
async fn strategy_workbench() {
    let dir = tempfile::tempdir().unwrap();
    let layout = StorageLayout::new(dir.path().join("home"), PathSource::Cli);
    layout.ensure_dirs().unwrap();
    let dates = market_fixture(&layout);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut cfg = JobsConfig::new(layout);
    cfg.qbacktest_bin = test_binary(dir.path(), listener.local_addr().unwrap().port());
    let manager = JobManager::new(cfg).unwrap();
    let router = build_router(manager.clone(), dir.path().join("web"));
    let (strategy, build, source) = compile(&router).await;
    let study_id = study(&router, "primary", &dates).await;
    let other = study(&router, "other", &dates).await;
    let factor = FactorStore::new(manager.layout().db_path())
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
    let first = submit(&router, &tasks, body("baseline")).await;
    let second = submit(
        &router,
        &tasks,
        json!({
            "name":"variation","strategy":"momentum","strategy_build_id":build,
            "request":{"factor_bindings":[binding],"params":{"top_k":"2"}}
        }),
    )
    .await;
    let malformed = submit(&router, &tasks, body("bad-json")).await;
    let failed = submit(&router, &tasks, body("bad-exit")).await;
    let slow = submit(&router, &tasks, body("slow")).await;
    let process = started(&listener).await;
    let queued = submit(&router, &tasks, body("pending")).await;
    let list = get(&router, &tasks).await;
    let a = completed(&list, first);
    let b = completed(&list, second);
    assert_eq!(task(&list, second)["request"]["params"]["top_k"], "2");
    assert_eq!(task(&list, malformed)["status"], "failed");
    assert_eq!(task(&list, failed)["error_message"], "synthetic failure");
    assert_eq!(task(&list, slow)["status"], "running");
    assert_eq!(task(&list, queued)["status"], "queued");
    assert_eq!(
        get(&router, &format!("{tasks}/{queued}/logs")).await["file_size"],
        0
    );
    let logs = get(&router, &format!("{tasks}/{failed}/logs?offset=7&limit=9")).await;
    assert_eq!(logs["content"], "synthetic");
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
    assert!(!run["equity_curve"].as_array().unwrap().is_empty());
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
    terminated(process).await;
    let list = get(&router, &tasks).await;
    assert_eq!(task(&list, slow)["status"], "cancelled");
    assert_eq!(task(&list, queued)["status"], "cancelled");
    api(
        &router,
        Method::DELETE,
        &format!("{runs}/{a}"),
        None,
        StatusCode::CONFLICT,
    )
    .await;
    let third = submit(&router, &tasks, body("holdout")).await;
    let slow = submit(&router, &tasks, body("slow")).await;
    let process = started(&listener).await;
    let cancelled = api(
        &router,
        Method::POST,
        &format!("{tasks}/{slow}/cancel"),
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(cancelled["status"], "cancelled");
    terminated(process).await;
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
    let process = started(&listener).await;
    let (stop, shutdown) = tokio::sync::watch::channel(false);
    let scheduler = tokio::spawn({
        let manager = manager.clone();
        async move { manager.run_scheduler(shutdown).await }
    });
    stop.send_replace(true);
    terminated(process).await;
    timeout(Duration::from_secs(5), scheduler)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let list = get(&router, &tasks).await;
    assert_eq!(task(&list, slow)["status"], "failed");
    assert_eq!(
        task(&list, slow)["error_message"],
        "服务关闭，回测任务已中断"
    );

    let slow = submit(&router, &tasks, body("slow")).await;
    let process = started(&listener).await;
    api(
        &router,
        Method::PUT,
        &study,
        Some(json!({"status":"voided"})),
        StatusCode::OK,
    )
    .await;
    terminated(process).await;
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
}
