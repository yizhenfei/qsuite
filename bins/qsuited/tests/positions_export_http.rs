use axum::{body::Body, http::Request, middleware, response::Response};
use flate2::{Compression, write::GzEncoder};
use qsuite_backtest_store::{
    BacktestArchive, BacktestTaskRequest, CreateStrategyInput, RecordBuildSuccessInput,
};
use qsuite_backtest_types::{BacktestMetrics, BacktestRunInput};
use qsuite_core::{
    Board, CALENDAR_START_DATE, DailyBar, Decimal, RiskStatus, SecurityId, SecurityIndustry,
    SecurityInfo, TradeDate, TradeStatus, TradingCalendar,
};
use qsuite_factor_service::{
    CreateStudyInput, HoldoutCombinePolicy, PhaseKind, StudyPhaseBinding, StudySegmentInput,
};
use qsuite_jobs::{JobManager, JobsConfig};
use qsuite_storage::{
    PathSource, StorageLayout,
    blobs::put_blob,
    config::{ApiTokenConfig, ApiTokenRole, AuthConfig},
    tasks::TaskStore,
};
use qsuite_store::DataStore;
use qsuited::{auth::AuthService, http::build_router_with_auth};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs,
    io::Write,
    path::PathBuf,
    process::Command,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
fn build_bin(name: &str) -> PathBuf {
    let mut cmd = Command::new(env!("CARGO"));
    cmd.args(["build", "--offline", "-p", name, "--message-format=json"]);
    if !cfg!(debug_assertions) {
        cmd.arg("--release");
    }
    let output = cmd.output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .find_map(|line| {
            let msg: serde_json::Value = serde_json::from_str(line).ok()?;
            if msg["target"]["name"] == name {
                return msg["executable"].as_str().map(PathBuf::from);
            }
            None
        })
        .expect("compiled executable")
}

fn day(s: &str) -> TradeDate {
    s.parse().unwrap()
}

fn gz_blob(blobs_dir: &std::path::Path, text: &str) -> String {
    let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
    enc.write_all(text.as_bytes()).unwrap();
    put_blob(blobs_dir, &enc.finish().unwrap()).unwrap()
}

fn dummy_run(start: TradeDate, end: TradeDate, market: &str) -> BacktestRunInput {
    let initial_cash = Decimal::from(100_000);
    BacktestRunInput {
        market: market.into(),
        bar_interval: if market == "crypto" { "1h" } else { "1d" }.into(),
        quote_currency: if market == "crypto" { "USDT" } else { "CNY" }.into(),
        max_leverage: Decimal::ONE,
        total_funding_pnl: Decimal::ZERO,
        liquidation_count: 0,
        holdings_attribution: None,
        strategy_name: "demo".into(),
        strategy_version: "1".into(),
        strategy_description: String::new(),
        start_date: start,
        end_date: end,
        benchmark: None,
        initial_cash,
        config_json: serde_json::json!({}),
        params: BTreeMap::new(),
        data_latest_date: end,
        metrics: BacktestMetrics {
            trading_days: 2,
            start_date: start,
            end_date: end,
            initial_cash,
            final_equity: initial_cash,
            total_return: Some(0.0),
            cagr: None,
            benchmark_total_return: None,
            benchmark_annualized_return: None,
            excess_return: None,
            annualized_excess_return: None,
            volatility: None,
            sharpe: None,
            sortino: None,
            max_drawdown: 0.0,
            max_drawdown_peak_date: None,
            max_drawdown_trough_date: None,
            max_drawdown_recovery_date: None,
            max_drawdown_days: 0,
            calmar: None,
            information_ratio: None,
            daily_win_rate: None,
            total_fills: 0,
            closed_trades: 0,
            trade_win_rate: None,
            profit_loss_ratio: None,
            avg_daily_turnover: None,
            turnover: None,
            utilization: None,
            min_utilization: None,
            utilization_error: None,
            capacity_wan: None,
            cost_ratio: None,
            trades_per_year: None,
            total_commission: Decimal::ZERO,
            total_stamp_duty: Decimal::ZERO,
            total_transfer_fee: Decimal::ZERO,
            total_dividend_tax: Decimal::ZERO,
            total_slippage_cost: Decimal::ZERO,
            reject_stats: Default::default(),
            notices: Vec::new(),
            yearly: Vec::new(),
        },
        equity_curve: Vec::new(),
        trades: Vec::new(),
        timing: None,
    }
}

fn seed_run(
    manager: &JobManager,
    study_id: i64,
    strategy_name: &str,
    market: &str,
    archive: &BacktestArchive,
) -> i64 {
    let store = manager.backtest_store();
    let strategy = store
        .create_strategy(&CreateStrategyInput {
            name: strategy_name.into(),
            market: market.into(),
            source_code: "pub struct S;".into(),
            ..Default::default()
        })
        .unwrap()
        .strategy;
    store.mark_strategy_building(strategy.id).unwrap();
    let build = store
        .record_strategy_build_success(
            strategy.id,
            &RecordBuildSuccessInput {
                source_code: "pub struct S;".into(),
                source_sha256: "a".repeat(64),
                ..Default::default()
            },
        )
        .unwrap();
    let task = store
        .create_backtest_task(
            study_id,
            1,
            None,
            strategy.id,
            build.id,
            &BacktestTaskRequest::default(),
        )
        .unwrap();
    manager
        .db_pool()
        .write_tx(|tx| {
            let claimed = TaskStore::claim_next_task_in(tx, 32, "2026-01-01T00:00:00Z")?;
            assert_eq!(claimed.map(|t| t.task_id), Some(task.id));
            Ok::<_, qsuite_storage::StorageError>(())
        })
        .unwrap();
    store
        .complete_with_archive(
            task.id,
            "sha",
            dummy_run(day("2024-01-02"), day("2024-01-03"), market),
            Some(archive),
        )
        .unwrap()
        .run_id
        .unwrap()
}

fn make_auth(home_dir: &std::path::Path) -> AuthService {
    AuthService::from_config(
        AuthConfig {
            api_tokens: vec![ApiTokenConfig {
                name: "research-key".into(),
                role: ApiTokenRole::Research,
                enabled: true,
                token_hash: format!("sha256:{:x}", Sha256::digest("research-key")),
            }],
            ..Default::default()
        },
        home_dir,
    )
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cli_backtest_export_pins_industry_snapshot_errors_on_corrupt_and_handles_crypto_empty() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let layout = StorageLayout::new(root.join("home"), PathSource::Cli);
    layout.ensure_dirs().unwrap();

    let d0 = day("2024-01-02");
    let d1 = day("2024-01-03");
    let s1: SecurityId = "600000.SH".parse().unwrap();
    let store = DataStore::new(layout.market_dir());
    store
        .publish_trading_calendar(&TradingCalendar::new(vec![CALENDAR_START_DATE, d0, d1]).unwrap())
        .unwrap();
    store
        .publish_security_info(&[SecurityInfo::stock(s1, Board::Main, "S1", d0, None).unwrap()])
        .unwrap();
    store
        .publish_market_tables(
            &[],
            &BTreeMap::from([(
                2024,
                vec![
                    DailyBar {
                        security_id: s1,
                        trade_date: d0,
                        open: Decimal::from(10),
                        high: Decimal::from(10),
                        low: Decimal::from(10),
                        close: Decimal::from(10),
                        pre_close: Decimal::from(10),
                        volume: 1000,
                        amount: Decimal::from(10_000),
                        has_price_limit: false,
                        limit_up: Decimal::ZERO,
                        limit_down: Decimal::ZERO,
                        trade_status: TradeStatus::Trading,
                        risk_status: RiskStatus::Normal,
                    },
                    DailyBar {
                        security_id: s1,
                        trade_date: d1,
                        open: Decimal::from(10),
                        high: Decimal::from(10),
                        low: Decimal::from(10),
                        close: Decimal::from(10),
                        pre_close: Decimal::from(10),
                        volume: 1000,
                        amount: Decimal::from(10_000),
                        has_price_limit: false,
                        limit_up: Decimal::ZERO,
                        limit_down: Decimal::ZERO,
                        trade_status: TradeStatus::Trading,
                        risk_status: RiskStatus::Normal,
                    },
                ],
            )]),
            true,
        )
        .unwrap();
    // Publish Revision 1: 600000.SH -> 银行 (801780).
    store
        .publish_security_industry(&[SecurityIndustry {
            security_id: s1,
            in_date: d0,
            out_date: None,
            sector: "银行".into(),
            industry: "股份制银行".into(),
            subindustry: "股份制银行".into(),
        }])
        .unwrap();

    let manager = JobManager::new(JobsConfig::new(layout.clone())).unwrap();
    let cn_study = manager
        .factor_service()
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "cn_export",
            description: "CN Export",
            universe: "000300.SH",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "sector",
            exec_price: "open",
            segments: &[StudySegmentInput {
                name: "Train".into(),
                start_date: "2024-01-02".into(),
                end_date: Some("2024-01-03".into()),
            }],
            phases: &[StudyPhaseBinding {
                phase_kind: PhaseKind::StrategyBacktest,
                segment_seq: 1,
            }],
            set_default: false,
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::default(),
        })
        .unwrap();
    let crypto_study = manager
        .factor_service()
        .create_study(CreateStudyInput {
            market: "crypto",
            bar_interval: "1h",
            fee_bps: 5.0,
            name: "crypto_export",
            description: "Crypto Export",
            universe: "BTCUSDT-PERP.BINANCE",
            benchmark: "BTCUSDT.BINANCE",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            segments: &[StudySegmentInput {
                name: "Train".into(),
                start_date: "2024-01-02".into(),
                end_date: Some("2024-01-03".into()),
            }],
            phases: &[StudyPhaseBinding {
                phase_kind: PhaseKind::StrategyBacktest,
                segment_seq: 1,
            }],
            set_default: false,
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::default(),
        })
        .unwrap();

    let blobs_dir = layout.blobs_dir();
    let cn_run = seed_run(
        &manager,
        cn_study.id,
        "cn_s",
        "cn_a",
        &BacktestArchive {
            positions: vec![
                gz_blob(
                    &blobs_dir,
                    "trade_date,security_id,qty,sellable_qty,avg_cost,close_price,market_value,weight\n2024-01-02,600000.SH,100,0,10,10,1000,0.5\n",
                ),
                gz_blob(&blobs_dir, "2024-01-03,600000.SH,100,100,10,10,1000,0.5\n"),
            ],
            logs: vec![gz_blob(&blobs_dir, "")],
        },
    );
    let crypto_run = seed_run(
        &manager,
        crypto_study.id,
        "crypto_s",
        "crypto",
        &BacktestArchive {
            positions: vec![gz_blob(&blobs_dir, "")],
            logs: vec![gz_blob(&blobs_dir, "")],
        },
    );

    // Middleware publishes Revision 2 (电子 / 801080) immediately after part 0 is served,
    // guaranteeing chunk 1 arrives after the industry revision flip.
    let switched = Arc::new(AtomicBool::new(false));
    let market_dir_for_mw: PathBuf = layout.market_dir();
    let switched_for_mw = Arc::clone(&switched);
    let auth = make_auth(&manager.layout().home_dir);
    let router = build_router_with_auth(manager.clone(), root.join("web"), auth).layer(
        middleware::from_fn(move |req: Request<Body>, next: middleware::Next| {
            let is_part0 = req.uri().path().ends_with("/export/positions/0");
            let switched = Arc::clone(&switched_for_mw);
            let market_dir = market_dir_for_mw.clone();
            async move {
                let resp: Response = next.run(req).await;
                if is_part0 && !switched.swap(true, Ordering::AcqRel) {
                    let st = DataStore::new(&market_dir);
                    st.publish_security_industry(&[SecurityIndustry {
                        security_id: s1,
                        in_date: d0,
                        out_date: None,
                        sector: "电子".into(),
                        industry: "半导体".into(),
                        subindustry: "半导体".into(),
                    }])
                    .unwrap();
                }
                resp
            }
        }),
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });

    let bin = build_bin("qsuite");
    let run_cli = |study: &str, run_id: i64, out_dir: &std::path::Path, base_url: &str| {
        Command::new(&bin)
            .env_remove("QSUITE_CLIENT_CONFIG")
            .env_remove("QSUITE_PROFILE")
            .env("QSUITE_URL", base_url)
            .env("QSUITE_TOKEN", "research-key")
            .env("QSUITE_STUDY", study)
            .args([
                "backtest",
                "export",
                &run_id.to_string(),
                "--out",
                out_dir.to_str().unwrap(),
                "--include-positions",
                "--json",
            ])
            .output()
            .unwrap()
    };

    // 1. Cross-chunk revision flip during CLI export: entire CSV must remain strictly on Revision 1.
    let out_pinned = root.join("out_pinned");
    let res = run_cli("cn_export", cn_run, &out_pinned, &url);
    assert!(
        res.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&res.stdout),
        String::from_utf8_lossy(&res.stderr)
    );
    assert!(
        switched.load(Ordering::Acquire),
        "revision flip must have triggered"
    );
    let csv = fs::read_to_string(out_pinned.join("positions.csv")).unwrap();
    assert_eq!(
        csv,
        concat!(
            "trade_date,security_id,qty,sellable_qty,avg_cost,close_price,market_value,weight,sector_code,sector_name\n",
            "2024-01-02,600000.SH,100,0,10,10,1000,0.5,801780,银行\n",
            "2024-01-03,600000.SH,100,100,10,10,1000,0.5,801780,银行\n",
        )
    );

    // 2. Crypto run exports cleanly as 0-byte positions.csv matching documented scope.
    let out_crypto = root.join("out_crypto");
    let res_crypto = run_cli("crypto_export", crypto_run, &out_crypto, &url);
    assert!(
        res_crypto.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&res_crypto.stdout),
        String::from_utf8_lossy(&res_crypto.stderr)
    );
    assert_eq!(fs::read(out_crypto.join("positions.csv")).unwrap(), b"");
    assert!(out_crypto.join("export.json").is_file());
    server.abort();

    // 3. Same-length tamper of registered security_industry.parquet on a WARM server ->
    //    CLI export MUST fail non-zero (evicting hot cache) and leave no degraded files behind.
    let latest_manifest = store.read_manifest().unwrap();
    let ind_path = layout
        .market_dir()
        .join(latest_manifest.tables.security_industry.unwrap().path);
    let orig_bytes = fs::read(&ind_path).unwrap();

    // Warm up the server on Revision 2 first.
    let warm_manager = JobManager::new(JobsConfig::new(layout.clone())).unwrap();
    let warm_auth = make_auth(&warm_manager.layout().home_dir);
    let warm_router = build_router_with_auth(warm_manager, root.join("web"), warm_auth);
    let warm_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let warm_url = format!("http://{}", warm_listener.local_addr().unwrap());
    let warm_server =
        tokio::spawn(async move { axum::serve(warm_listener, warm_router).await.unwrap() });
    let out_warm = root.join("out_warm");
    let res_warm = run_cli("cn_export", cn_run, &out_warm, &warm_url);
    assert!(
        res_warm.status.success(),
        "stdout={} stderr={}",
        String::from_utf8_lossy(&res_warm.stdout),
        String::from_utf8_lossy(&res_warm.stderr)
    );
    assert!(
        fs::read_to_string(out_warm.join("positions.csv"))
            .unwrap()
            .contains("801080,电子")
    );

    // Same-length bit flip while server hot cache is warm -> MUST fail closed.
    let mut tampered = orig_bytes.clone();
    tampered[0] ^= 0xFF;
    fs::write(&ind_path, &tampered).unwrap();
    let out_warm_tamper = root.join("out_warm_tamper");
    let res_warm_tamper = run_cli("cn_export", cn_run, &out_warm_tamper, &warm_url);
    assert!(
        !res_warm_tamper.status.success(),
        "expected warm-cache CLI failure on same-length tampered security_industry, got success"
    );
    assert!(!out_warm_tamper.join("positions.csv").exists());
    assert!(!out_warm_tamper.join("export.json").exists());
    warm_server.abort();

    // 4. Mixed-version rolling upgrade simulation: part 0 omits market_manifest (legacy dev, 8-col)
    //    while part 1 returns market_manifest: Some(...) (new candidate, 10-col) -> CLI MUST reject
    //    None -> Some drift and clean up staged files.
    fs::write(&ind_path, &orig_bytes).unwrap();
    let mix_manager = JobManager::new(JobsConfig::new(layout.clone())).unwrap();
    let mix_auth = make_auth(&mix_manager.layout().home_dir);
    let mix_router = build_router_with_auth(mix_manager, root.join("web"), mix_auth).layer(
        middleware::from_fn(move |req: Request<Body>, next: middleware::Next| {
            let is_part0 = req.uri().path().ends_with("/export/positions/0");
            async move {
                let resp: Response = next.run(req).await;
                if is_part0 {
                    let (parts, body) = resp.into_parts();
                    let raw = axum::body::to_bytes(body, 1024 * 1024).await.unwrap();
                    let mut val: serde_json::Value = serde_json::from_slice(&raw).unwrap();
                    if let Some(obj) = val.as_object_mut() {
                        obj.remove("market_manifest");
                    }
                    let encoded = serde_json::to_vec(&val).unwrap();
                    let mut out = Response::from_parts(parts, Body::from(encoded));
                    out.headers_mut().remove(axum::http::header::CONTENT_LENGTH);
                    return out;
                }
                resp
            }
        }),
    );
    let mix_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mix_url = format!("http://{}", mix_listener.local_addr().unwrap());
    let mix_server =
        tokio::spawn(async move { axum::serve(mix_listener, mix_router).await.unwrap() });
    let out_mixed = root.join("out_mixed");
    let res_mixed = run_cli("cn_export", cn_run, &out_mixed, &mix_url);
    assert!(
        !res_mixed.status.success(),
        "expected CLI failure on None -> Some market_manifest drift across parts"
    );
    let mixed_output = format!(
        "{}{}",
        String::from_utf8_lossy(&res_mixed.stdout),
        String::from_utf8_lossy(&res_mixed.stderr)
    );
    assert!(
        mixed_output.contains("inconsistent archive market snapshot"),
        "expected snapshot drift message, got: {mixed_output}"
    );
    assert!(!out_mixed.join("positions.csv").exists());
    assert!(!out_mixed.join("export.json").exists());
    mix_server.abort();

    // 5. Cold server with corrupt registered security_industry.parquet -> CLI export MUST fail
    //    non-zero and leave no degraded positions.csv or export.json behind.
    fs::write(&ind_path, b"corrupt-industry-bytes").unwrap();
    let cold_manager = JobManager::new(JobsConfig::new(layout)).unwrap();
    let cold_auth = make_auth(&cold_manager.layout().home_dir);
    let cold_router = build_router_with_auth(cold_manager, root.join("web"), cold_auth);
    let cold_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cold_url = format!("http://{}", cold_listener.local_addr().unwrap());
    let cold_server =
        tokio::spawn(async move { axum::serve(cold_listener, cold_router).await.unwrap() });

    let out_corrupt = root.join("out_corrupt");
    let res_corrupt = run_cli("cn_export", cn_run, &out_corrupt, &cold_url);
    assert!(
        !res_corrupt.status.success(),
        "expected CLI failure on corrupt registered security_industry, got success stdout={}",
        String::from_utf8_lossy(&res_corrupt.stdout)
    );
    assert!(!out_corrupt.join("positions.csv").exists());
    assert!(!out_corrupt.join("export.json").exists());
    cold_server.abort();
}
