mod common;
#[path = "portfolio_cne5/coverage.rs"]
mod coverage;

use axum::{
    Router,
    http::{Method, StatusCode},
};
use common::{api, fixture, get};
use flate2::{Compression, write::GzEncoder};
use qsuite_backtest_types::RejectStats;
use qsuite_core::{
    Board, CALENDAR_START_DATE, DailyBar, Decimal, RiskStatus, SecurityInfo, TradeDate,
    TradeStatus, TradingCalendar,
    cne5::{Cne5ExposureRow, Cne5FactorReturnRow, Cne5ReturnKind, SPEC_VERSION},
};
use qsuite_jobs::{JobManager, JobsError};
use qsuite_storage::blobs::put_blob;
use qsuite_store::{Cne5Source, DataStore, PartitionedTableManifest};
use qsuite_worker_proto::WorkerKind;
use rusqlite::params;
use serde_json::json;
use std::{collections::BTreeMap, io::Write};
use tokio::sync::{oneshot, watch};

const START: &str = "2024-01-31";
const END: &str = "2024-02-01";
const QUERY: &str = "cne5=true&benchmark=none&monthly=true";

fn publish_calendar(manager: &JobManager) -> DataStore {
    let store = DataStore::new(manager.layout().market_dir());
    let dates = vec![
        CALENDAR_START_DATE,
        START.parse().unwrap(),
        END.parse().unwrap(),
    ];
    store
        .publish_trading_calendar(&TradingCalendar::new(dates).unwrap())
        .unwrap();
    store
}

fn publish_model(store: &DataStore) -> String {
    let [start, end] = [START, END].map(|s| s.parse::<TradeDate>().unwrap());
    // The store requires at least 100 estimation samples. Only 600000.SH is held.
    let stocks: Vec<_> = (600000..600100)
        .map(|code| {
            let id = format!("{code}.SH").parse().unwrap();
            SecurityInfo::stock(id, Board::Main, code.to_string(), start, None).unwrap()
        })
        .collect();
    store.publish_security_info(&stocks).unwrap();
    let bar = |trade_date, price: i32| DailyBar {
        security_id: stocks[0].security_id,
        trade_date,
        pre_close: 10.into(),
        open: price.into(),
        high: price.into(),
        low: price.into(),
        close: price.into(),
        volume: 100,
        amount: (100 * price).into(),
        trade_status: TradeStatus::Trading,
        risk_status: RiskStatus::Normal,
        has_price_limit: false,
        limit_up: Decimal::ZERO,
        limit_down: Decimal::ZERO,
    };
    store
        .publish_market_tables(
            &[],
            &BTreeMap::from([(start.year(), vec![bar(start, 10), bar(end, 11)])]),
            true,
        )
        .unwrap();
    store.publish_security_industry(&[]).unwrap();
    store.publish_financial_report(&[]).unwrap();
    store.publish_share_capital(&[]).unwrap();
    let mut manifest = store.publish_daily_basic(&BTreeMap::new()).unwrap();
    let mut rows: Vec<_> = stocks
        .iter()
        .map(|stock| Cne5ExposureRow {
            security_id: stock.security_id,
            trade_date: start,
            styles: [0.; 10],
            sector_code: 801780,
            in_est_universe: true,
            est_weight: 0.01,
            specific_ret_c2c: Some(0.09),
            specific_ret_o2o: None,
        })
        .collect();
    let factor = Cne5FactorReturnRow {
        trade_date: start,
        ret_kind: Cne5ReturnKind::C2c,
        country: 0.01,
        styles: [0.; 10],
        industries: [0.; 31],
        r2: 0.,
        adj_r2: 0.,
        sample_count: rows.len() as i32,
    };
    // Exposure rows are ordered by security, then observation day.
    rows.insert(
        1,
        Cne5ExposureRow {
            trade_date: end,
            est_weight: 1.,
            specific_ret_c2c: None,
            ..rows[0]
        },
    );
    let mut session = store.begin_publish().unwrap();
    manifest.tables.cne5_exposure = Some(PartitionedTableManifest {
        row_count: rows.len() as u64,
        partitions: vec![session.stage_cne5_year(start.year(), &rows).unwrap()],
        latest_trade_date: Some(END.into()),
    });
    manifest.tables.cne5_factor_return = Some(session.stage_cne5_returns(&[factor]).unwrap());
    manifest.tables.cne5_source = Some(Cne5Source {
        spec_version: SPEC_VERSION.into(),
        snapshot_digest: manifest.cne5_source_hash().unwrap(),
        years: BTreeMap::new(),
        openings: BTreeMap::new(),
    });
    for date in [start, end] {
        manifest
            .tables
            .cne5_digests
            .insert(date, std::array::from_fn(|_| "a".repeat(64)));
    }
    session.commit(manifest).unwrap();
    store.verify_cne5().unwrap();
    store.open_snapshot(None).unwrap().0
}

fn gzip_blob(manager: &JobManager, data: &[u8]) -> String {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
    encoder.write_all(data).unwrap();
    put_blob(&manager.layout().blobs_dir(), &encoder.finish().unwrap()).unwrap()
}

async fn seed_run(
    manager: &JobManager,
    router: &Router,
    unlocked_end: &str,
    archived: bool,
) -> String {
    let study = api(
        router,
        Method::POST,
        "/api/studies",
        Some(json!({
            "name": "portfolio_cne5", "universe": "all-stock", "benchmark": "000300.SH",
            "segments": [{"name":"train", "start_date":"2024-01-01", "end_date":unlocked_end}],
            "phases": [
                {"phase_kind":"factor_screening", "segment_seq":1},
                {"phase_kind":"factor_combine", "segment_seq":1},
                {"phase_kind":"strategy_backtest", "segment_seq":1}
            ]
        })),
        StatusCode::CREATED,
    )
    .await;
    let sid = study["id"].as_i64().unwrap();
    let metrics = json!({
        "trading_days":2, "start_date":START, "end_date":END,
        "initial_cash":"1000", "final_equity":"1100", "total_return":0.1,
        "max_drawdown":0.0, "max_drawdown_days":0, "total_fills":1, "closed_trades":0,
        "total_commission":"0", "total_stamp_duty":"0", "total_transfer_fee":"0",
        "total_slippage_cost":"0", "reject_stats":RejectStats::default(), "yearly":[]
    });
    let archive = archived.then(|| {
        let csv = format!(
            "trade_date,security_id,qty,sellable_qty,avg_cost,close_price,market_value,weight\n\
            {START},600000.SH,100,0,10,10,1000,1\n\
            {END},600000.SH,100,100,10,11,1100,1\n"
        );
        (gzip_blob(manager, csv.as_bytes()), gzip_blob(manager, b""))
    });
    manager.db_pool().write_tx(|tx| -> Result<(), JobsError> {
        tx.execute(
            "INSERT INTO strategies(id,name,description,source_code,created_at,updated_at)
             VALUES(1,'demo','','code','2024-02-02','2024-02-02')", [],
        )?;
        tx.execute(
            "INSERT INTO strategy_builds(id,strategy_id,build_seq,source_code,source_sha256,
                meta_name,meta_version,meta_description,compile_duration_ms,created_at)
             VALUES(1,1,1,'code','sha','demo','1.0','',1,'2024-02-02')", [],
        )?;
        tx.execute(
            "INSERT INTO backtest_runs(id,name,strategy_name,strategy_version,strategy_description,
                plugin_sha256,start_date,end_date,data_latest_date,benchmark,initial_cash,final_equity,
                config_json,params_json,metrics_json,created_at,study_id,segment_seq,strategy_id,
                strategy_build_id,factor_bindings_json)
             VALUES(1,'solo','demo','1.0','','plug',?1,?2,?2,'000300.SH','1000','1100',
                '{}','{}',?3,'2024-02-02',?4,1,1,1,'[]')",
            params![START, END, metrics.to_string(), sid],
        )?;
        tx.execute(
            "INSERT INTO backtest_equity(run_id,trade_date,cash,market_value,total_equity,daily_return,
                drawdown,position_count,turnover_amount,unrealized_pnl,margin_used,cumulative_funding)
             VALUES(1,?1,'0','1000','1000',0.0,0.0,1,'1000','0','0','0'),
                   (1,?2,'0','1100','1100',0.1,0.0,1,'0','100','0','0')",
            params![START, END],
        )?;
        if let Some((positions, logs)) = &archive {
            tx.execute("INSERT INTO backtest_archives(run_id,position_parts,log_parts) VALUES(1,1,1)", [])?;
            tx.execute("INSERT INTO backtest_archive_chunks(run_id,part,blob_sha256) VALUES(1,0,?1),(1,1,?2)",
                params![positions, logs])?;
        }
        Ok(())
    }).unwrap();
    format!("/api/studies/{sid}/backtests/report/solo")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_worker_attributes_archived_holdings_to_the_settlement_month() {
    let (_dir, manager, router) = fixture(None);
    let path = seed_run(&manager, &router, END, true).await;
    let manifest = publish_model(&publish_calendar(&manager));
    let (stop, shutdown) = watch::channel(false);
    let (ready, started) = oneshot::channel();
    let scheduler_manager = manager.clone();
    let scheduler = tokio::spawn(async move {
        scheduler_manager
            .run_scheduler_with_ready(shutdown, Some(ready))
            .await
    });
    started.await.unwrap();
    let report = get(&router, &format!("{path}?{QUERY}")).await;
    let workers = manager.cluster_status().workers;
    let brief = get(&router, &format!("{path}?cne5=true&benchmark=none")).await;
    stop.send_replace(true);
    scheduler.await.unwrap().unwrap();

    assert!(
        workers
            .iter()
            .any(|w| w.hello.kind == WorkerKind::Local && w.hello.pid != std::process::id())
    );
    assert_eq!(report["kind"], "single");
    let model = &report["cne5"];
    assert_eq!(model["manifest_id"], manifest);
    assert_eq!(model.get("benchmark"), Some(&serde_json::Value::Null));
    assert_eq!(model["uncovered_days"], json!([]));
    assert_eq!(model["full"]["trading_days"], 2);
    assert_eq!(model["yearly"][0]["period"], "2024");
    assert_eq!(model["monthly"].as_array().unwrap().len(), 2);
    assert_eq!(model["monthly"][0]["period"], "2024-01");
    assert_eq!(model["monthly"][0]["portfolio_return"], 0.0);
    assert_eq!(model["monthly"][1]["period"], "2024-02");
    for period in [&model["full"], &model["yearly"][0], &model["monthly"][1]] {
        assert_eq!(period["benchmark_return"], 0.0);
        for (field, expected) in [
            ("portfolio_return", "0.100000"),
            ("country", "0.010000"),
            ("specific", "0.090000"),
        ] {
            let value = period[field].as_f64().unwrap();
            assert_eq!(format!("{value:.6}"), expected, "{field}");
        }
    }
    assert_eq!(brief["cne5"]["full"], model["full"]);
    assert!(brief["cne5"].get("monthly").is_none());
}

#[tokio::test]
async fn attribution_is_opt_in_and_requires_an_archive() {
    let (_dir, manager, router) = fixture(None);
    let path = seed_run(&manager, &router, END, false).await;
    let report = get(&router, &format!("{path}?monthly=true")).await;
    assert!(report.get("cne5").is_none());
    assert_eq!(report["monthly"].as_array().unwrap().len(), 2);
    let err = api(
        &router,
        Method::GET,
        &format!("{path}?{QUERY}"),
        None,
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert!(
        err["error"]["message"]
            .as_str()
            .unwrap()
            .contains("缺少日终持仓归档"),
        "{err}"
    );
}

#[tokio::test]
async fn incomplete_position_archive_is_reported_separately_from_unbuilt_model() {
    let (_dir, manager, router) = fixture(None);
    let path = seed_run(&manager, &router, END, true).await;
    publish_calendar(&manager);
    let url = format!("{path}?{QUERY}");
    let err = api(&router, Method::GET, &url, None, StatusCode::BAD_REQUEST).await;
    assert!(
        err["error"]["message"]
            .as_str()
            .unwrap()
            .contains("缺少有效的 CNE5 暴露和因子收益"),
        "{err}"
    );
    manager
        .db_pool()
        .write_tx(|tx| -> Result<(), JobsError> {
            tx.execute(
                "DELETE FROM backtest_archive_chunks WHERE run_id = 1 AND part = 0",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let err = api(&router, Method::GET, &url, None, StatusCode::BAD_REQUEST).await;
    assert!(
        err["error"]["message"]
            .as_str()
            .unwrap()
            .contains("incomplete backtest position archive for run 1"),
        "{err}"
    );
}

#[tokio::test]
async fn settlement_after_the_unlocked_segment_is_rejected_before_model_lookup() {
    let (_dir, manager, router) = fixture(None);
    let path = seed_run(&manager, &router, START, true).await;
    publish_calendar(&manager);
    let err = api(
        &router,
        Method::GET,
        &format!("{path}?{QUERY}"),
        None,
        StatusCode::BAD_REQUEST,
    )
    .await;
    let message = err["error"]["message"].as_str().unwrap();
    assert!(
        message.contains("收益实现日超过课题解锁日") && message.contains(START),
        "{err}"
    );
}

#[tokio::test]
async fn invalid_attribution_parameters_fail_before_archive_lookup() {
    let (_dir, manager, router) = fixture(None);
    let path = seed_run(&manager, &router, END, false).await;
    for query in [
        "benchmark=none",
        "cne5=false&benchmark=none",
        "cne5=true&benchmark=600000.SH",
    ] {
        let err = api(
            &router,
            Method::GET,
            &format!("{path}?{query}"),
            None,
            StatusCode::BAD_REQUEST,
        )
        .await;
        assert_eq!(err["error"]["code"], "invalid_request");
        assert!(
            err["error"]["message"]
                .as_str()
                .unwrap()
                .contains("benchmark"),
            "{err}"
        );
    }
    for query in ["cne5=1", "cne5=true&monthly=yes", "cne5=true&benchmak=none"] {
        let err = api(
            &router,
            Method::GET,
            &format!("{path}?{query}"),
            None,
            StatusCode::BAD_REQUEST,
        )
        .await;
        assert_eq!(err["error"]["code"], "invalid_query");
    }
}
