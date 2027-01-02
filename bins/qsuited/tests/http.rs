use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Method, Request, StatusCode},
};
use chrono::{DateTime, TimeDelta, Utc};
use qsuite_factor_service::{
    CreateMiningMessageInput, CreateMiningRunInput, FactorService, FactorStatus, MiningMessageRole,
    UpdateStatusInput,
};
use qsuite_jobs::{JobManager, JobsConfig, maintain_job_logs, maintenance::backup_now};
use qsuite_llm_client::{CompletionResponse, LlmError, LlmProvider, TokenUsage};
use qsuite_pricing::default_deepseek_schedules;
use qsuite_storage::{StorageSettings, config};
use qsuited::http::build_router;
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use std::{fs, os::unix::fs::PermissionsExt, time::Duration};
use tempfile::TempDir;
use tokio::{
    sync::watch,
    time::{sleep, timeout},
};
use tower::ServiceExt as _;

mod common;
#[path = "../../../crates/qsuite-jobs/tests/common/mod.rs"]
mod mining;

use common::{api, factor_set_builds, fixture, get, request, worker};

#[tokio::test]
async fn failed_task_detail_and_events_explain_the_failure() {
    let (_dir, manager, router) = fixture(None);
    let id = manager.db_pool().write_tx(|tx| -> Result<i64,qsuite_jobs::JobsError>{
        tx.execute("INSERT INTO tasks(kind,title,priority,status,created_at,enqueued_at,updated_at,error_message)
            VALUES('gru','training',2,'failed','2026-02-01','2026-02-01','2026-02-01','empty sample')",[])?;
        let id = tx.last_insert_rowid();
        tx.execute("INSERT INTO task_events(task_id,run_epoch,event_kind,detail_json,created_at)
            VALUES(?1,1,'status',?2,'2026-02-01')",params![id,r#"{"stage":"training"}"#])?;
        Ok(id)
    }).unwrap();
    let detail = get(&router, &format!("/api/tasks/{id}")).await;
    assert_eq!(detail["error_message"], "empty sample");
    let page = get(&router, "/api/tasks?kind=gru&status=failed").await;
    assert_eq!(page["items"][0]["error_message"], detail["error_message"]);
    let events = get(&router, &format!("/api/tasks/{id}/events")).await;
    assert_eq!(events["items"][0]["detail_json"], r#"{"stage":"training"}"#);
}

#[tokio::test]
async fn task_command_errors_include_the_envelope_and_conflict_snapshot() {
    let (_dir, manager, router) = fixture(None);
    let id = manager
        .db_pool()
        .write_tx(|tx| -> Result<i64, qsuite_jobs::JobsError> {
            tx.execute(
                "INSERT INTO tasks(kind,title,priority,status,created_at,enqueued_at,updated_at)
            VALUES('curation','training',2,'queued','2026-02-01','2026-02-01','2026-02-01')",
                [],
            )?;
            Ok(tx.last_insert_rowid())
        })
        .unwrap();
    let no_body = api(
        &router,
        Method::PUT,
        &format!("/api/tasks/{id}/cancel"),
        None,
        StatusCode::METHOD_NOT_ALLOWED,
    )
    .await;
    assert_eq!(no_body["error"]["code"], "method_not_allowed");
    let bad_id = api(
        &router,
        Method::GET,
        "/api/tasks/not-an-id",
        None,
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert_eq!(bad_id["error"]["code"], "invalid_path");
    for (method, action, body, status, code) in [
        (
            Method::POST,
            "cancel",
            json!({}),
            StatusCode::BAD_REQUEST,
            "invalid_request",
        ),
        (
            Method::PUT,
            "cancel",
            json!({}),
            StatusCode::METHOD_NOT_ALLOWED,
            "method_not_allowed",
        ),
        (
            Method::POST,
            "priority",
            json!({}),
            StatusCode::METHOD_NOT_ALLOWED,
            "method_not_allowed",
        ),
        (
            Method::POST,
            "cancel",
            json!({"expected_state_version":999}),
            StatusCode::CONFLICT,
            "conflict",
        ),
    ] {
        let result = api(
            &router,
            method,
            &format!("/api/tasks/{id}/{action}"),
            Some(body),
            status,
        )
        .await;
        assert_eq!(result["error"]["code"], code);
        assert!(
            result["error"]["message"]
                .as_str()
                .is_some_and(|m| !m.is_empty())
        );
        if status == StatusCode::CONFLICT {
            assert_eq!(result["task"]["task_id"], id);
        }
        if status == StatusCode::BAD_REQUEST {
            assert_eq!(result["error"]["field"], "expected_state_version");
        }
    }
}

#[tokio::test]
async fn global_task_controls_and_observation() {
    let (_dir, m, r) = fixture(None);
    // These synthetic jobs exercise queue controls. A detached dispatcher can
    // finish the first retry and release its reservation before the next POST.
    m.disable_auto_dispatch();
    let id=m.db_pool().write_tx(|tx|->Result<i64,qsuite_jobs::JobsError>{
tx.execute_batch("INSERT INTO worker_metrics VALUES('1m','42','2026-01-01T00:00:00Z','remote',30,120,30,90,2,50,100,4,5,12,9);
INSERT INTO tasks(kind,title,priority,status,created_at,enqueued_at,updated_at) VALUES('curation','scope a',2,'queued','2026-01-01','2026-01-01','2026-01-01'),('curation','scope b',2,'queued','2026-01-01','2026-01-01','2026-01-01');")?;
Ok(tx.last_insert_rowid())
}).unwrap();
    let page = get(
        &r,
        "/api/tasks?kind=curation&status=queued&priority=normal&q=scope&page=2&limit=1",
    )
    .await;
    assert_eq!(page["total"], 2);
    assert_eq!(page["status_counts"]["queued"], 2);
    assert_eq!(page["items"][0]["task_id"], id - 1);
    let url = format!("/api/tasks/{id}");
    let other = format!("/api/tasks/{}/cancel", id - 1);
    let (status, _, _) = request(
        &r,
        Method::POST,
        &other,
        Some(json!({"expected_state_version":1})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let mut v = get(&r, &url).await["state_version"].as_i64().unwrap();
    for (method, action) in [
        (Method::POST, "pause"),
        (Method::PUT, "priority"),
        (Method::POST, "resume"),
    ] {
        let path = format!("{url}/{action}");
        let (status, _, body) = request(
            &r,
            method,
            &path,
            Some(json!({"expected_state_version":v,"priority":"high"})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let (status, _, _) = request(
            &r,
            Method::POST,
            &format!("{url}/cancel"),
            Some(json!({"expected_state_version":v})),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
        v = get(&r, &url).await["state_version"].as_i64().unwrap();
    }
    let first = get(&r, &format!("{url}/events?limit=1")).await;
    let cursor = first["next_before_event_id"].as_i64().unwrap();
    let next = get(&r, &format!("{url}/events?before_event_id={cursor}")).await;
    assert!(next["items"][0]["event_id"].as_i64().unwrap() < cursor);
    let series = get(&r, "/api/workers/42/metrics?granularity=1m").await;
    let row = &series["items"][0];
    assert_eq!(row["coverage_ratio"], 0.5);
    assert_eq!(row["utilization_weighted"], 0.25);
    assert_eq!(row["remaining_core_secs_avg"], 3.0);
    assert_eq!(row["cache_hit_ratio"], 0.8);
    assert_eq!(get(&r, "/api/workers?summary=true").await["node_count"], 0);
    assert_eq!(
        get(&r, "/api/alerts?status=active").await["items"],
        json!([])
    );
    assert!(get(&r, "/api/autoscaler/events").await["items"].is_array());
    assert!(get(&r, "/api/autoscaler").await["decision"].is_object());

    let created_study = api(
        &r,
        Method::POST,
        "/api/studies",
        Some(json!({
            "name": "route_check",
            "universe": "000300.SH",
            "benchmark": "000300.SH",
            "min_list_days": 60,
            "neutralize": "market",
            "exec_price": "open",
            "segments": [{"name": "S1", "start_date": "2024-01-02", "end_date": "2024-12-31"}],
            "phases": [
                {"phase_kind": "factor_screening", "segment_seq": 1},
                {"phase_kind": "strategy_backtest", "segment_seq": 1}
            ]
        })),
        StatusCode::CREATED,
    )
    .await;
    let study_id = created_study["id"].as_i64().unwrap();
    let (seed_task_id, queued_bt_task_id, done_bt_task_id, archived_run_id) = m
        .db_pool()
        .write_tx(|tx| -> Result<(i64, i64, i64, i64), qsuite_jobs::JobsError> {
            tx.execute(
                "INSERT INTO strategies(name,description,source_code,created_at,updated_at) VALUES('s','','code','2026-01-01','2026-01-01')",
                [],
            )?;
            let strat_id = tx.last_insert_rowid();
            tx.execute(
                "INSERT INTO strategy_builds(strategy_id,build_seq,source_code,source_sha256,meta_name,meta_version,meta_description,compile_duration_ms,created_at)
                 VALUES(?1,1,'code','src_sha','s','1.0','',1,'2026-01-01')",
                [strat_id],
            )?;
            let build_id = tx.last_insert_rowid();
            tx.execute(
                "INSERT INTO tasks(kind,title,study_id,priority,status,created_at,enqueued_at,updated_at) VALUES('seed','seed run',?1,2,'completed','2026-01-01','2026-01-01','2026-01-01')",
                [study_id],
            )?;
            let seed_id = tx.last_insert_rowid();
            tx.execute(
                "INSERT INTO study_seed_runs(task_id,study_id,segment_seq,options_json) VALUES(?1,?2,1,'{}')",
                params![seed_id, study_id],
            )?;
            tx.execute(
                "INSERT INTO tasks(kind,title,study_id,priority,status,created_at,enqueued_at,updated_at) VALUES('backtest','bt queued',?1,2,'queued','2026-01-01','2026-01-01','2026-01-01')",
                [study_id],
            )?;
            let bt_queued = tx.last_insert_rowid();
            tx.execute(
                "INSERT INTO backtest_tasks(task_id,study_id,segment_seq,strategy_id,strategy_build_id,request_json) VALUES(?1,?2,1,?3,?4,'{}')",
                params![bt_queued, study_id, strat_id, build_id],
            )?;
            let metrics_json = r#"{"trading_days":1,"start_date":"2024-01-02","end_date":"2024-01-05","initial_cash":"1000000","final_equity":"1000000","total_return":0.0,"annualized_return":null,"benchmark_total_return":null,"benchmark_annualized_return":null,"excess_return":null,"annualized_excess_return":null,"annualized_volatility":null,"sharpe_ratio":null,"sortino_ratio":null,"max_drawdown":0.0,"max_drawdown_peak_date":null,"max_drawdown_trough_date":null,"max_drawdown_recovery_date":null,"max_drawdown_days":0,"calmar_ratio":null,"information_ratio":null,"daily_win_rate":0.0,"total_fills":0,"closed_trades":0,"trade_win_rate":null,"profit_loss_ratio":null,"avg_daily_turnover":0.0,"annualized_turnover":0.0,"total_commission":"0","total_stamp_duty":"0","total_dividend_tax":"0","total_transfer_fee":"0","total_slippage_cost":"0","reject_stats":{"not_listed_or_delisted":0,"suspended":0,"invalid_lot_size":0,"insufficient_sellable_qty":0,"insufficient_cash":0,"limit_up_blocked":0,"limit_down_blocked":0,"price_out_of_limit":0,"zero_volume":0,"invalid_phase":0,"total_rejected":0,"partial_fill_count":0},"yearly":[]}"#;
            for pad in 0..3 {
                tx.execute(
                    "INSERT INTO backtest_runs(strategy_name,strategy_version,strategy_description,plugin_sha256,start_date,end_date,data_latest_date,initial_cash,final_equity,config_json,params_json,metrics_json,created_at,study_id,segment_seq,strategy_id,strategy_build_id,factor_bindings_json)
                     VALUES(?1,'1.0','','plug_sha','2024-01-02','2024-01-05','2024-01-05','1000000','1000000','{}','{}',?5,'2026-01-01',?2,1,?3,?4,'[]')",
                    params![format!("pad_{pad}"), study_id, strat_id, build_id, metrics_json],
                )?;
            }
            let run_id = tx.last_insert_rowid();
            tx.execute(
                "INSERT INTO tasks(kind,title,study_id,priority,status,created_at,enqueued_at,updated_at) VALUES('backtest','bt done',?1,2,'completed','2026-01-01','2026-01-01','2026-01-01')",
                [study_id],
            )?;
            let bt_done = tx.last_insert_rowid();
            tx.execute(
                "INSERT INTO backtest_tasks(task_id,study_id,segment_seq,strategy_id,strategy_build_id,request_json,run_id) VALUES(?1,?2,1,?3,?4,'{}',?5)",
                params![bt_done, study_id, strat_id, build_id, run_id],
            )?;
            Ok((seed_id, bt_queued, bt_done, run_id))
        })
        .unwrap();
    assert_ne!(done_bt_task_id, archived_run_id);

    let seed_view = get(&r, &format!("/api/tasks/{seed_task_id}")).await;
    let seed_route = seed_view["detail_route"].as_str().unwrap();
    assert_eq!(
        seed_route,
        format!("/api/studies/{study_id}/seed-runs/{seed_task_id}")
    );
    assert_eq!(get(&r, seed_route).await["id"], seed_task_id);

    let queued_bt_view = get(&r, &format!("/api/tasks/{queued_bt_task_id}")).await;
    let queued_bt_route = queued_bt_view["detail_route"].as_str().unwrap();
    assert_eq!(
        queued_bt_route,
        format!("/api/studies/{study_id}/backtest-tasks/{queued_bt_task_id}")
    );
    assert_eq!(get(&r, queued_bt_route).await["id"], queued_bt_task_id);

    let done_bt_view = get(&r, &format!("/api/tasks/{done_bt_task_id}")).await;
    let done_bt_route = done_bt_view["detail_route"].as_str().unwrap();
    assert_eq!(
        done_bt_route,
        format!("/api/studies/{study_id}/backtests/{archived_run_id}")
    );
    assert_eq!(
        get(&r, done_bt_route).await["summary"]["id"],
        archived_run_id
    );

    m
        .db_pool()
        .write_tx(|tx| -> Result<(), qsuite_jobs::JobsError> {
            tx.execute(
                "INSERT INTO study_phases(study_id,phase_kind,segment_seq) VALUES(?1,'factor_combine',1);",
                [study_id],
            )?;
            tx.execute(
                "UPDATE backtest_runs SET name='named_bt' WHERE id=?1",
                [archived_run_id],
            )?;
            tx.execute(
                "UPDATE tasks SET title='named_bt' WHERE task_id=?1",
                [done_bt_task_id],
            )?;
            tx.execute(
                "UPDATE backtest_tasks SET name='named_bt' WHERE task_id=?1",
                [done_bt_task_id],
            )?;
            for expr in ["close", "open"] {
                tx.execute(
                    "INSERT INTO factors(expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,kind,source,created_at,updated_at)
                     VALUES(?1,?2,?2,?2,'expr','manual','2026-01-01','2026-01-01')",
                    params![format!("[steps]\noutput='{expr}'"), expr],
                )?;
                tx.execute(
                    "INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at)
                     VALUES(?1,?2,'accepted','manual','2026-01-01','2026-01-01')",
                    params![study_id,tx.last_insert_rowid()],
                )?;
            }
            Ok(())
        })
        .unwrap();
    let named_bt_task_id = done_bt_task_id;
    // Use normal admission so the named retry has evidence for its fixed columns.
    let named_combo_task_id = m
        .factor_service()
        .create_study_combine_run(
            Some(&study_id.to_string()),
            &qsuite_factor_service::CreateStudyCombineRunInput {
                target_name: Some("web_combo".into()),
                ..Default::default()
            },
        )
        .unwrap()
        .id;
    m.db_pool()
        .write_tx(|tx| -> Result<(), qsuite_jobs::JobsError> {
            tx.execute(
                "INSERT INTO factors(name,description,expr_toml,expr_hash,kind,source,created_at,updated_at)
                 VALUES('web_combo','',NULL,'combo_hash_1','lgbm','combine','2026-01-01','2026-01-01')",
                [],
            )?;
            let combo_factor_id = tx.last_insert_rowid();
            tx.execute("UPDATE tasks SET status='completed' WHERE task_id=?1",[named_combo_task_id])?;
            tx.execute(
                "UPDATE study_combine_runs SET result_factor_id=?1 WHERE task_id=?2",
                params![combo_factor_id, named_combo_task_id],
            )?;
            Ok(())
        })
        .unwrap();

    let bt_ver = get(&r, &format!("/api/tasks/{named_bt_task_id}")).await["state_version"]
        .as_i64()
        .unwrap();
    let retried_bt = api(
        &r,
        Method::POST,
        &format!("/api/tasks/{named_bt_task_id}/retry"),
        Some(json!({"expected_state_version": bt_ver, "op_id": "retry-bt-1"})),
        StatusCode::OK,
    )
    .await;
    let retried_bt_id = retried_bt["task_id"].as_i64().unwrap();
    assert_ne!(retried_bt_id, named_bt_task_id);
    assert_eq!(retried_bt["title"], "named_bt_retry_2");
    assert_eq!(
        api(
            &r,
            Method::POST,
            &format!("/api/tasks/{named_bt_task_id}/retry"),
            Some(json!({"expected_state_version": bt_ver, "op_id": "retry-bt-1"})),
            StatusCode::OK,
        )
        .await["task_id"],
        retried_bt_id
    );
    assert_eq!(
        get(
            &r,
            &format!("/api/studies/{study_id}/backtest-tasks/{retried_bt_id}")
        )
        .await["name"],
        "named_bt_retry_2"
    );

    let combo_ver = get(&r, &format!("/api/tasks/{named_combo_task_id}")).await["state_version"]
        .as_i64()
        .unwrap();
    let retried_combo = api(
        &r,
        Method::POST,
        &format!("/api/tasks/{named_combo_task_id}/retry"),
        Some(json!({"expected_state_version": combo_ver, "op_id": "retry-combo-1"})),
        StatusCode::OK,
    )
    .await;
    let retried_combo_id = retried_combo["task_id"].as_i64().unwrap();
    assert_eq!(retried_combo["title"], "web_combo_retry_2");
    assert_eq!(
        api(
            &r,
            Method::POST,
            &format!("/api/tasks/{named_combo_task_id}/retry"),
            Some(json!({"expected_state_version": combo_ver, "op_id": "retry-combo-1"})),
            StatusCode::OK,
        )
        .await["task_id"],
        retried_combo_id
    );
    assert_eq!(
        get(&r, &format!("/api/tasks/{retried_combo_id}")).await["status"],
        "queued"
    );
    let reserved = api(
        &r,
        Method::POST,
        &format!("/api/tasks/{named_combo_task_id}/retry"),
        Some(json!({"expected_state_version": combo_ver, "op_id": "retry-combo-2"})),
        StatusCode::CONFLICT,
    )
    .await;
    assert!(
        reserved["error"]["message"]
            .as_str()
            .unwrap()
            .contains(&format!("combine run #{retried_combo_id}"))
    );
    assert_eq!(
        get(
            &r,
            &format!("/api/studies/{study_id}/combine-runs/{retried_combo_id}")
        )
        .await["target_name"],
        "web_combo_retry_2"
    );

    let range_id = create_mining_arena(&r, "tasks_range", "all-stock").await;
    let (cny_job_id, usd_job_id) = m
        .db_pool()
        .write_tx(|tx| -> Result<(i64, i64), qsuite_jobs::JobsError> {
            let insert_job = |title: &str, currency: &str| -> rusqlite::Result<i64> {
                tx.execute(
                    "INSERT INTO tasks(kind,title,study_id,priority,status,created_at,enqueued_at,updated_at)
                     VALUES('mining',?1,NULL,2,'completed','2026-01-01','2026-01-01','2026-01-01')",
                    params![title],
                )?;
                let tid = tx.last_insert_rowid();
                tx.execute(
                    "INSERT INTO jobs(task_id,pricing_model,currency,max_cost_per_factor,window_secs,max_total_cost,total_cost,total_rounds,mining_arena_id,config_toml)
                     VALUES(?1,'deepseek-chat',?2,'',3600,'0.25','0.296',2,?3,'[llm]')",
                    params![tid, currency, range_id],
                )?;
                Ok(tid)
            };
            Ok((insert_job("cny_job", "CNY")?, insert_job("usd_job", "USD")?))
        })
        .unwrap();
    let cny_task = get(&r, &format!("/api/tasks/{cny_job_id}")).await;
    assert_eq!(cny_task["llm_cost"], "0.296");
    assert_eq!(cny_task["llm_currency"], "CNY");
    assert_eq!(cny_task["llm_cost_usd"], "0.04431138");
    let usd_task = get(&r, &format!("/api/tasks/{usd_job_id}")).await;
    assert_eq!(usd_task["llm_cost"], "0.296");
    assert_eq!(usd_task["llm_currency"], "USD");
    assert_eq!(usd_task["llm_cost_usd"], "0.296");
}
#[tokio::test]
async fn factors_http_lists_an_empty_library_and_validates_limits() {
    let (_dir, _manager, router) = fixture(None);
    assert_eq!(
        get(&router, "/api/factors?universe=&q=%20").await,
        json!({
            "items": [],
            "total": 0,
            "universes": [],
            "status_counts": {"total": 0, "draft": 0, "evaluated": 0, "accepted": 0, "rejected": 0},
        })
    );
    for limit in [0, 201] {
        let error = api(
            &router,
            Method::GET,
            &format!("/api/factors?limit={limit}"),
            None,
            StatusCode::BAD_REQUEST,
        )
        .await;
        assert_eq!(error["error"]["code"], "invalid_request");
    }
}

fn study_fixture() -> (TempDir, JobManager, Router) {
    use qsuite_core::{
        Board, CALENDAR_START_DATE, IndexConstituent, IndexDailyBar, SecurityInfo, TradingCalendar,
    };
    let fixture = fixture(None);
    let store = qsuite_store::DataStore::new(fixture.1.layout().market_dir());
    let day = "2020-01-02".parse().unwrap();
    let index = "000905.SH".parse().unwrap();
    let stock = "600000.SH".parse().unwrap();
    store
        .publish_trading_calendar(&TradingCalendar::new(vec![CALENDAR_START_DATE, day]).unwrap())
        .unwrap();
    store
        .publish_security_info(&[
            SecurityInfo::index(index, "中证500", day, None).unwrap(),
            SecurityInfo::stock(stock, Board::Main, "股票", day, None).unwrap(),
        ])
        .unwrap();
    store
        .publish_index_tables(
            &[IndexDailyBar::new(
                index,
                day,
                1.into(),
                1.into(),
                1.into(),
                1.into(),
                1.into(),
                100,
                100.into(),
            )
            .unwrap()],
            &[IndexConstituent::new(index, stock, day, None).unwrap()],
        )
        .unwrap();
    fixture
}

async fn create_study(router: &Router, name: &str) -> i64 {
    let study = api(
        router,
        Method::POST,
        "/api/studies",
        Some(json!({
            "name":name,"universe":"000905.SH","neutralize":"sector",
            "segments":[
                {"name":"训练","start_date":"2020-01-02","end_date":"2025-01-02"},
                {"name":"验证","start_date":"2025-01-03","end_date":"2025-12-31"},
                {"name":"留出","start_date":"2026-01-02"}
            ],
            "phases":[{"phase_kind":"factor_screening","segment_seq":1},
                      {"phase_kind":"factor_combine","segment_seq":2},
                      {"phase_kind":"holdout_audit","segment_seq":3}]
        })),
        StatusCode::CREATED,
    )
    .await;
    assert_eq!(study["benchmark"], "000905.SH");
    assert_eq!(study["min_list_days"], 60);
    assert_eq!(study["exec_price"], "open");
    study["id"].as_i64().unwrap()
}

fn factor_library(manager: &JobManager) -> (i64, i64) {
    let store = FactorService::open_pool_default(manager.layout().db_path()).unwrap();
    let study_id = store.resolve_study(None).unwrap().id;
    let range = store
        .create_mining_arena(qsuite_factor_service::CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name: "factor_lib_arena",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "sector",
            exec_price: "open",
            start_date: "2020-01-01",
            end_date: "2024-01-17",
            ..Default::default()
        })
        .unwrap();
    let parent_checked = qsuite_factor::compile_expr(
        qsuite_core::MarketDomain::CnA,
        "[steps]\noutput = 'open / close'\n",
    )
    .unwrap();
    let parent_id = match store
        .create_factor(qsuite_factor_service::CreateFactorCmd {
            market: qsuite_core::MarketDomain::CnA,
            name: Some("parent_factor"),
            description: Some("Signal with 10% spread"),
            definition: qsuite_factor_service::FactorDefinition::Expr {
                checked: &parent_checked,
                parents: &[],
            },
            origin: qsuite_factor_service::FactorCreateOrigin::Mined {
                source: qsuite_factor_service::MinedFactorSource::Llm,
                source_model: None,
                arena_id: range.id,
            },
            on_duplicate: qsuite_factor_service::DuplicatePolicy::ReuseOriented,
        })
        .unwrap()
    {
        qsuite_factor_service::CreateFactorOutcome::Created { factor }
        | qsuite_factor_service::CreateFactorOutcome::ReusedExisting { factor, .. } => factor.id,
    };
    let parent = store
        .attach_factor_to_study(
            study_id,
            parent_id,
            qsuite_factor_service::StudyFactorOrigin::Mined,
        )
        .unwrap();
    let child = __test_create_default(
        &store,
        Some("child_factor"),
        None,
        "[steps]\noutput = 'high / close'\n",
        &[parent.id.to_string()],
    );
    let detail = json!({
        "yearly_breakdown": [{
            "year": 2025, "trading_days": 1, "excess_pnl": 1.0, "total_excess_return": 0.1,
            "ann_excess_return": 0.2, "ann_raw_return": 0.3, "max_drawdown": 0.0,
            "max_dd_days": 0, "win_days_ratio": 1.0, "avg_long_count": 1.0, "avg_pool_count": 2.0,
        }],
        "quantiles": {
            "buckets": (1..=5).map(|i| json!({"label": format!("Q{i}"), "ann_excess_return": 0.1})).collect::<Vec<_>>(),
            "top_bottom_spread_ann": 0.2,
        },
    });
    let conn = Connection::open(store.path()).unwrap();
    for universe in ["stocks", "etfs"] {
        conn.execute(
            "INSERT INTO factor_evals (
                factor_id, eval_config_hash, data_latest_date, start_date, end_date, trading_days,
                universe, min_list_days, neutralize, exec_price, truncation, decay, booksize,
                ic_horizon, param_overrides_json, ic_periods, excess_pnl, total_excess_return,
                ann_excess_return, ann_raw_return, ir, max_drawdown, max_dd_days, win_days_ratio,
                avg_long_count, avg_pool_count, limit_up_blocked_count, limit_up_blocked_ratio,
                limit_down_blocked_count, suspended_blocked_count, detail_json, evaluated_at
            ) VALUES (
                ?1, ?2, '2025-01-02', '2025-01-02', '2025-01-02', 1,
                ?2, 60, 'market', 'open', 0.08, 0, 10000, 1, '{}', 1,
                1, 0.1, 0.2, 0.3, 1.25, 0, 0, 1, 1, 2, 0, 0, 0, 0, ?3,
                '2025-01-02T00:00:00Z'
            )",
            params![parent.id, universe, detail.to_string()],
        )
        .unwrap();
    }
    conn.execute(
        "INSERT INTO study_segment_evals(study_id,factor_id,segment_seq,eval_id)
        SELECT ?1,factor_id,1,id FROM factor_evals WHERE factor_id=?2 AND universe='stocks'",
        params![store.resolve_study(None).unwrap().id, parent.id],
    )
    .unwrap();
    store
        .update_factor_status(UpdateStatusInput {
            target: "parent_factor",
            new_status: FactorStatus::Evaluated,
            status_note: None,
            name: None,
            description: None,
        })
        .unwrap();
    conn.execute(
        "UPDATE factors SET updated_at='2099-01-01T00:00:00Z' WHERE id=?1",
        [parent.id],
    )
    .unwrap();
    (parent.id, child.id)
}

fn combine_study(manager: &JobManager, name: &str) -> i64 {
    use qsuite_factor_service::*;
    let store = FactorService::open_pool_default(manager.layout().db_path()).unwrap();
    let study = store
        .create_study(CreateStudyInput {
            market: "cn_a",
            bar_interval: "1d",
            fee_bps: 0.0,
            name,
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "market",
            exec_price: "open",
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::default(),
            set_default: false,
            segments: &[
                StudySegmentInput {
                    name: "train".into(),
                    start_date: "2024-01-11".into(),
                    end_date: Some("2024-01-17".into()),
                },
                StudySegmentInput {
                    name: "holdout".into(),
                    start_date: "2024-01-18".into(),
                    end_date: None,
                },
            ],
            phases: &[
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorScreening,
                    segment_seq: 1,
                },
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorCombine,
                    segment_seq: 1,
                },
                StudyPhaseBinding {
                    phase_kind: PhaseKind::HoldoutAudit,
                    segment_seq: 2,
                },
            ],
        })
        .unwrap();
    if study.is_default {
        factor_library(manager);
        Connection::open(store.path()).unwrap().execute_batch(
            "UPDATE factor_evals SET data_latest_date='2024-01-17',start_date='2024-01-11',end_date='2024-01-17'"
        ).unwrap();
    } else {
        for expr in ["close", "high"] {
            __test_create_in_study(
                &store,
                study.id,
                None,
                None,
                &format!("[steps]\noutput = '{expr}'"),
                &[],
            );
        }
    }
    Connection::open(store.path())
        .unwrap()
        .execute(
            "UPDATE study_factors SET status='accepted' WHERE study_id=?",
            [study.id],
        )
        .unwrap();
    study.id
}

fn combine_body(train_window: usize) -> Value {
    let mut input = qsuite_factor_service::CreateStudyCombineRunInput::default();
    input.combine_config.train_window = train_window;
    input.combine_config.valid_window = 0;
    input.combine_config.label_horizon = 1;
    input.combine_config.retrain_every = 3;
    input.combine_config.lgbm.num_boost_round = 3;
    input.combine_config.lgbm.num_threads = 1;
    json!(input)
}

#[tokio::test]
async fn combine_http_filters_reservations_and_active_cancellation() {
    let (_dir, manager, router) = fixture(None);
    let study = combine_study(&manager, "queue");
    let other = combine_study(&manager, "other");
    let url = format!("/api/studies/{study}/combine-runs");
    let store = FactorService::open_pool_default(manager.layout().db_path()).unwrap();
    let active = store
        .create_study_combine_run(Some("queue"), &Default::default())
        .unwrap()
        .id;
    store.mark_study_combine_run_running(active).unwrap();
    assert!(
        store
            .record_study_combine_run_progress(active, 1, 2, "started")
            .unwrap()
    );
    let queued = store
        .create_study_combine_run(
            Some("queue"),
            &serde_json::from_value(combine_body(4)).unwrap(),
        )
        .unwrap();
    let id = queued.id;
    api(
        &router,
        Method::POST,
        &url,
        Some(combine_body(4)),
        StatusCode::CONFLICT,
    )
    .await;
    for (status, expected) in [("running", active), ("queued", id)] {
        let runs = get(&router, &format!("{url}?status={status}")).await;
        assert_eq!(runs.as_array().unwrap().len(), 1);
        assert_eq!(runs[0]["id"], expected);
    }
    assert_eq!(
        get(&router, &format!("{url}/{active}")).await["log_text"],
        "started"
    );
    api(
        &router,
        Method::GET,
        &format!("/api/studies/{other}/combine-runs/{active}"),
        None,
        StatusCode::NOT_FOUND,
    )
    .await;
    api(
        &router,
        Method::POST,
        &format!("/api/studies/{other}/combine-runs/{active}/cancel"),
        None,
        StatusCode::NOT_FOUND,
    )
    .await;
    let warnings = get(&router, &format!("/api/studies/{study}")).await;
    assert!(
        warnings["advance_warnings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w["code"] == "active_combine_runs")
    );
    for run in [id, active] {
        let cancelled = api(
            &router,
            Method::POST,
            &format!("{url}/{run}/cancel"),
            None,
            StatusCode::OK,
        )
        .await;
        assert_eq!(cancelled["status"], "cancelled");
    }
    let ended = get(&router, &format!("{url}?status=ended&limit=1")).await;
    assert_eq!(ended.as_array().unwrap().len(), 1);
    assert_eq!(ended[0]["id"], id);
    assert_eq!(
        get(&router, &format!("{url}?status=cancelled"))
            .await
            .as_array()
            .unwrap()
            .len(),
        2
    );
    const COMBINE_HTTP_TIMEOUT: Duration = Duration::from_secs(60);
    let (tx, rx) = watch::channel(false);
    let scheduler_manager = manager.clone();
    let task = tokio::spawn(async move { scheduler_manager.run_scheduler(rx).await });
    timeout(Duration::from_secs(10), async {
        while !manager.is_scheduler_running() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("scheduler did not start in time");
    let wait_running = |id| {
        let store = &store;
        async move {
            timeout(COMBINE_HTTP_TIMEOUT, async {
                while store
                    .get_study_combine_run(id)
                    .unwrap()
                    .run
                    .consecutive_failures
                    == 0
                {
                    sleep(Duration::from_millis(10)).await;
                }
                assert_eq!(
                    store.get_study_combine_run(id).unwrap().run.status,
                    qsuite_factor_service::StudyCombineRunStatus::Running
                );
            })
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "combine run {id} did not record retryable failure in time: {:?}",
                    store.get_study_combine_run(id)
                )
            })
        }
    };
    let run = api(
        &router,
        Method::POST,
        &url,
        Some(combine_body(4)),
        StatusCode::ACCEPTED,
    )
    .await;
    wait_running(run["id"].as_i64().unwrap()).await;
    api(
        &router,
        Method::PUT,
        &format!("/api/studies/{study}"),
        Some(json!({"status":"voided"})),
        StatusCode::OK,
    )
    .await;
    timeout(COMBINE_HTTP_TIMEOUT, async {
        loop {
            let cancelled = get(&router, &format!("{url}?status=cancelled")).await;
            if cancelled.as_array().unwrap().len() == 3 {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let other_url = format!("/api/studies/{other}");
    let run = api(
        &router,
        Method::POST,
        &format!("{other_url}/combine-runs"),
        Some(combine_body(4)),
        StatusCode::ACCEPTED,
    )
    .await;
    wait_running(run["id"].as_i64().unwrap()).await;
    api(
        &router,
        Method::POST,
        &format!("{other_url}/advance"),
        None,
        StatusCode::OK,
    )
    .await;
    timeout(COMBINE_HTTP_TIMEOUT, async {
        loop {
            if get(&router, &format!("{other_url}/combine-runs/{}", run["id"])).await["status"]
                == "cancelled"
            {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        get(&router, &format!("{other_url}/combine-runs/{}", run["id"])).await["status"],
        "cancelled"
    );
    tx.send_replace(true);
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn combine_http_wait_benchmark_and_automatic_holdout_evaluation() {
    let (_dir, manager, router) = fixture(None);
    curation_market(&manager, 25);
    let study = combine_study(&manager, "combo");
    let url = format!("/api/studies/{study}");
    let benchmark = format!("{url}/single-factor-benchmark");
    let best = get(&router, &benchmark).await;
    assert_eq!(best["name"], "parent_factor");
    assert_eq!(best["ir"], 1.25);
    api(
        &router,
        Method::GET,
        &format!("{benchmark}?segment_seq=2"),
        None,
        StatusCode::CONFLICT,
    )
    .await;
    let warnings = get(&router, &url).await;
    assert!(
        warnings["advance_warnings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w["code"] == "no_accepted_combo_models")
    );
    let runs = format!("{url}/combine-runs");
    let sets = format!("{url}/factor-sets");
    let default_preview = api(
        &router,
        Method::POST,
        &format!("{sets}/preview"),
        Some(json!({})),
        StatusCode::OK,
    )
    .await;
    assert_eq!(default_preview["selected_count"], 2);
    let first = api(
        &router,
        Method::POST,
        &sets,
        Some(json!({"name":"训练池 #1"})),
        StatusCode::CREATED,
    )
    .await;
    assert_eq!(get(&router, &sets).await[0]["id"], first["id"]);
    let mut models = Vec::new();
    for window in [4, 5] {
        let set = if window == 4 {
            first.clone()
        } else {
            let prune=api(&router,Method::POST,&sets,Some(json!({"name":"pruned","source_kind":"model_prune","source_model_id":models[0],"factor_ids":first["factor_ids"]})),StatusCode::CREATED).await;
            assert!(prune["source_model_name"].is_string());
            api(
                &router,
                Method::PUT,
                &format!("{sets}/{}", prune["id"]),
                Some(json!({"name":"精简池","description":"test"})),
                StatusCode::OK,
            )
            .await
        };
        let set_url = format!("{sets}/{}", set["id"]);
        assert_eq!(get(&router, &set_url).await, set);
        let mut body = combine_body(window);
        body["factor_set_id"] = set["id"].clone();
        if window == 5 {
            body["base_factor_id"] = json!(models[0]);
            body["target_name"] = json!("nine");
        }
        let run = timeout(
            Duration::from_secs(20),
            api(
                &router,
                Method::POST,
                &format!("{runs}?wait=true"),
                Some(body),
                StatusCode::OK,
            ),
        )
        .await
        .unwrap();
        assert_eq!(run["status"], "completed", "{run}");
        let detail = get(&router, &format!("{runs}/{}", run["id"])).await;
        assert!(detail["log_text"].as_str().unwrap().contains("Fold 1/"));
        assert_eq!(detail["done_folds"], detail["total_folds"]);
        let model = run["result_factor_id"].as_i64().unwrap();
        let task = format!("/api/tasks/{}", run["id"]);
        let version = get(&router, &task).await["state_version"].clone();
        let duplicate = api(
            &router,
            Method::POST,
            &format!("{task}/retry"),
            Some(json!({"expected_state_version": version, "op_id": "retry-archived"})),
            StatusCode::CONFLICT,
        )
        .await;
        assert_eq!(duplicate["task"]["task_id"], run["id"]);
        assert_eq!(duplicate["task"]["status"], "completed");
        assert!(
            duplicate["error"]["message"]
                .as_str()
                .unwrap()
                .contains(&format!("model #{model}"))
        );
        assert_eq!(get(&router, &format!("{runs}/{}", run["id"])).await, detail);
        assert!(
            !manager
                .db_pool()
                .read()
                .prepare("SELECT 1 FROM tasks WHERE source_task_id=?")
                .unwrap()
                .exists([run["id"].as_i64().unwrap()])
                .unwrap()
        );
        let model_url = format!("/api/factors/{model}?study_id={study}");
        let spec = get(&router, &model_url).await["lgbm_spec"].clone();
        for value in [&run, &spec] {
            assert_eq!(value["factor_set_id"], set["id"]);
            assert_eq!(value["factor_set_name"], set["name"]);
            if window == 5 {
                assert_eq!(value["base_factor_id"], models[0]);
            }
        }
        if window == 5 {
            assert_eq!(
                api(&router, Method::DELETE, &set_url, None, StatusCode::OK).await,
                json!({"id":set["id"],"deleted":true})
            );
            let saved = get(&router, &format!("{runs}/{}", run["id"])).await;
            let spec = get(&router, &model_url).await["lgbm_spec"].clone();
            for value in [saved, spec] {
                assert!(value["factor_set_name"].is_null() && value["factor_set_id"].is_null());
                assert_eq!(value["base_factor_id"], models[0]);
            }
        }
        models.push(model);
        api(
            &router,
            Method::PUT,
            &format!("/api/factors/{model}?study_id={study}"),
            Some(json!({"status":"accepted"})),
            StatusCode::OK,
        )
        .await;
    }
    api(
        &router,
        Method::POST,
        &runs,
        Some(combine_body(4)),
        StatusCode::CONFLICT,
    )
    .await;
    let page = get(&router, &format!("/api/factors?study_id={study}&kind=lgbm")).await;
    assert_eq!(
        page["status_counts"],
        json!({"total":2,"accepted":2,"evaluated":0,"draft":0,"rejected":0})
    );
    let completed = get(&router, &format!("{runs}?status=completed")).await;
    assert_eq!(completed.as_array().unwrap().len(), 2);
    assert_eq!(
        completed,
        get(&router, &format!("{runs}?status=ended")).await
    );
    let warnings = get(&router, &url).await;
    assert!(
        warnings["advance_warnings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w["code"] == "multiple_accepted_combo_models")
    );
    assert_eq!(warnings["accepted_lgbm_count"], 2);
    let other = combine_study(&manager, "short");
    let study2 = combine_study(&manager, "combo_two");
    let url2 = format!("/api/studies/{study2}");
    let set2 = api(
        &router,
        Method::POST,
        &format!("{url2}/factor-sets"),
        Some(json!({"name":"训练池 #2"})),
        StatusCode::CREATED,
    )
    .await;
    let mut body2 = combine_body(4);
    body2["factor_set_id"] = set2["id"].clone();
    let run2 = timeout(
        Duration::from_secs(20),
        api(
            &router,
            Method::POST,
            &format!("{url2}/combine-runs?wait=true"),
            Some(body2),
            StatusCode::OK,
        ),
    )
    .await
    .unwrap();
    assert_eq!(run2["status"], "completed", "{run2}");
    let model2 = run2["result_factor_id"].as_i64().unwrap();
    api(
        &router,
        Method::PUT,
        &format!("/api/factors/{model2}?study_id={study2}"),
        Some(json!({"status":"accepted"})),
        StatusCode::OK,
    )
    .await;

    let (advanced, advanced2) = (
        api(
            &router,
            Method::POST,
            &format!("{url}/advance"),
            None,
            StatusCode::OK,
        )
        .await,
        api(
            &router,
            Method::POST,
            &format!("{url2}/advance"),
            None,
            StatusCode::OK,
        )
        .await,
    );
    assert_eq!(advanced["study"]["current_segment_seq"], 2);
    assert_eq!(advanced2["study"]["current_segment_seq"], 2);
    assert!(get(&router, &benchmark).await.is_null());
    assert_eq!(
        get(&router, &format!("{benchmark}?segment_seq=1")).await,
        best
    );

    let seg_evals = get(&router, "/api/tasks?kind=segment_eval").await;
    let seg_items = seg_evals["items"].as_array().unwrap();
    assert_eq!(seg_items.len(), 2, "{seg_evals}");
    let se1 = seg_items
        .iter()
        .find(|t| t["study_id"] == study)
        .unwrap()
        .clone();
    let se2 = seg_items
        .iter()
        .find(|t| t["study_id"] == study2)
        .unwrap()
        .clone();
    assert_eq!(se1["detail_route"], format!("/api/studies/{study}"));
    assert_eq!(se1["progress"]["unit"], "模型");
    assert_eq!(se1["stage"], "样本段补评");
    assert_eq!(se2["detail_route"], format!("/api/studies/{study2}"));
    let se2_id = se2["task_id"].as_i64().unwrap();
    let se2_cancel = loop {
        let ver = get(&router, &format!("/api/tasks/{se2_id}")).await["state_version"]
            .as_i64()
            .unwrap();
        let req = Request::builder()
            .method(Method::POST)
            .uri(format!("/api/tasks/{se2_id}/cancel"))
            .header("content-type", "application/json")
            .body(Body::from(
                json!({"expected_state_version": ver}).to_string(),
            ))
            .unwrap();
        let resp = router.clone().oneshot(req).await.unwrap();
        let status = resp.status();
        let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        if status == StatusCode::CONFLICT {
            continue;
        }
        assert_eq!(status, StatusCode::OK, "{body}");
        break body;
    };
    assert!(
        matches!(
            se2_cancel["status"].as_str(),
            Some("cancelling" | "cancelled")
        ),
        "{se2_cancel}"
    );
    let se2_final = timeout(Duration::from_secs(10), async {
        loop {
            let v = get(&router, &format!("/api/tasks/{se2_id}")).await;
            if v["status"] == "cancelled" {
                break v;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(se2_final["status"], "cancelled");

    let other_runs = format!("/api/studies/{other}/combine-runs");
    let failed = timeout(
        Duration::from_secs(20),
        api(
            &router,
            Method::POST,
            &format!("{other_runs}?wait=true"),
            Some(combine_body(240)),
            StatusCode::OK,
        ),
    )
    .await
    .unwrap();
    assert_eq!(failed["status"], "failed");
    assert_eq!(failed["consecutive_failures"], 1);
    assert!(
        failed["error_message"]
            .as_str()
            .unwrap()
            .contains("insufficient history")
    );
    assert_eq!(
        get(&router, &format!("{other_runs}?status=failed")).await,
        json!([failed])
    );
    let db = Connection::open(manager.layout().db_path()).unwrap();
    for model in &models {
        timeout(Duration::from_secs(20),async {
            loop {
                let count:i64 = db.query_row("SELECT count(*) FROM study_segment_evals WHERE study_id=? AND factor_id=? AND segment_seq=2",[study,*model],|row|row.get(0)).unwrap();
                if count!=0 {assert_eq!(count,1);break}
                sleep(Duration::from_millis(10)).await;
            }
        }).await.unwrap();
    }
    let se1_id = se1["task_id"].as_i64().unwrap();
    let se1_done = timeout(Duration::from_secs(20), async {
        loop {
            let v = get(&router, &format!("/api/tasks/{se1_id}")).await;
            assert_ne!(v["status"], "failed", "{v}");
            if v["status"] == "completed" {
                break v;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(
        se1_done["total_core_secs"].as_f64().unwrap_or(0.0) > 0.0,
        "{se1_done}"
    );
    // Retrying an already-completed segment_eval with all models archived returns 409 Conflict.
    api(
        &router,
        Method::POST,
        &format!("/api/tasks/{se1_id}/retry"),
        Some(json!({
            "expected_state_version": se1_done["state_version"],
            "op_id": "se1-retry-done"
        })),
        StatusCode::CONFLICT,
    )
    .await;
    // Explicit retry of cancelled segment_eval creates a new task that completes cleanly.
    let retried = api(
        &router,
        Method::POST,
        &format!("/api/tasks/{se2_id}/retry"),
        Some(json!({
            "expected_state_version": se2_final["state_version"],
            "op_id": "se2-retry"
        })),
        StatusCode::OK,
    )
    .await;
    let retried_id = retried["task_id"].as_i64().unwrap();
    assert_ne!(retried_id, se2_id);
    let retried_task = timeout(Duration::from_secs(20), async {
        loop {
            let v = get(&router, &format!("/api/tasks/{retried_id}")).await;
            if matches!(
                v["status"].as_str(),
                Some("completed" | "failed" | "cancelled")
            ) {
                break v;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    let v = factor_set_builds::finish_local_task(&manager, retried_id, retried_task).await;
    assert_ne!(v["status"], "failed", "{v}");
    assert_eq!(v["status"], "completed", "{v}");
    let count2: i64 = db
        .query_row(
            "SELECT count(*) FROM study_segment_evals WHERE study_id=? AND factor_id=? AND segment_seq=2",
            [study2, model2],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(count2, 1);
}

fn curation_market(manager: &JobManager, days: u8) {
    use qsuite_core::*;
    let market = qsuite_store::DataStore::new(manager.layout().market_dir());
    let dates: Vec<_> = (1..=days)
        .map(|d| TradeDate::from_ymd(2024, 1, d).unwrap())
        .collect();
    market
        .publish_trading_calendar(
            &TradingCalendar::new(
                std::iter::once("1990-12-19".parse().unwrap())
                    .chain(dates.iter().copied())
                    .collect(),
            )
            .unwrap(),
        )
        .unwrap();
    let listed = "2010-01-04".parse().unwrap();
    let index = "000905.SH".parse().unwrap();
    let mut info = vec![
        SecurityInfo::index("000300.SH".parse().unwrap(), "Index", listed, None).unwrap(),
        SecurityInfo::index(index, "CSI 500", listed, None).unwrap(),
    ];
    let mut members = Vec::new();
    let mut industries = Vec::new();
    let mut bars = Vec::new();
    for i in 0..12u32 {
        let id = format!("6000{i:02}.SH").parse().unwrap();
        info.push(SecurityInfo::stock(id, Board::Main, "Stock", listed, None).unwrap());
        members.push(IndexConstituent::new(index, id, dates[0], None).unwrap());
        industries.push(SecurityIndustry {
            security_id: id,
            in_date: dates[0],
            out_date: None,
            sector: "Industry".into(),
            industry: "Industry".into(),
            subindustry: "Industry".into(),
        });
        for (day, &trade_date) in dates.iter().enumerate() {
            let close = 10000 + i * 10 + day as u32 * (i + 1);
            bars.push(DailyBar {
                security_id: id,
                trade_date,
                open: 10000.into(),
                high: 11000.into(),
                low: 9000.into(),
                close: close.into(),
                pre_close: 10000.into(),
                volume: 1000,
                amount: "1000000".parse().unwrap(),
                has_price_limit: false,
                limit_up: Decimal::ZERO,
                limit_down: Decimal::ZERO,
                trade_status: TradeStatus::Trading,
                risk_status: RiskStatus::Normal,
            });
        }
    }
    market.publish_security_info(&info).unwrap();
    let index_bars = dates
        .into_iter()
        .map(|day| {
            IndexDailyBar::new(
                index,
                day,
                1.into(),
                1.into(),
                1.into(),
                1.into(),
                1.into(),
                100,
                100.into(),
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    market.publish_index_tables(&index_bars, &members).unwrap();
    market.publish_security_industry(&industries).unwrap();
    market
        .publish_market_tables(&[], &[(2024, bars)].into(), true)
        .unwrap();
}

#[tokio::test]
async fn background_tasks_lifecycle_http() {
    let (_dir, manager, router) = fixture(None);
    curation_market(&manager, 12);
    // Read the queued version before the scheduler can claim this task.
    manager.disable_auto_dispatch();
    // Retired /api/background-tasks routes must return 404.
    api(
        &router,
        Method::GET,
        "/api/background-tasks",
        None,
        StatusCode::NOT_FOUND,
    )
    .await;
    api(
        &router,
        Method::POST,
        "/api/background-tasks",
        Some(json!({"kind":"factor_curation","params":{"mode":"full_rebuild"}})),
        StatusCode::NOT_FOUND,
    )
    .await;
    let body = json!({"mode":"full_rebuild","batch_size":1,"wait":false});
    api(
        &router,
        Method::GET,
        "/api/tasks/99",
        None,
        StatusCode::NOT_FOUND,
    )
    .await;
    api(
        &router,
        Method::POST,
        "/api/curation/run",
        Some(json!({"batch_size":0,"wait":false})),
        StatusCode::BAD_REQUEST,
    )
    .await;
    let conn = Connection::open(manager.layout().db_path()).unwrap();
    for n in 1..=64 {
        conn.execute(
            "INSERT INTO factors(expr_toml,expr_hash,source,created_at,updated_at,canonical_hash,oriented_canonical_hash)
            VALUES (?1,?2,'manual','now','now',?2,?2)",
            params![
                format!("[steps]\noutput='ts_mean(close,{n})'"),
                format!("h{n}")
            ],
        )
        .unwrap();
    }
    let created = api(
        &router,
        Method::POST,
        "/api/curation/run",
        Some(body.clone()),
        StatusCode::ACCEPTED,
    )
    .await;
    let task_id = created["task_id"].as_i64().unwrap();
    assert_eq!(created["status"], "queued");
    let path = format!("/api/tasks/{task_id}");
    let task = get(&router, &path).await;
    assert_eq!(task["task_id"], task_id);
    assert_eq!(task["status"], "queued");
    assert_eq!(task["state_version"], 1);
    assert_eq!(task["run_epoch"], 0);
    assert_eq!(task["kind"], "curation");
    assert_eq!(
        task["detail_route"],
        format!("/api/curation/tasks/{task_id}")
    );
    assert_eq!(task["progress"]["total"], 64);
    assert_eq!(task["curation_active_ms"], 0);
    assert!(task["curation_summary"].is_object());
    api(
        &router,
        Method::POST,
        "/api/curation/run",
        Some(body.clone()),
        StatusCode::CONFLICT,
    )
    .await;
    api(
        &router,
        Method::POST,
        "/api/curation/run",
        Some(json!({})),
        StatusCode::CONFLICT,
    )
    .await;
    let page = get(
        &router,
        "/api/tasks?kind=curation&status=active&limit=1&offset=1",
    )
    .await;
    let sc = &page["status_counts"];
    let active_count = sc["queued"].as_i64().unwrap()
        + sc["running"].as_i64().unwrap()
        + sc["pausing"].as_i64().unwrap()
        + sc["cancelling"].as_i64().unwrap();
    assert_eq!(active_count, 1, "{page}");
    assert_eq!(page["total"], 1);
    assert_eq!(page["items"], json!([]));

    // Let the scheduler claim the task, but keep it from finishing between
    // the version read and either pause request.
    factor_set_builds::hold_for_worker(&manager);
    let (stop, shutdown) = watch::channel(false);
    let scheduler = tokio::spawn(async move { manager.run_scheduler(shutdown).await });
    let running = timeout(Duration::from_secs(5), async {
        loop {
            let current = get(&router, &path).await;
            if current["wait_reason"] == "worker" {
                break current;
            }
            assert!(
                matches!(current["status"].as_str(), Some("queued" | "running")),
                "{current}"
            );
        }
    })
    .await
    .unwrap();
    assert_eq!(running["task_id"], task_id);
    assert_eq!(running["status"], "running");
    assert_eq!(running["state_version"], 2);
    assert_eq!(running["run_epoch"], 1);

    let events_path = format!("{path}/events");
    let events = get(&router, &events_path).await;
    let stale = api(
        &router,
        Method::POST,
        &format!("{path}/pause"),
        Some(json!({"expected_state_version": task["state_version"]})),
        StatusCode::CONFLICT,
    )
    .await;
    assert_eq!(stale["error"]["code"], "conflict");
    assert_eq!(stale["task"], running);
    assert_eq!(get(&router, &path).await, running);
    assert_eq!(get(&router, &events_path).await, events);

    let ver = running["state_version"].as_i64().unwrap();
    let paused = api(
        &router,
        Method::POST,
        &format!("{path}/pause"),
        Some(json!({"expected_state_version": ver})),
        StatusCode::OK,
    )
    .await;
    assert!(
        matches!(paused["status"].as_str(), Some("pausing" | "paused")),
        "unexpected pause status: {paused}"
    );
    assert_eq!(paused["task_id"], task_id);
    assert_eq!(paused["run_epoch"], 1);
    assert_eq!(
        paused["state_version"],
        if paused["status"] == "pausing" { 3 } else { 4 }
    );
    let paused = timeout(Duration::from_secs(5), async {
        loop {
            let current = get(&router, &path).await;
            if current["status"] == "paused" {
                break current;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(paused["status"], "paused");
    assert_eq!(paused["task_id"], task_id);
    assert_eq!(paused["state_version"], 4);
    assert_eq!(paused["run_epoch"], 1);
    assert_eq!(
        get(&router, &format!("/api/curation/tasks/{task_id}")).await["status"],
        "paused"
    );
    api(
        &router,
        Method::POST,
        "/api/curation/run",
        Some(body),
        StatusCode::CONFLICT,
    )
    .await;
    api(
        &router,
        Method::PUT,
        "/api/settings/site",
        Some(json!({"local_enabled":true})),
        StatusCode::OK,
    )
    .await;
    let resumed = api(
        &router,
        Method::POST,
        &format!("{path}/resume"),
        Some(json!({"expected_state_version": paused["state_version"]})),
        StatusCode::OK,
    )
    .await;
    assert_eq!(resumed["status"], "queued");
    let completed = timeout(Duration::from_secs(30), async {
        loop {
            let task = get(&router, &path).await;
            assert_ne!(task["status"], "failed", "{task}");
            if task["status"] == "completed" {
                break task;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(completed["progress"]["done"], 64);
    assert_eq!(completed["progress"]["total"], 64);
    assert!(completed["finished_at"].is_string());
    assert!(completed["curation_summary"]["anchor_config"]["stock"]["start_date"].is_string());
    assert!(completed["curation_summary"]["anchor_config"]["stock"]["end_date"].is_string());
    let cn_stats = get(&router, "/api/curation/stats?market=cn_a").await;
    assert!(cn_stats["total_expr_factors"].as_u64().unwrap() > 0);
    let crypto_stats = get(&router, "/api/curation/stats?market=crypto").await;
    assert_eq!(crypto_stats["total_expr_factors"], 0);
    api(
        &router,
        Method::POST,
        &format!("{path}/cancel"),
        Some(json!({"expected_state_version": completed["state_version"]})),
        StatusCode::CONFLICT,
    )
    .await;
    let second = api(
        &router,
        Method::POST,
        "/api/curation/run",
        Some(json!({"mode":"full_rebuild","batch_size":1,"wait":false})),
        StatusCode::ACCEPTED,
    )
    .await;
    let second_id = second["task_id"].as_i64().unwrap();
    let second_path = format!("/api/tasks/{second_id}");
    let mut cancelled = loop {
        let ver = get(&router, &second_path).await["state_version"]
            .as_i64()
            .unwrap();
        let req = Request::builder()
            .method(Method::POST)
            .uri(format!("{second_path}/cancel"))
            .header("content-type", "application/json")
            .body(Body::from(
                json!({"expected_state_version": ver}).to_string(),
            ))
            .unwrap();
        let resp = router.clone().oneshot(req).await.unwrap();
        let status = resp.status();
        let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        if status == StatusCode::CONFLICT {
            continue;
        }
        assert_eq!(status, StatusCode::OK, "{body}");
        break body;
    };
    timeout(Duration::from_secs(5), async {
        while cancelled["status"] == "cancelling" {
            sleep(Duration::from_millis(10)).await;
            cancelled = get(&router, &second_path).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(cancelled["status"], "cancelled");
    assert!(cancelled["finished_at"].is_string());
    assert_eq!(
        get(&router, &format!("/api/curation/tasks/{second_id}")).await["status"],
        "cancelled"
    );
    let page = get(&router, "/api/tasks?kind=curation&status=completed&limit=1").await;
    assert_eq!(page["total"], 1);
    assert_eq!(page["items"][0]["task_id"], task_id);
    assert_eq!(page["status_counts"]["cancelled"], 1);
    assert_eq!(page["status_counts"]["completed"], 1);
    stop.send(true).unwrap();
    scheduler.await.unwrap().unwrap();
}

#[tokio::test]
async fn background_recovery_reconciles_unreported_commits_and_preserves_pause() {
    use qsuite_factor_service::{CurationRunMode, CurationRunStatus};
    use qsuite_jobs::BackgroundTaskStatus;
    let (_dir, manager, router) = fixture(None);
    curation_market(&manager, 12);
    create_study(&router, "recovery").await;
    factor_library(&manager);
    let run = manager
        .trigger_curation(CurationRunMode::Incremental, true)
        .await
        .unwrap();
    let store = FactorService::open_pool_default(manager.layout().db_path()).unwrap();
    __test_create_default(&store, None, None, "[steps]\noutput='volume'", &[]);
    let conn = Connection::open(store.path()).unwrap();
    conn.execute(
        "UPDATE factor_curation_runs SET status='running',finished_at=NULL WHERE id=?",
        [run.curation_run_id.unwrap()],
    )
    .unwrap();
    let summary = json!({"mode":"full_rebuild","kept_count":0,"low_quality_count":0,"dup_count":0,"detail":{}});
    let checkpoint = json!({"initialized":true,"wave":{"run_id":run.curation_run_id.unwrap(),"done":0,"active_ms":0,"summary":summary}});
    conn.execute(
        "INSERT INTO tasks(kind,title,status,priority,progress_total,created_at,enqueued_at,updated_at)
         VALUES('curation','recovery','running',2,3,'now','now','now')",
        [],
    )
    .unwrap();
    let id = conn.last_insert_rowid();
    conn.execute(
        "INSERT INTO curation_tasks(task_id,params_json,summary_json,active_ms)
         VALUES (?1,?2,?3,0)",
        params![
            id,
            json!({"mode":"full_rebuild","batch_size":1}).to_string(),
            summary.to_string()
        ],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO task_checkpoints(task_id,schema_version,commit_seq,cursor_json,updated_at)
         VALUES (?1,1,1,?2,'now')",
        params![id, checkpoint.to_string()],
    )
    .unwrap();
    manager.recover_running_jobs().unwrap();
    assert_eq!(
        store
            .get_curation_run(run.curation_run_id.unwrap())
            .unwrap()
            .status,
        CurationRunStatus::Failed
    );
    assert_eq!(
        manager.get_curation_task(id).unwrap().status,
        BackgroundTaskStatus::Queued
    );
    let ver = manager.task(id).unwrap().state_version;
    manager.pause(id, ver).unwrap();
    manager.recover_running_jobs().unwrap();
    assert_eq!(
        manager.get_curation_task(id).unwrap().status,
        BackgroundTaskStatus::Paused
    );
    let ver = manager.task(id).unwrap().state_version;
    manager.resume(id, ver).unwrap();
    let task = timeout(Duration::from_secs(15), async {
        loop {
            let task = manager.get_curation_task(id).unwrap();
            assert_ne!(task.status, BackgroundTaskStatus::Failed, "{task:?}");
            if task.status == BackgroundTaskStatus::Completed {
                break task;
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(task.scanned_count, 3);
    assert_eq!(task.detail.values().sum::<usize>() as u64, 3);
    assert_eq!(store.list_curation_runs(1).unwrap()[0].scanned_count, 1);
}

#[tokio::test]
async fn factor_set_accept_route_returns_not_found() {
    let (_dir, manager, router) = fixture(None);
    let study = create_study(&router, "accept").await;
    let (id, _) = factor_library(&manager);
    let url = format!("/api/studies/{study}/factor-sets");
    let set = api(
        &router,
        Method::POST,
        &url,
        Some(json!({"name":"pool"})),
        StatusCode::CREATED,
    )
    .await;
    assert_eq!(set["factor_ids"], json!([id]));
    let action = format!("{url}/{}/accept", set["id"]);
    api(&router, Method::POST, &action, None, StatusCode::NOT_FOUND).await;
}

#[tokio::test]
async fn curation_and_seed_http() {
    let (_dir, manager, router) = fixture(None);
    let stats = "/api/curation/stats";
    let runs = "/api/curation/run";
    let overrides = "/api/factors/parent_factor/curation-override";
    assert_eq!(get(&router, stats).await["total_expr_factors"], 0);
    let study = create_study(&router, "baseline").await;
    let (id, _) = factor_library(&manager);
    let initial = api(
        &router,
        Method::PUT,
        overrides,
        Some(json!({"override":"force_keep"})),
        StatusCode::OK,
    )
    .await;
    assert_eq!(initial["curation_version"], 0);
    assert_eq!(initial["factor_id"], id);
    let store = FactorService::open_pool_default(manager.layout().db_path()).unwrap();
    let busy = store
        .start_curation_run(qsuite_factor_service::CurationRunMode::Incremental)
        .unwrap();
    let active_run = get(&router, &format!("/api/curation/runs/{}", busy.id)).await;
    assert_eq!(active_run["id"], busy.id);
    assert_eq!(active_run["status"], "running");
    api(
        &router,
        Method::GET,
        "/api/curation/runs/999999",
        None,
        StatusCode::NOT_FOUND,
    )
    .await;
    for (method, path, body) in [
        (Method::POST, runs, json!({})),
        (Method::PUT, overrides, json!({"override":null})),
    ] {
        let error = api(&router, method, path, Some(body), StatusCode::CONFLICT).await;
        assert_eq!(error["error"]["code"], "conflict");
    }
    store.fail_curation_run(busy.id, "test").unwrap();
    let failed_run = get(&router, &format!("/api/curation/runs/{}", busy.id)).await;
    assert_eq!(failed_run["status"], "failed");
    let seed = format!("/api/studies/{study}/seed");
    let history = format!("{seed}-runs");
    let queued = api(
        &router,
        Method::POST,
        &seed,
        Some(json!({"auto_curate":false})),
        StatusCode::ACCEPTED,
    )
    .await;
    assert_eq!(queued["status"], "queued");
    assert_eq!(queued["study_id"], study);
    let id = queued["id"].as_i64().unwrap();
    let action = format!("{history}/{id}");
    api(&router, Method::POST, &seed, None, StatusCode::CONFLICT).await;
    timeout(Duration::from_secs(5), async {
        loop {
            let list = get(&router, &history).await;
            let current = list
                .as_array()
                .unwrap()
                .iter()
                .find(|row| row["id"] == id)
                .unwrap();
            if current["consecutive_failures"] == 1 {
                assert!(current["error_message"].is_string());
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let retry = api(
        &router,
        Method::POST,
        &format!("{action}/retry"),
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(retry["id"], id);
    assert_eq!(retry["consecutive_failures"], 0);
    assert_eq!(retry["status"], "running");
    let other = create_study(&router, "unrelated").await;
    api(
        &router,
        Method::POST,
        &format!("/api/studies/{other}/seed-runs/{id}/cancel"),
        None,
        StatusCode::NOT_FOUND,
    )
    .await;
    let cancelled = api(
        &router,
        Method::POST,
        &format!("{action}/cancel"),
        None,
        StatusCode::OK,
    )
    .await;
    assert!(
        matches!(cancelled["status"].as_str(), Some("running" | "cancelled")),
        "unexpected seed cancel status: {cancelled}"
    );
    let cancelled = timeout(Duration::from_secs(5), async {
        loop {
            let current = get(&router, &action).await;
            if current["status"] == "cancelled" {
                break current;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(cancelled["status"], "cancelled");
    assert_eq!(cancelled["phase"], "cancelled");
    let new = api(
        &router,
        Method::POST,
        &format!("{action}/retry"),
        None,
        StatusCode::OK,
    )
    .await;
    assert_ne!(new["id"], id);
    api(
        &router,
        Method::POST,
        &format!("{history}/{}/cancel", new["id"]),
        None,
        StatusCode::OK,
    )
    .await;
    curation_market(&manager, 12);
    let run = api(
        &router,
        Method::POST,
        runs,
        Some(json!({"wait":true,"mode":"full_rebuild"})),
        StatusCode::OK,
    )
    .await;
    assert_eq!(run["status"], "completed");
    assert_eq!(run["mode"], "full_rebuild");
    assert_eq!(run["scanned_count"], 2);
    assert!(run["curation_run_id"].is_i64());
    let completed = get(&router, &format!("/api/curation/tasks/{}", run["task_id"])).await;
    assert_eq!(completed, run);
    let detail = get(&router, &format!("/api/factors/{id}/curation")).await;
    assert_eq!(detail["curation"]["manual_override"], "force_keep");
    assert_eq!(
        get(&router, "/api/factors/parent_factor").await["curation"],
        detail["curation"]
    );
    let cleared = api(
        &router,
        Method::PUT,
        overrides,
        Some(json!({"override":null})),
        StatusCode::OK,
    )
    .await;
    assert!(cleared["manual_override"].is_null());
    let pending = api(&router, Method::POST, runs, None, StatusCode::ACCEPTED).await;
    assert_eq!(pending["status"], "queued");
    assert_eq!(pending["mode"], "incremental");
    timeout(Duration::from_secs(10), async {
        loop {
            let run_state = get(
                &router,
                &format!("/api/curation/tasks/{}", pending["task_id"]),
            )
            .await;
            if run_state["status"] == "completed" {
                let result = get(&router, stats).await;
                assert!(result["active_run"].is_null());
                assert_eq!(result["pending_factors"], 0);
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    api(
        &router,
        Method::POST,
        "/api/studies/baseline/seed?wait=true",
        Some(json!({"auto_curate":false,"min_rank_ic_mean":0.01})),
        StatusCode::UNPROCESSABLE_ENTITY,
    )
    .await;
    for body in [None, Some(json!({"auto_curate":false}))] {
        let report = api(
            &router,
            Method::POST,
            "/api/studies/baseline/seed?wait=true",
            body,
            StatusCode::OK,
        )
        .await;
        assert_eq!(report["study_id"], study);
        assert_eq!(report["status"], "completed");
        assert_eq!(report["report"]["synced_count"], 0);
        assert_eq!(report["evaluated_count"], report["candidates_total"]);
    }
    let list = get(&router, &history).await;
    assert_eq!(list.as_array().unwrap().len(), 4);
    assert!(!manager.layout().local_worker_config_path().exists());
    assert_eq!(list[0]["status"], "completed");
    assert_eq!(list[2]["status"], "cancelled");
    api(
        &router,
        Method::POST,
        "/api/studies/unknown/seed",
        None,
        StatusCode::NOT_FOUND,
    )
    .await;
    api(
        &router,
        Method::POST,
        "/api/studies/baseline/seed",
        Some(json!({"auto_curate":"invalid"})),
        StatusCode::UNPROCESSABLE_ENTITY,
    )
    .await;
}

#[tokio::test]
async fn factors_http_filters_sorts_paginates_and_returns_full_detail() {
    let (_dir, manager, router) = study_fixture();
    let study = create_study(&router, "研究").await;
    let (parent, child) = factor_library(&manager);
    let global_all = get(&router, "/api/factors?market=cn_a&sort=id").await;
    let global_ids: Vec<_> = global_all["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| item["factor"]["id"].as_i64().unwrap())
        .collect();
    assert_eq!(global_ids, vec![parent, child]);
    for (query, expected) in [
        ("status=evaluated", vec![parent]),
        ("kind=lgbm", vec![]),
        ("kind=expr&sort=id", vec![parent, child]),
        ("source=manual", vec![child]),
        ("universe=stocks", vec![parent]),
        ("q=PARENT%5Ffactor", vec![parent]),
        ("q=10%25", vec![parent]),
    ] {
        let page = get(&router, &format!("/api/factors?study_id={study}&{query}")).await;
        let ids: Vec<_> = page["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| item["factor"]["id"].as_i64().unwrap())
            .collect();
        assert_eq!(ids, expected, "{query}");
        assert_eq!(page["total"], expected.len());
        assert_eq!(page["universes"], json!(["stocks"]));
        let count = usize::from(query != "kind=lgbm");
        assert_eq!(
            page["status_counts"],
            json!({"total": 2 * count, "draft": count, "evaluated": count, "accepted": 0, "rejected": 0}),
            "{query}"
        );
    }
    let default_page = get(&router, "/api/factors?limit=1").await;
    assert_eq!(default_page["items"][0]["factor"]["id"], parent);
    let page = get(&router, "/api/factors?sort=created_at&limit=1").await;
    assert_eq!(page["items"][0]["factor"]["id"], child);
    let page = get(&router, "/api/factors?sort=ir&limit=1").await;
    assert_eq!(page["items"][0]["factor"]["id"], parent);
    let page = get(&router, "/api/factors?sort=ir&limit=1&offset=1").await;
    assert_eq!(page["items"].as_array().unwrap().len(), 1);
    assert_eq!(page["items"][0]["factor"]["id"], child);
    assert_eq!(page["total"], 2);
    let page = get(&router, "/api/factors?universe=stocks").await;
    assert_eq!(page["items"][0]["eval"]["universe"], "stocks");

    let full = get(&router, &format!("/api/factors/{parent}?study_id={study}")).await;
    assert_eq!(full["factor"]["id"], parent);
    assert_eq!(full["parents"], json!([]));
    assert_eq!(full["children"][0]["id"], child);
    assert_eq!(full["evals"].as_array().unwrap().len(), 2);
    assert_eq!(full["evals"][0]["universe"], "stocks");
    let eval = &full["evals"][0]["detail"];
    assert_eq!(eval["yearly_breakdown"][0]["year"], 2025);
    assert_eq!(eval["yearly_breakdown"][0]["ann_excess_return"], 0.2);
    assert_eq!(eval["quantiles"]["buckets"][4]["label"], "Q5");
    let full = get(&router, &format!("/api/factors/{child}")).await;
    assert_eq!(full["parents"][0]["id"], parent);
    let missing = api(
        &router,
        Method::GET,
        "/api/factors/9999",
        None,
        StatusCode::NOT_FOUND,
    )
    .await;
    assert_eq!(missing["error"]["code"], "not_found");
}

#[tokio::test]
async fn factors_http_updates_metadata_and_rejects_invalid_changes() {
    let (_dir, manager, router) = study_fixture();
    let study = create_study(&router, "研究").await;
    let (parent, child) = factor_library(&manager);
    let child_url = format!("/api/factors/{child}");
    // Global PUT rejects status changes.
    let err = api(
        &router,
        Method::PUT,
        &child_url,
        Some(json!({"status": "accepted"})),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert_eq!(err["error"]["code"], "invalid_request");
    for (body, status, code) in [
        (
            json!({"study_id": study, "status": "accepted"}),
            StatusCode::BAD_REQUEST,
            "invalid_request",
        ),
        (
            json!({"name": "parent_factor"}),
            StatusCode::CONFLICT,
            "conflict",
        ),
    ] {
        let error = api(&router, Method::PUT, &child_url, Some(body), status).await;
        assert_eq!(error["error"]["code"], code);
    }

    let body = json!({
        "study_id": study,
        "status": "accepted",
        "name": "renamed_factor",
        "description": "New description",
        "status_note": "Reviewed",
    });
    let full = api(
        &router,
        Method::PUT,
        "/api/factors/parent_factor",
        Some(body.clone()),
        StatusCode::OK,
    )
    .await;
    assert_eq!(full["factor"]["id"], parent);
    for field in ["status", "name", "description", "status_note"] {
        assert_eq!(full["factor"][field], body[field]);
    }
    assert_eq!(full["children"][0]["id"], child);
    assert_eq!(full["evals"].as_array().unwrap().len(), 2);

    let full = api(
        &router,
        Method::PUT,
        &format!("/api/factors/{parent}"),
        Some(json!({"study_id": study, "name": null, "description": "  \t"})),
        StatusCode::OK,
    )
    .await;
    assert_eq!(full["factor"]["name"], Value::Null);
    assert_eq!(full["factor"]["description"], Value::Null);
    assert_eq!(full["factor"]["status_note"], "Reviewed");
    assert_eq!(full["factor"]["status"], "accepted");
}

#[tokio::test]
async fn mining_settings_apply_to_new_jobs_only() {
    let (_dir, manager, router) = fixture(None);
    let url = "/api/settings/mining";
    let initial = get(&router, url).await;
    assert_eq!(initial["current"], initial["defaults"]);
    let raw = initial["current"]["config_toml"].as_str().unwrap();
    assert!(!raw.contains("api_key"));
    assert!(raw.contains("2024-12-31"));
    let input = json!({
        "config_toml": "[llm]\nbatch_size = 13\n[eval]\nstart_date = '2021-01-01'\nend_date = '2025-01-01'\n[quality_gate]\nmin_ir = 1.5\n[budget]\nmax_total_tokens = 4000\n[window_probe]\nenabled = false",
        "window_secs": 7200
    });
    let saved = api(&router, Method::PUT, url, Some(input), StatusCode::OK).await;
    assert_eq!(get(&router, url).await, saved);
    assert_eq!(initial["defaults"], saved["defaults"]);
    let mut model = manager.store().get_model(1).unwrap().input;
    model.default_batch_size = Some(7);
    manager.store().update_model(1, &model).unwrap();
    let range = create_mining_arena(&router, "defaults_range", "all-stock").await;
    let job = api(
        &router,
        Method::POST,
        "/api/jobs",
        Some(json!({"mining_arena_id":range,"model_id":1,"config_toml":"[llm]","cost_policy":{"max_total_cost":"10"}})),
        StatusCode::ACCEPTED,
    )
    .await;
    assert_eq!(job["window_secs"], 7200);
    assert_eq!(job["max_total_cost"], "10");
    let path = format!("/api/jobs/{}", job["id"]);
    let detail = get(&router, &path).await;
    let read_config = |value: &Value| {
        toml::from_str::<toml::Table>(value["config_toml"].as_str().unwrap()).unwrap()
    };
    let config = read_config(&detail);
    assert_eq!(config["quality_gate"]["min_ir"].as_float(), Some(1.5));
    assert_eq!(config["llm"]["batch_size"].as_integer(), Some(7));
    assert_eq!(config["window_probe"]["enabled"].as_bool(), Some(false));
    assert_eq!(
        config["budget"]["max_total_tokens"].as_integer(),
        Some(4000)
    );
    assert_eq!(
        config["complexity_gate"]["max_ast_nodes"].as_integer(),
        Some(64)
    );
    let legacy_err = api(
        &router,
        Method::POST,
        "/api/jobs",
        Some(json!({"mining_arena_id":range,"model_id":1,"config_toml":"[llm]\nbatch_size=8\n[eval]\nend_date=''\n[gate1_quality]\nmin_ir=0.8\n[budget]\nmax_total_tokens=0\n[window_probe]\nenabled=true", "window_secs":60})),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert!(
        legacy_err.to_string().contains("quality_gate"),
        "expected legacy diagnostic mentioning quality_gate: {legacy_err}"
    );
    let custom = api(&router,Method::POST,"/api/jobs",
        Some(json!({"mining_arena_id":range,"model_id":1,"config_toml":"[llm]\nbatch_size=8\n[eval]\nend_date=''\n[quality_gate]\nmin_ir=0.8\n[budget]\nmax_total_tokens=0\n[window_probe]\nenabled=true", "window_secs":60})),StatusCode::ACCEPTED).await;
    assert_eq!(custom["window_secs"], 60);
    let explicit = read_config(&get(&router, &format!("/api/jobs/{}", custom["id"])).await);
    assert_eq!(explicit["quality_gate"]["min_ir"].as_float(), Some(0.8));
    assert_eq!(explicit["llm"]["batch_size"].as_integer(), Some(8));
    assert_eq!(explicit["window_probe"]["enabled"].as_bool(), Some(true));
    assert_eq!(explicit["eval"]["end_date"].as_str(), Some("2025-01-02"));
    assert!(explicit["budget"].get("max_total_tokens").is_none());
    let restored = api(
        &router,
        Method::PUT,
        url,
        Some(initial["defaults"].clone()),
        StatusCode::OK,
    )
    .await;
    assert_eq!(restored, initial);
    assert_eq!(
        get(&router, &path).await["config_toml"],
        detail["config_toml"]
    );
}

#[tokio::test]
async fn invalid_mining_defaults_do_not_replace_saved_values() {
    let (_dir, _manager, router) = fixture(None);
    let url = "/api/settings/mining";
    let original = get(&router, url).await;
    for (raw, secs) in [
        (
            "[llm]\napi_key='secret'\n[eval]\nstart_date='2020-01-01'",
            3600,
        ),
        (
            "[llm]\n[eval]\nstart_date='2020-01-01'\n[window_probe]\ngrid=[]",
            3600,
        ),
        (
            "[llm]\n[eval]\nstart_date='2020-01-01'\nend_date='2019-01-01'",
            3600,
        ),
        ("[llm]\n[eval]\nstart_date='2020-01-01'", 0),
        (
            "[llm]\n[eval]\nstart_date='2020-01-01'\n[dedup_gate]\nmax_abs_rank_corr=0.05",
            3600,
        ),
    ] {
        api(
            &router,
            Method::PUT,
            url,
            Some(json!({"config_toml":raw,"window_secs":secs})),
            StatusCode::BAD_REQUEST,
        )
        .await;
    }
    assert_eq!(get(&router, url).await, original);
}

async fn create_mining_arena(router: &Router, name: &str, universe: &str) -> i64 {
    let range = api(
        router,
        Method::POST,
        "/api/mining-arenas",
        Some(json!({
            "market": "cn_a",
            "bar_interval": "1d",
            "fee_bps": 0.0,
            "name": name,
            "description": "",
            "universe": universe,
            "benchmark": "000905.SH",
            "min_list_days": 60,
            "neutralize": "sector",
            "exec_price": "open",
            "start_date": "2020-01-02",
            "end_date": "2025-01-02"
        })),
        StatusCode::CREATED,
    )
    .await;
    range["id"].as_i64().unwrap()
}

async fn ensure_default_range(router: &Router) -> i64 {
    let page = get(router, "/api/mining-arenas").await;
    if let Some(id) = page["items"]
        .as_array()
        .and_then(|arr| arr.first())
        .and_then(|item| item["arena"]["id"].as_i64())
    {
        return id;
    }
    create_mining_arena(router, "default_http_range", "all-stock").await
}

async fn submit(router: &Router) -> i64 {
    let range_id = ensure_default_range(router).await;
    let job = api(
        router,
        Method::POST,
        "/api/jobs",
        Some(json!({
            "mining_arena_id": range_id,
            "title": "HTTP mining task",
            "config_toml": "[llm]\nmodel='old-model'\napi_key='never-show-this-key'\n",
            "model_id":1,"cost_policy": { "max_cost_per_factor": "2", "window_secs": 60
            },
        })),
        StatusCode::ACCEPTED,
    )
    .await;
    assert_eq!(job["status"], "queued");
    assert_eq!(job["total_cost"], "0");
    job["id"].as_i64().unwrap()
}

#[tokio::test]
async fn site_settings_allow_control_plane_only() {
    let (_dir, _manager, router) = fixture(None);
    let uri = "/api/settings/site";
    // Legacy max_concurrent_jobs key is rejected by strict deserialization.
    for legacy in [
        json!({"local_enabled":true,"max_concurrent_jobs":5}),
        json!({"max_concurrent_jobs":0}),
        json!({"max_concurrent_jobs":65}),
    ] {
        api(
            &router,
            Method::PUT,
            uri,
            Some(legacy),
            StatusCode::UNPROCESSABLE_ENTITY,
        )
        .await;
    }
    api(
        &router,
        Method::PUT,
        uri,
        Some(json!({"local_enabled":false})),
        StatusCode::OK,
    )
    .await;
    let disabled = get(&router, uri).await;
    assert_eq!(disabled["local_enabled"], false);
    assert!(disabled.get("max_concurrent_jobs").is_none());
    assert!(disabled.get("configured_max_concurrent_jobs").is_none());
    let status = get(&router, "/api/status").await;
    assert_eq!(status["local_enabled"], false);
    assert_eq!(status["max_active_tasks"], 32);
    assert_eq!(
        status["active_tasks"],
        status["running_tasks"].as_u64().unwrap()
            + status["pausing_tasks"].as_u64().unwrap()
            + status["cancelling_tasks"].as_u64().unwrap()
    );
    assert!(status.get("local_max_concurrent_jobs").is_none());
    assert!(status.get("cluster_max_concurrent_jobs").is_none());
    assert!(status.get("max_concurrent_jobs").is_none());
    assert_eq!(status["total_compute_threads"], 0);
    let workers = get(&router, "/api/workers").await;
    assert_eq!(workers["node_count"], 0);
    assert_eq!(workers["nodes"], json!([]));
    api(
        &router,
        Method::PUT,
        uri,
        Some(json!({"local_enabled":true})),
        StatusCode::OK,
    )
    .await;
    let restored = get(&router, uri).await;
    assert_eq!(restored["local_enabled"], true);

    let saved_mem = api(
        &router,
        Method::PUT,
        uri,
        Some(json!({"memory_limit_mb":1024,"field_cache_mb":128,"dedup_panel_cache_mb":128})),
        StatusCode::OK,
    )
    .await;
    assert_eq!(saved_mem["memory_limit_mb"], 1024);
    assert_eq!(saved_mem["defaults"]["memory_limit_mb"], Value::Null);
    let kept_mem = api(
        &router,
        Method::PUT,
        uri,
        Some(json!({"max_active_tasks":16})),
        StatusCode::OK,
    )
    .await;
    assert_eq!(kept_mem["memory_limit_mb"], 1024);
    let cleared_mem = api(
        &router,
        Method::PUT,
        uri,
        Some(json!({"state_version":kept_mem["state_version"],"memory_limit_mb":null})),
        StatusCode::OK,
    )
    .await;
    assert_eq!(cleared_mem["memory_limit_mb"], Value::Null);
    assert_eq!(get(&router, uri).await["memory_limit_mb"], Value::Null);
}

#[tokio::test]
async fn remote_worker_serves_job_between_model_requests() {
    let server = mining::Server::new(0).await;
    let layout = config::resolve(Some(server.path.clone())).unwrap();
    mining::seed_study(
        &FactorService::open_pool_default(layout.db_path()).unwrap(),
        "default",
    );
    let mut cfg = JobsConfig::new(layout);
    cfg.worker.local_enabled = false;
    cfg.qworker_bin = server.dir.path().join("missing-local-worker");
    cfg.worker_server = Some(config::WorkerServerConfig {
        bind: Some("127.0.0.1:0".parse().unwrap()),
        auth_token: Some("secret".into()),
        ..Default::default()
    });
    let manager = JobManager::new(cfg).unwrap();
    let mut provider = manager.store().get_provider("deepseek").unwrap().input;
    provider.endpoint.clone_from(&server.endpoint);
    manager
        .store()
        .update_provider("deepseek", &provider)
        .unwrap();
    let router = build_router(manager.clone(), server.dir.path().join("web"));
    assert_eq!(
        get(&router, "/api/status").await["qworker_available"],
        false
    );
    let (shutdown, rx) = watch::channel(false);
    let scheduler = tokio::spawn({
        let manager = manager.clone();
        async move { manager.run_scheduler(rx).await }
    });
    let addr = timeout(Duration::from_secs(5), async {
        loop {
            if let Some(addr) = manager.cluster_status().worker_server_addr {
                break addr;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let path = server.dir.path().join("remote.toml");
    qsuite_storage::fs::atomic_write_str(&path, &format!("[node]\nmaster='{addr}'\nname='spot'\nauth_token='secret'\n[cas]\ncache_dir='{}'\n[worker]\ncompute_threads=2\n",server.dir.path().join("cache").display())).unwrap();
    let mut worker = tokio::process::Command::new(worker::binary())
        .arg("--config")
        .arg(path)
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let range_id = api(
        &router,
        Method::POST,
        "/api/mining-arenas",
        Some(json!({
            "market": "cn_a",
            "bar_interval": "1d",
            "fee_bps": 0.0,
            "name": "remote_worker_range",
            "description": "",
            "universe": "all-stock",
            "benchmark": "000300.SH",
            "min_list_days": 60,
            "neutralize": "none",
            "exec_price": "open",
            "start_date": "2024-01-05",
            "end_date": "2024-01-24"
        })),
        StatusCode::CREATED,
    )
    .await["id"]
        .as_i64()
        .unwrap();
    let job = api(&router, Method::POST, "/api/jobs", Some(json!({
        "mining_arena_id": range_id,
        "model_id":1,
        "config_toml": mining::CONFIG.replace("[eval]", "[eval]\nend_date = ''").replace("reasoning_effort = \"medium\"", ""),
        "cost_policy":{"max_cost_per_factor":"1","window_secs":3600}
    })), StatusCode::ACCEPTED).await;
    let id = job["id"].as_i64().unwrap();
    assert_eq!(job["active_workers"], json!([]));
    mining::respond(server.request().await.0, &["to_raw_number(volume)"]).await;
    let (_waiting, _) = server.request().await;
    let workers = get(&router, "/api/workers").await;
    let nodes = workers["nodes"].as_array().unwrap();
    assert_eq!(nodes.len(), 1);
    let node = &nodes[0];
    assert_eq!(node["kind"], "remote");
    assert_eq!(node["state"], "active");
    assert_eq!(node["compute_threads"], 2);
    assert!(node["cpu_cores"].as_u64().unwrap() > 0);
    assert_eq!(node["active_batches"], 0);
    assert_eq!(node["active_jobs"], json!([id]));
    assert!(node["active_task_ids"].is_array());
    let status = get(&router, "/api/status").await;
    assert_eq!(status["online_remote_workers"], 1);
    assert_eq!(status["total_compute_threads"], 2);
    assert_eq!(status["qworker_available"], true);
    let detail = format!("/api/jobs/{id}");
    assert_eq!(
        get(&router, "/api/jobs").await[0]["active_workers"],
        json!(["spot"])
    );
    assert_eq!(
        get(&router, &detail).await["active_workers"],
        json!(["spot"])
    );
    worker.kill().await.unwrap();
    timeout(Duration::from_secs(5), async {
        while !manager.cluster_status().workers.is_empty() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let job = get(&router, &detail).await;
    assert_eq!(job["status"], "running");
    assert_eq!(job["active_workers"], json!([]));
    manager.cancel_job(id).unwrap();
    shutdown.send_replace(true);
    timeout(Duration::from_secs(10), scheduler)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn jobs_http_exposes_metrics_incremental_logs_and_running_cancellation() {
    let (_dir, manager, router) = fixture(Some(std::sync::Arc::new(|w| {
        (w.progress)(json!({"event":"run_started","run_id":100,"model":"deepseek-flash"}));
        (w.progress)(
            json!({"event":"round_completed","run_id":100,"round_no":1,"timestamp":"2026-12-07T06:00:00Z","generated":4,"accepted":1,"quality_failed":2,"too_correlated":1,"input_cache_hit_tokens":10,"input_cache_miss_tokens":20,"output_tokens":30,"timing":{"llm_ms":22}}),
        );
        while !w.stop.load(std::sync::atomic::Ordering::Acquire)
            && !w.drain.load(std::sync::atomic::Ordering::Acquire)
        {
            std::thread::sleep(Duration::from_millis(10))
        }
        (w.log)("stopped-via-cancel".into());
        0
    })));
    assert_eq!(
        get(&router, "/api/health").await,
        json!({
            "status": "ok",
            "build_id": qsuite_worker_proto::QSUITE_BUILD_ID,
            "protocol_version": qsuite_worker_proto::PROTOCOL_VERSION,
        })
    );
    let first = submit(&router).await;
    let second = submit(&router).await;
    let page = get(&router, "/api/jobs?status=queued&limit=1&offset=1").await;
    assert_eq!(page.as_array().unwrap().len(), 1);
    assert_eq!(page[0]["id"], first);

    let detail = get(&router, &format!("/api/jobs/{first}")).await;
    let raw = detail["config_toml"].as_str().unwrap();
    assert!(!raw.contains("old-model"));
    assert!(raw.contains("***"));
    assert!(!raw.contains("never-show-this-key"));
    assert_eq!(detail["window"]["window_cost"], "0");

    let queued_cancel = api(
        &router,
        Method::POST,
        &format!("/api/jobs/{second}/cancel"),
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(queued_cancel["status"], "cancelled");
    assert_eq!(queued_cancel["stop_reason"], "user_stopped");

    let (shutdown, receiver) = watch::channel(false);
    let worker = tokio::spawn(async move { manager.run_scheduler(receiver).await });
    let metrics_url = format!("/api/jobs/{first}/metrics");
    let rounds = timeout(Duration::from_secs(5), async {
        loop {
            let metrics = get(&router, &metrics_url).await;
            if !metrics.as_array().unwrap().is_empty() {
                break metrics;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(rounds[0]["quality_failed"], 2);
    assert_eq!(rounds[0]["too_correlated"], 1);
    let detail = get(&router, &format!("/api/jobs/{first}")).await;
    assert_eq!(detail["total_quality_failed"], 2);
    assert_eq!(detail["total_too_correlated"], 1);
    assert_eq!(rounds[0]["pricing_tier"], "peak");
    assert_eq!(rounds[0]["round_cost"], "0.0002804");
    assert_eq!(rounds[0]["input_cache_miss_tokens"], 20);
    assert_eq!(rounds[0]["timing"]["llm_ms"], 22);
    assert_eq!(
        get(
            &router,
            &format!("{metrics_url}?from=2026-12-08T00:00:00Z&limit=1")
        )
        .await,
        json!([])
    );
    assert_eq!(
        get(&router, &format!("{metrics_url}?to=2026-12-07T06:00:00Z")).await,
        rounds
    );

    let status = get(&router, "/api/status").await;
    assert_eq!(status["running_jobs"], 1);
    assert_eq!(status["job_counts"]["cancelled"], 1);
    assert_eq!(status["qworker_available"], true);
    assert_eq!(status["local_enabled"], true);
    assert_eq!(status["max_active_tasks"], 32);
    let log_url = format!("/api/jobs/{first}/logs");
    let head = get(&router, &format!("{log_url}?offset=0&limit=20")).await;
    assert_eq!(head["next_offset"], 20);
    assert_eq!(head["eof"], false);
    let tail = get(&router, &format!("{log_url}?offset=20&limit=65536")).await;
    assert!(
        tail["content"]
            .as_str()
            .unwrap()
            .contains("round_completed")
    );
    assert_eq!(tail["eof"], true);

    let cancel_url = format!("/api/jobs/{first}/cancel");
    api(&router, Method::POST, &cancel_url, None, StatusCode::OK).await;
    timeout(Duration::from_secs(5), async {
        loop {
            let job = get(&router, &format!("/api/jobs/{first}")).await;
            if job["status"] == "cancelled" {
                assert_eq!(job["stop_reason"], "user_stopped");
                assert_eq!(job["total_accepted"], 1);
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let log = get(&router, &log_url).await;
    assert!(
        log["content"]
            .as_str()
            .unwrap()
            .contains("stopped-via-cancel")
    );
    let error = api(
        &router,
        Method::POST,
        &cancel_url,
        None,
        StatusCode::CONFLICT,
    )
    .await;
    assert_eq!(error["error"]["code"], "conflict");
    shutdown.send_replace(true);
    timeout(Duration::from_secs(5), worker)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn jobs_http_lists_conversations_for_historical_and_current_runs() {
    let (_dir, manager, router) = study_fixture();
    create_study(&router, "对话记录").await;
    let job_id = submit(&router).await;
    let url = format!("/api/jobs/{job_id}/conversations");
    assert_eq!(
        get(&router, &url).await,
        json!({"job_id": job_id, "runs": []})
    );

    let store = FactorService::open_pool_default(manager.layout().db_path()).unwrap();
    let create_run = |model| {
        store
            .create_mining_run_in_arena(
                1,
                CreateMiningRunInput {
                    model,
                    endpoint: "http://localhost",
                    config_hash: "hash",
                    config_toml: "",
                },
            )
            .unwrap()
    };
    let legacy = create_run("legacy-model");
    let current = create_run("current-model");
    let record = |seq, role, content| {
        let assistant = role == MiningMessageRole::Assistant;
        store
            .record_mining_message(CreateMiningMessageInput {
                run_id: current.id,
                round_no: usize::from(assistant),
                seq,
                role,
                content,
                reasoning_content: assistant.then_some("raw reasoning"),
                parse_error: assistant.then_some("malformed JSON"),
                prompt_tokens: assistant.then_some(12),
                cached_tokens: assistant.then_some(4),
                completion_tokens: assistant.then_some(3),
                llm_ms: assistant.then_some(22),
            })
            .unwrap()
    };
    let answer = record(3, MiningMessageRole::Assistant, " raw completion\n");
    let system = record(1, MiningMessageRole::System, "system prompt");
    let opening = record(2, MiningMessageRole::User, "opening prompt");

    let db = Connection::open(manager.layout().db_path()).unwrap();
    db.execute(
        "UPDATE mining_runs SET status = 'completed' WHERE id = ?1",
        [legacy.id],
    )
    .unwrap();
    db.execute(
        "UPDATE jobs SET waves_completed = 2, current_run_id = ?2 WHERE task_id = ?1",
        params![job_id, current.id],
    )
    .unwrap();
    let record_metric = |wave_no: u64, run_id: i64, round_no: u64| {
        db.execute(
            "INSERT INTO mining_round_metrics (
                job_id, wave_no, run_id, round_no, recorded_at, generated, accepted, quality_failed,
                too_correlated, hash_dup, rejected_syntax, input_cache_hit_tokens, input_cache_miss_tokens,
                output_tokens, pricing_tier, round_cost, currency, active_ms, timing_json
            ) VALUES (?1, ?2, ?3, ?4, '2026-12-07T06:00:00Z', 0, 0, 0, 0, 0, 0,
                0, 0, 0, 'peak', '0', 'CNY', 0, '{}')",
            params![job_id, wave_no, run_id, round_no],
        ).unwrap();
    };
    let missing_id = current.id + 1;
    record_metric(2, missing_id, 1);
    record_metric(1, legacy.id, 1);
    record_metric(1, legacy.id, 2);

    let expected = json!({"job_id": job_id, "runs": [
        {"wave_no": 1, "run_id": legacy.id, "model": legacy.model, "status": "completed",
         "started_at": legacy.started_at, "messages": []},
        {"wave_no": 2, "run_id": missing_id, "model": null, "status": null,
         "started_at": null, "messages": []},
        {"wave_no": 3, "run_id": current.id, "model": current.model, "status": "running",
         "started_at": current.started_at, "messages": [system, opening, answer]},
    ]});
    assert_eq!(get(&router, &url).await, expected);
    record_metric(3, current.id, 1);
    assert_eq!(get(&router, &url).await, expected);
}

#[tokio::test]
async fn jobs_http_returns_not_found_for_unknown_conversation_job() {
    let (_dir, _, router) = fixture(None);
    let error = api(
        &router,
        Method::GET,
        "/api/jobs/999/conversations",
        None,
        StatusCode::NOT_FOUND,
    )
    .await;
    assert_eq!(error["error"]["code"], "not_found");
}

struct MockProvider(String);

impl LlmProvider for MockProvider {
    fn complete(&self, _: &str, _: &str) -> Result<CompletionResponse, LlmError> {
        Ok(CompletionResponse {
            content: self.0.clone(),
            reasoning_content: None,
            usage: TokenUsage::default(),
        })
    }
}

#[tokio::test]
async fn status_reports_storage_even_when_a_disk_probe_fails() {
    let (_dir, manager, router) = fixture(None);
    let layout = manager.layout();
    let status = get(&router, "/api/status").await;
    let storage = &status["storage"];
    assert_eq!(storage["home_dir"], json!(layout.home_dir));
    assert_eq!(storage["home_source"], "config");
    assert_eq!(storage["config_path"], json!(layout.config_path));
    assert_eq!(storage["config_source"], "cli");
    assert_eq!(storage["backup_dir"], json!(layout.backup_dir));
    assert_eq!(storage["backup_source"], "config");
    assert_eq!(storage["db_path"], json!(layout.db_path()));
    assert_eq!(storage["market_dir"], json!(layout.market_dir()));
    assert_eq!(storage["market_source"], "config");
    assert_eq!(storage["market_read_only"], true);
    assert!(!layout.market_dir.exists());
    assert_eq!(storage["blobs_dir"], json!(layout.blobs_dir()));
    assert!(storage.get("jobs_dir").is_none());
    assert!(storage.get("artifacts_dir").is_none());
    assert_eq!(storage["log_dir"], json!(layout.log_dir));
    assert_eq!(storage["log_source"], "derived");
    assert_eq!(storage["cache_dir"], json!(layout.cache_dir));
    assert_eq!(storage["cache_source"], "derived");
    assert!(storage["home_total_bytes"].as_u64().unwrap() > 0);
    assert!(storage["home_free_bytes"].as_u64().is_some());
    assert!(storage["home_free_percent"].as_u64().is_some());
    assert!(storage["backup_free_bytes"].as_u64().is_some());
    assert!(storage["db_size_bytes"].as_u64().unwrap() > 0);
    assert!(storage["wal_size_bytes"].as_u64().is_some());
    assert_eq!(storage.get("last_backup_at"), Some(&Value::Null));
    assert_eq!(storage.get("last_quick_check_at"), Some(&Value::Null));
    assert_eq!(storage["active_alerts"], json!([]));

    fs::rename(
        &layout.backup_dir,
        layout.backup_dir.with_extension("moved"),
    )
    .unwrap();
    let status = get(&router, "/api/status").await;
    let storage = &status["storage"];
    assert_eq!(storage["backup_dir"], json!(layout.backup_dir));
    assert_eq!(storage.get("backup_free_bytes"), Some(&Value::Null));
    assert!(storage["home_free_bytes"].as_u64().is_some());
    assert!(storage["db_size_bytes"].as_u64().unwrap() > 0);
}

#[tokio::test]
async fn status_reports_manual_backups_and_pending_storage_alerts() {
    let (dir, manager, router) = fixture(None);
    let now = "2026-12-06T19:15:00Z".parse::<DateTime<Utc>>().unwrap();
    let destination = dir.path().join("manual.db");
    backup_now(
        manager.layout(),
        &StorageSettings::default(),
        now,
        Some(&destination),
    )
    .unwrap();
    assert!(
        manager
            .store()
            .maintenance_timestamps()
            .unwrap()
            .last_backup_at
            .is_none()
    );
    let settings = StorageSettings {
        disk_warn_free_bytes: 1024 * 1024,
        disk_warn_free_percent: 1,
        ..StorageSettings::default()
    };
    backup_now(manager.layout(), &settings, now, None).unwrap();
    manager
        .store()
        .upsert_storage_alert(
            "disk_low_space",
            "Low disk space",
            "Backup volume is below the threshold",
            r#"{"free_bytes":12}"#,
        )
        .unwrap();

    let status = get(&router, "/api/status").await;
    assert_eq!(status["storage"]["last_backup_at"], json!(now));
    assert_eq!(status["pending_maintenance_events"], 1);
    assert_eq!(status["pending_pricing_changes"], 0);
    let active = status["storage"]["active_alerts"].as_array().unwrap();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0]["event_type"], "disk_low_space");
    assert_eq!(active[0]["status"], "pending");

    manager
        .store()
        .resolve_storage_alert("disk_low_space", "Backup volume recovered")
        .unwrap();
    let status = get(&router, "/api/status").await;
    assert_eq!(status["pending_maintenance_events"], 0);
    assert_eq!(status["storage"]["active_alerts"], json!([]));
}

#[tokio::test]
async fn storage_alert_confirmation_closes_only_the_current_occurrence() {
    let (_dir, manager, router) = fixture(None);
    let events = "/api/maintenance/events";
    for kind in [
        "disk_low_space",
        "backup_failed",
        "db_integrity_error",
        "storage_alert",
    ] {
        let report = || {
            manager
                .store()
                .upsert_storage_alert(kind, "Alert", "First\nSecond", "{}")
                .unwrap();
        };
        report();
        let pending = get(&router, &format!("{events}?status=pending")).await;
        assert_eq!(pending[0]["summary"], "First\nSecond");
        let id = pending[0]["id"].as_i64().unwrap();
        api(
            &router,
            Method::POST,
            &format!("{events}/{id}/reject"),
            None,
            StatusCode::CONFLICT,
        )
        .await;
        let approve = format!("{events}/{id}/approve");
        let closed = api(&router, Method::POST, &approve, None, StatusCode::OK).await;
        assert_eq!(closed["status"], "resolved");
        assert!(closed["resolved_at"].is_string());
        assert_eq!(closed["resolution_note"], "Manually acknowledged");
        let status = get(&router, "/api/status").await;
        assert_eq!(status["pending_maintenance_events"], 0);
        assert_eq!(status["storage"]["active_alerts"], json!([]));
        assert_eq!(
            get(&router, &format!("{events}?status=pending")).await,
            json!([])
        );

        report();
        report();
        api(&router, Method::POST, &approve, None, StatusCode::CONFLICT).await;
        let status = get(&router, "/api/status").await;
        assert_eq!(status["pending_maintenance_events"], 1);
        let active = status["storage"]["active_alerts"].as_array().unwrap();
        assert_eq!(active.len(), 1);
        assert!(active[0]["id"].as_i64().unwrap() > id);
        manager
            .store()
            .resolve_storage_alert(kind, "Recovered")
            .unwrap();
        let history = get(&router, &format!("{events}?status=resolved")).await;
        assert_eq!(history[0]["resolution_note"], "Recovered");
        assert_eq!(history[1], closed);
    }
}

#[tokio::test]
async fn archived_gzip_logs_preserve_http_byte_offsets() {
    let (_dir, manager, router) = fixture(None);
    let job_id = submit(&router).await;
    let cancelled = manager.cancel_job(job_id).unwrap();
    let finished_at = cancelled
        .finished_at
        .unwrap()
        .parse::<DateTime<Utc>>()
        .unwrap();
    let log_path = manager.layout().task_log_path(job_id);
    fs::create_dir_all(log_path.parent().unwrap()).unwrap();
    let content = "first\n终态日志\nlast\n";
    fs::write(&log_path, content).unwrap();
    let url = format!("/api/jobs/{job_id}/logs");
    let before = get(&router, &format!("{url}?offset=6&limit=2")).await;

    let report = maintain_job_logs(
        manager.store(),
        manager.layout(),
        &StorageSettings::default(),
        finished_at + TimeDelta::days(4),
        false,
    )
    .unwrap();
    assert_eq!(report.compressed_logs, 1);
    assert!(report.failures.is_empty());
    assert!(!log_path.exists());
    assert!(log_path.with_extension("log.gz").is_file());
    let after = get(&router, &format!("{url}?offset=6&limit=2")).await;
    assert_eq!(after, before);
    assert_eq!(after["content"], "终");
    assert_eq!(after["offset"], 6);
    assert_eq!(after["next_offset"], 9);
    assert_eq!(after["file_size"], content.len());
    assert_eq!(after["eof"], false);
    let tail = get(&router, &format!("{url}?offset=9")).await;
    assert_eq!(tail["content"], "态日志\nlast\n");
    assert_eq!(tail["eof"], true);
}

#[tokio::test]
async fn pricing_parser_settings_and_hot_loaded_provider_keys() {
    let (dir, manager, router) = fixture(None);
    manager.store().delete_provider("codex").unwrap();
    let settings = "/api/settings/pricing-parser";
    assert_eq!(get(&router, settings).await, json!({"model_id":null}));
    for body in [json!({"model_id":1}), json!({"model_id":null})] {
        assert_eq!(
            api(
                &router,
                Method::PUT,
                settings,
                Some(body.clone()),
                StatusCode::OK
            )
            .await,
            body
        );
        assert_eq!(get(&router, settings).await, body);
    }
    let url = "/api/llm/providers";
    fn find(providers: &Value, id: &str) -> Value {
        providers
            .as_array()
            .unwrap()
            .iter()
            .find(|p| p["id"] == id)
            .unwrap()
            .clone()
    }
    assert_eq!(
        find(&get(&router, url).await, "deepseek")["api_key_configured"],
        false
    );
    let binary = dir.path().join("mock-codex");
    fs::write(
        &binary,
        r#"#!/bin/sh
[ "$*" = "login status" ] || exit 1
echo 'Logged in with ChatGPT' >&2
"#,
    )
    .unwrap();
    fs::set_permissions(&binary, fs::Permissions::from_mode(0o700)).unwrap();
    let mut cli = json!({"id":"codex","protocol":"codex_cli","name":"CLI","endpoint":binary});
    api(
        &router,
        Method::POST,
        url,
        Some(cli.clone()),
        StatusCode::CREATED,
    )
    .await;
    let status = find(&get(&router, url).await, "codex");
    assert_eq!(status["api_key_configured"], true);
    assert_eq!(status["api_key_masked"], "Logged in with ChatGPT");
    cli["endpoint"] = json!(dir.path().join("missing"));
    let cli_path = "/api/llm/providers/codex";
    api(&router, Method::PUT, cli_path, Some(cli), StatusCode::OK).await;
    let status = find(&get(&router, url).await, "codex");
    assert_eq!(status["api_key_configured"], false);
    assert_eq!(status["api_key_masked"], "未安装 CLI");
    api(&router, Method::DELETE, cli_path, None, StatusCode::OK).await;
    fs::write(
        dir.path().join("qsuited.toml"),
        "[llm.api_keys]\ndeepseek='sk-private-1234'",
    )
    .unwrap();
    let providers = get(&router, url).await;
    assert_eq!(find(&providers, "deepseek")["api_key_configured"], true);
    assert_eq!(find(&providers, "deepseek")["api_key_masked"], "****1234");
    assert!(!providers.to_string().contains("private"));
    let mut provider = json!({"id":"other","name":"Other","endpoint":"https://other.test/v1","protocol":"openai_compat"});
    api(
        &router,
        Method::POST,
        url,
        Some(provider.clone()),
        StatusCode::CREATED,
    )
    .await;
    provider["name"] = json!("Renamed");
    let path = format!("{url}/other");
    assert_eq!(
        api(&router, Method::PUT, &path, Some(provider), StatusCode::OK).await["name"],
        "Renamed"
    );
    api(&router, Method::DELETE, &path, None, StatusCode::OK).await;
    api(
        &router,
        Method::DELETE,
        "/api/llm/providers/deepseek",
        None,
        StatusCode::BAD_REQUEST,
    )
    .await;
}

#[tokio::test]
async fn pricing_crud_and_maintenance_endpoints() {
    let (_dir, manager, router) = fixture(None);
    let source_url = "/api/pricing/sources";
    let sources = get(&router, source_url).await;
    let default_id = sources[0]["id"].as_i64().unwrap();
    let sync_url = format!("{source_url}/{default_id}/sync");
    api(&router, Method::POST, &sync_url, None, StatusCode::CONFLICT).await;

    let mut source = json!({"provider_id":"deepseek","name":"Test source", "url":"https://pricing.example.test/page"});
    let created = api(
        &router,
        Method::POST,
        source_url,
        Some(source.clone()),
        StatusCode::CREATED,
    )
    .await;
    assert_eq!(created["sync_interval_secs"], 86400);
    let custom_url = format!("{source_url}/{}", created["id"]);
    source["name"] = json!("Edited source");
    source["auto_sync_enabled"] = json!(true);
    let updated = api(
        &router,
        Method::PUT,
        &custom_url,
        Some(source),
        StatusCode::OK,
    )
    .await;
    assert_eq!(get(&router, &custom_url).await, updated);
    api(&router, Method::DELETE, &custom_url, None, StatusCode::OK).await;
    api(
        &router,
        Method::GET,
        &custom_url,
        None,
        StatusCode::NOT_FOUND,
    )
    .await;

    let models_url = "/api/llm/models";
    assert_eq!(get(&router, models_url).await.as_array().unwrap().len(), 6);
    let mut model = json!({
        "provider_id":"deepseek","api_model":"manual","schedule":{"model":"ignored",
        "default_tier":{"input_cache_hit_per_1m":"0.02","input_cache_miss_per_1m":"1","output_per_1m":"4"}}
    });
    let created = api(
        &router,
        Method::POST,
        models_url,
        Some(model.clone()),
        StatusCode::CREATED,
    )
    .await;
    assert_eq!(created["schedule"]["currency"], "CNY");
    assert_eq!(created["pricing_source_id"], Value::Null);
    let model_url = format!("{models_url}/{}", created["id"]);
    model["schedule"]["default_tier"]["output_per_1m"] = json!("5");
    let edited = api(
        &router,
        Method::PUT,
        &model_url,
        Some(model),
        StatusCode::OK,
    )
    .await;
    assert_eq!(get(&router, &model_url).await, edited);
    assert_eq!(edited["schedule"]["default_tier"]["output_per_1m"], "5");
    api(&router, Method::DELETE, &model_url, None, StatusCode::OK).await;
    api(
        &router,
        Method::GET,
        &model_url,
        None,
        StatusCode::NOT_FOUND,
    )
    .await;

    let mut schedules = serde_json::to_value(default_deepseek_schedules()).unwrap();
    schedules[0]["default_tier"]["output_per_1m"] = json!("6.00");
    let check = |models: &Value| {
        manager
            .sync_pricing_source_with_fetcher(
                default_id,
                |_, _| Ok("offline price page".into()),
                &MockProvider(models.to_string()),
            )
            .unwrap()
    };
    let event = check(&schedules);
    let events_url = "/api/maintenance/events";
    let pending = get(&router, &format!("{events_url}?status=pending&limit=2")).await;
    assert_eq!(pending[0]["id"], event.id);
    assert_eq!(
        pending[0]["payload"]["diffs"][0]["field"],
        "default_tier.output_per_1m"
    );
    let current_status = get(&router, "/api/status").await;
    assert_eq!(current_status["pending_maintenance_events"], 1);
    assert_eq!(current_status["pending_pricing_changes"], 1);
    let approved = api(
        &router,
        Method::POST,
        &format!("{events_url}/{}/approve", event.id),
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(approved["status"], "approved");
    let flash_url = format!("{models_url}/1");
    assert_eq!(
        get(&router, &flash_url).await["schedule"]["default_tier"]["output_per_1m"],
        "6.00"
    );
    schedules[0]["default_tier"]["output_per_1m"] = json!("7");
    let event = check(&schedules);
    let rejected = api(
        &router,
        Method::POST,
        &format!("{events_url}/{}/reject", event.id),
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(rejected["status"], "rejected");
    assert_eq!(
        get(&router, &flash_url).await["schedule"]["default_tier"]["output_per_1m"],
        "6.00"
    );
    let final_status = get(&router, "/api/status").await;
    assert_eq!(final_status["pending_maintenance_events"], 0);
    assert_eq!(final_status["pending_pricing_changes"], 0);
}

#[tokio::test]
async fn static_spa_fallback_setup_hint_and_json_api_errors() {
    let (dir, _manager, router) = fixture(None);
    let (status, mime, text) = request(&router, Method::GET, "/maintenance", None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(mime.starts_with("text/html"));
    assert!(text.contains("web/dist"));
    let web = dir.path().join("web");
    fs::create_dir(&web).unwrap();
    fs::write(web.join("index.html"), "<h1>QSuite console</h1>").unwrap();
    fs::write(web.join("app.js"), "console.log('offline');").unwrap();
    let (status, mime, text) = request(&router, Method::GET, "/pricing/edit", None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(mime.starts_with("text/html"));
    assert_eq!(text, "<h1>QSuite console</h1>");
    let (status, _, text) = request(&router, Method::GET, "/app.js", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(text, "console.log('offline');");

    for path in ["/", "/index.html", "/pricing/edit"] {
        let response = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri(path)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get("cache-control")
                .and_then(|v| v.to_str().ok()),
            Some("no-cache"),
            "expected Cache-Control: no-cache for {path}"
        );
    }
    let asset = router
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/app.js")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_ne!(
        asset
            .headers()
            .get("cache-control")
            .and_then(|v| v.to_str().ok()),
        Some("no-cache")
    );

    for (method, uri, status, code) in [
        (
            Method::GET,
            "/api/unknown",
            StatusCode::NOT_FOUND,
            "not_found",
        ),
        (
            Method::GET,
            "/api/jobs/not-a-number",
            StatusCode::BAD_REQUEST,
            "invalid_path",
        ),
        (
            Method::GET,
            "/api/jobs?status=unknown",
            StatusCode::BAD_REQUEST,
            "invalid_query",
        ),
        (
            Method::POST,
            "/api/health",
            StatusCode::METHOD_NOT_ALLOWED,
            "method_not_allowed",
        ),
    ] {
        let error = api(&router, method, uri, None, status).await;
        assert_eq!(error["error"]["code"], code);
    }
}

#[tokio::test]
async fn jobs_http_updates_cost_policy_only_for_active_jobs() {
    let (_dir, _manager, router) = fixture(None);
    let job_id = submit(&router).await;
    let policy_url = format!("/api/jobs/{job_id}/cost-policy");

    let updated = api(
        &router,
        Method::PUT,
        &policy_url,
        Some(json!({
            "max_cost_per_factor": "8.50",
            "window_secs": 5400,
            "max_total_cost": "120.00"
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(updated["max_cost_per_factor"], "8.50");
    assert_eq!(updated["window_secs"], 5400);
    assert_eq!(updated["max_total_cost"], "120.00");

    let cleared = api(
        &router,
        Method::PUT,
        &policy_url,
        Some(json!({
            "max_cost_per_factor": "10",
            "window_secs": 3600,
            "max_total_cost": null
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(cleared["max_cost_per_factor"], "10");
    assert!(cleared["max_total_cost"].is_null());

    for policy in [
        json!({"max_cost_per_factor": null, "window_secs": 3600}),
        json!({"window_secs": 3600}),
    ] {
        let unlimited = api(
            &router,
            Method::PUT,
            &policy_url,
            Some(policy),
            StatusCode::OK,
        )
        .await;
        assert_eq!(unlimited.get("max_cost_per_factor"), Some(&json!(null)));
    }

    api(
        &router,
        Method::PUT,
        &policy_url,
        Some(json!({
            "max_cost_per_factor": "0",
            "window_secs": 3600
        })),
        StatusCode::BAD_REQUEST,
    )
    .await;

    api(
        &router,
        Method::POST,
        &format!("/api/jobs/{job_id}/cancel"),
        None,
        StatusCode::OK,
    )
    .await;

    let conflict = api(
        &router,
        Method::PUT,
        &policy_url,
        Some(json!({
            "max_cost_per_factor": "12",
            "window_secs": 3600
        })),
        StatusCode::CONFLICT,
    )
    .await;
    assert_eq!(conflict["error"]["code"], "conflict");
}

#[tokio::test]
async fn study_workflow_scopes_jobs_and_locks_mining_after_advance() {
    let (_dir, manager, router) = study_fixture();
    let templates = get(&router, "/api/study-templates").await;
    assert_eq!(templates.as_array().unwrap().len(), 4);
    assert_eq!(templates[0]["key"], "standard_2seg");
    assert_eq!(templates[0]["is_default"], true);
    let id = create_study(&router, "课题甲").await;
    let other = create_study(&router, "课题乙").await;
    let page = get(&router, "/api/studies?status=active").await;
    assert_eq!(page["status_counts"]["active"], 2);
    assert_eq!(page["items"].as_array().unwrap().len(), 2);
    let url = format!("/api/studies/{id}");
    assert_eq!(get(&router, &url).await["study"]["current_segment_seq"], 1);
    let (factor, _) = factor_library(&manager);
    let other_url = format!("/api/studies/{other}/set-default");
    api(&router, Method::POST, &other_url, None, StatusCode::OK).await;
    let _other_job = submit(&router).await;
    let factor_url = format!("/api/factors/{factor}?study_id={id}");
    let updated = api(
        &router,
        Method::PUT,
        &factor_url,
        Some(json!({"study_id":other,"status":"accepted"})),
        StatusCode::OK,
    )
    .await;
    assert_eq!(updated["factor"]["status"], "accepted");
    let range_a = create_mining_arena(&router, "http_range_a", "000905.SH").await;
    let range_b = create_mining_arena(&router, "http_range_b", "000905.SH").await;
    let other_job = api(
        &router,
        Method::POST,
        "/api/jobs",
        Some(json!({"mining_arena_id":range_b,"model_id":1,"config_toml":"[llm]","cost_policy":{"window_secs":60}})),
        StatusCode::ACCEPTED,
    )
    .await["id"]
        .as_i64()
        .unwrap();
    let body = json!({"mining_arena_id":range_a,"model_id":1,"config_toml":"[llm]","cost_policy":{"window_secs":60}});
    let job = api(
        &router,
        Method::POST,
        "/api/jobs",
        Some(body.clone()),
        StatusCode::ACCEPTED,
    )
    .await;
    assert_eq!(job["mining_arena_id"], range_a);
    let job_url = format!("/api/jobs/{}", job["id"]);
    let snapshot = get(&router, &job_url).await;
    let config = snapshot["config_toml"]
        .as_str()
        .unwrap()
        .parse::<toml::Table>()
        .unwrap();
    assert_eq!(config["eval"]["start_date"].as_str(), Some("2020-01-02"));
    assert_eq!(config["eval"]["end_date"].as_str(), Some("2025-01-02"));
    assert_eq!(config["eval"]["universe"].as_str(), Some("000905.SH"));
    assert_eq!(
        get(&router, &format!("/api/jobs?mining_arena_id={range_a}")).await[0]["id"],
        job["id"]
    );
    let other_jobs = get(&router, &format!("/api/jobs?mining_arena_id={range_b}")).await;
    assert_eq!(other_jobs.as_array().unwrap().len(), 1);
    assert_eq!(other_jobs[0]["id"], other_job);
    // Archiving range_a cancels range_a's job without affecting range_b's job.
    api(
        &router,
        Method::PUT,
        &format!("/api/mining-arenas/{range_a}"),
        Some(json!({"status": "archived"})),
        StatusCode::OK,
    )
    .await;
    assert_eq!(get(&router, &job_url).await["status"], "cancelled");
    assert_eq!(
        get(&router, &format!("/api/jobs/{other_job}")).await["status"],
        "queued"
    );
    api(
        &router,
        Method::POST,
        "/api/jobs",
        Some(body),
        StatusCode::CONFLICT,
    )
    .await;
    let advanced = api(
        &router,
        Method::POST,
        &format!("{url}/advance"),
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(advanced["study"]["current_segment_seq"], 2);
    api(
        &router,
        Method::POST,
        &format!("{url}/seed"),
        None,
        StatusCode::CONFLICT,
    )
    .await;
    let renamed = api(
        &router,
        Method::PUT,
        &format!("/api/factors/{factor}"),
        Some(json!({"study_id":id,"name":"locked_factor"})),
        StatusCode::OK,
    )
    .await;
    assert_eq!(renamed["factor"]["name"], "locked_factor");
    api(
        &router,
        Method::PUT,
        &factor_url,
        Some(json!({"status":"rejected"})),
        StatusCode::CONFLICT,
    )
    .await;
    let page_url = format!("/api/factors?study_id={id}&kind=expr&sort=id");
    let page = get(&router, &page_url).await;
    let evals = &page["items"][0]["segment_history"];
    assert_eq!(evals.as_array().unwrap().len(), 1);
    assert_eq!(evals[0]["segment_seq"], 1);
    assert_eq!(get(&router, &factor_url).await["segment_history"], *evals);
    let second = get(&router, &format!("{page_url}&segment_seq=2")).await;
    assert!(second["items"][0]["eval"].is_null());
    api(
        &router,
        Method::GET,
        &format!("{page_url}&segment_seq=3"),
        None,
        StatusCode::CONFLICT,
    )
    .await;
}

#[tokio::test]
async fn advancing_past_the_final_segment_keeps_mining_queued() {
    let (_dir, _manager, router) = study_fixture();
    let study = api(
        &router,
        Method::POST,
        "/api/studies",
        Some(json!({
            "name":"single","universe":"000905.SH","neutralize":"sector","set_default":true,
            "segments":[{"name":"训练","start_date":"2020-01-02","end_date":"2025-01-02"}],
            "phases":[{"phase_kind":"factor_screening","segment_seq":1}]
        })),
        StatusCode::CREATED,
    )
    .await;
    let job = submit(&router).await;
    let error = api(
        &router,
        Method::POST,
        &format!("/api/studies/{}/advance", study["id"]),
        None,
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert_eq!(error["error"]["code"], "invalid_request");
    assert_eq!(
        error["error"]["message"],
        "already at final segment; mark study completed instead"
    );
    let queued = get(&router, &format!("/api/jobs/{job}")).await;
    assert_eq!(queued["mining_arena_id"], 1);
    assert_eq!(queued["status"], "queued");
    assert!(queued["stop_reason"].is_null());
}

#[tokio::test]
async fn failed_job_cancellation_rolls_back_study_transitions() {
    let (_dir, manager, router) = study_fixture();
    let range = create_mining_arena(&router, "rollback_range", "000905.SH").await;
    let url = format!("/api/mining-arenas/{range}");
    let job = api(
        &router,
        Method::POST,
        "/api/jobs",
        Some(json!({"mining_arena_id":range,"model_id":1,"config_toml":"[llm]","cost_policy":{"window_secs":60}})),
        StatusCode::ACCEPTED,
    )
    .await["id"]
        .as_i64()
        .unwrap();
    manager
        .db_pool()
        .with_writer(|db| {
            db.execute_batch(
                "CREATE TEMP TRIGGER reject_cancel BEFORE UPDATE OF stop_reason ON tasks
                 WHEN NEW.stop_reason='arena_archived'
                 BEGIN SELECT RAISE(ABORT, 'cancellation failed'); END;",
            )
        })
        .unwrap();
    api(
        &router,
        Method::PUT,
        &url,
        Some(json!({"status":"archived"})),
        StatusCode::INTERNAL_SERVER_ERROR,
    )
    .await;
    let detail = get(&router, &url).await;
    assert_eq!(detail["arena"]["status"], "active");
    assert_eq!(
        get(&router, &format!("/api/jobs/{job}")).await["status"],
        "queued"
    );
}

#[tokio::test]
async fn voiding_study_cancels_its_jobs() {
    let (_dir, _manager, router) = study_fixture();
    create_study(&router, "甲").await;
    let id = create_study(&router, "乙").await;
    let url = format!("/api/studies/{id}");
    let detail = api(
        &router,
        Method::POST,
        &format!("{url}/set-default"),
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(detail["study"]["is_default"], true);
    let job = submit(&router).await;
    let detail = api(
        &router,
        Method::PUT,
        &url,
        Some(json!({"status":"voided"})),
        StatusCode::OK,
    )
    .await;
    assert_eq!(detail["study"]["status"], "voided");
    let void_f = api(
        &router,
        Method::POST,
        "/api/factors",
        Some(json!({"toml":"[steps]\noutput='close'"})),
        StatusCode::CREATED,
    )
    .await;
    api(
        &router,
        Method::POST,
        &format!("{url}/factors"),
        Some(json!({"factor": void_f["id"].as_i64().unwrap().to_string()})),
        StatusCode::CONFLICT,
    )
    .await;
    api(
        &router,
        Method::POST,
        &format!("{url}/factor-evals"),
        Some(json!({"factor":"1"})),
        StatusCode::CONFLICT,
    )
    .await;
    // Global mining job is decoupled from study lifecycle and stays queued.
    assert_eq!(
        get(&router, &format!("/api/jobs/{job}")).await["status"],
        "queued"
    );
}

#[tokio::test]
async fn put_study_fee_bps_enforces_bounds_and_draft_lock() {
    let (_dir, _manager, router) = study_fixture();
    let id = create_study(&router, "fee_http_study").await;
    let url = format!("/api/studies/{id}");

    // Draft study accepts valid integer and decimal fee_bps updates.
    let updated = api(
        &router,
        Method::PUT,
        &url,
        Some(json!({"fee_bps": 15})),
        StatusCode::OK,
    )
    .await;
    assert_eq!(updated["study"]["fee_bps"], 15.0);
    assert_eq!(updated["is_draft"], true);

    let updated = api(
        &router,
        Method::PUT,
        &url,
        Some(json!({"fee_bps": 7.5})),
        StatusCode::OK,
    )
    .await;
    assert_eq!(updated["study"]["fee_bps"], 7.5);

    // Out-of-bounds fee_bps returns 400 invalid_request.
    for bad_fee in [-1.0, 500.5] {
        let err = api(
            &router,
            Method::PUT,
            &url,
            Some(json!({"fee_bps": bad_fee})),
            StatusCode::BAD_REQUEST,
        )
        .await;
        assert_eq!(err["error"]["code"], "invalid_request");
        assert_eq!(
            err["error"]["message"],
            "fee_bps must be finite and within 0..=500"
        );
    }

    // Attaching a factor exits draft mode; subsequent fee_bps update returns 409 conflict.
    let factor = api(
        &router,
        Method::POST,
        "/api/factors",
        Some(json!({"toml": "[steps]\noutput='close'"})),
        StatusCode::CREATED,
    )
    .await;
    api(
        &router,
        Method::POST,
        &format!("{url}/factors"),
        Some(json!({"factor": factor["id"].as_i64().unwrap().to_string()})),
        StatusCode::CREATED,
    )
    .await;
    assert_eq!(get(&router, &url).await["is_draft"], false);

    let locked = api(
        &router,
        Method::PUT,
        &url,
        Some(json!({"fee_bps": 10.0})),
        StatusCode::CONFLICT,
    )
    .await;
    assert_eq!(locked["error"]["code"], "conflict");
    assert_eq!(
        locked["error"]["message"],
        "study contract is locked after research activity begins"
    );
    assert_eq!(get(&router, &url).await["study"]["fee_bps"], 7.5);
}

#[tokio::test]
async fn cn_a_factor_eval_inherits_study_fee_bps_and_rejects_fee_override() {
    let (_dir, manager, router) = study_fixture();
    let id = create_study(&router, "fee_eval_http_study").await;
    let url = format!("/api/studies/{id}");
    api(
        &router,
        Method::PUT,
        &url,
        Some(json!({"fee_bps": 15.0})),
        StatusCode::OK,
    )
    .await;
    let factor = api(
        &router,
        Method::POST,
        "/api/factors",
        Some(json!({"toml": "[steps]\noutput='close'"})),
        StatusCode::CREATED,
    )
    .await;
    let fid = factor["id"].as_i64().unwrap();
    api(
        &router,
        Method::POST,
        &format!("{url}/factors"),
        Some(json!({"factor": fid.to_string()})),
        StatusCode::CREATED,
    )
    .await;

    // cn_a factor eval strictly forbids request-level fee_bps override (HTTP 400).
    let err = api(
        &router,
        Method::POST,
        &format!("{url}/factor-evals"),
        Some(json!({
            "factor": fid.to_string(),
            "overrides": { "fee_bps": 10.0 }
        })),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert_eq!(err["error"]["code"], "invalid_request");
    assert!(
        err["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("fee_bps"),
        "unexpected error: {err}"
    );

    // Normal cn_a factor eval inherits study.fee_bps = 15.0 into persisted FactorEvalTaskSpec.
    let created = api(
        &router,
        Method::POST,
        &format!("{url}/factor-evals"),
        Some(json!({ "factor": fid.to_string() })),
        StatusCode::ACCEPTED,
    )
    .await;
    let task_id = created["task_id"].as_i64().unwrap();
    let req_json: String = manager
        .db_pool()
        .read()
        .query_row(
            "SELECT request_json FROM factor_eval_tasks WHERE task_id = ?1",
            [task_id],
            |r| r.get(0),
        )
        .unwrap();
    let parsed: serde_json::Value = serde_json::from_str(&req_json).unwrap();
    assert_eq!(parsed["eval_config"]["fee_bps"], 15.0);
    assert_eq!(qsuite_worker_proto::PROTOCOL_VERSION, 59);
}

#[tokio::test]
async fn mining_universes_without_market_preserve_defaults_and_reject_unavailable_jobs() {
    let (dir, _manager, router) = fixture(None);
    let options = get(&router, "/api/mining/universes").await;
    assert_eq!(options.as_array().unwrap().len(), 2);
    assert_eq!(options[0]["id"], "all-stock");
    assert_eq!(options[1]["id"], "all-etf");

    let raw = "[llm]\n[eval]\nstart_date='2020-01-01'\nuniverse='000852.SH'";
    let saved = api(
        &router,
        Method::PUT,
        "/api/settings/mining",
        Some(json!({"config_toml":raw,"window_secs":60})),
        StatusCode::OK,
    )
    .await;
    assert!(
        saved["current"]["config_toml"]
            .as_str()
            .unwrap()
            .contains("000852.SH")
    );
    let path = dir.path().join("job.toml");
    fs::write(&path, raw).unwrap();
    let bad_range = create_mining_arena(&router, "bad_index_range", "000852.SH").await;
    let good_range = create_mining_arena(&router, "good_all_stock_range", "all-stock").await;
    for body in [
        json!({"mining_arena_id":bad_range,"model_id":1,"config_toml":"[llm]"}),
        json!({"mining_arena_id":bad_range,"model_id":1,"config_toml":raw}),
        json!({"mining_arena_id":bad_range,"model_id":1,"config_path":path}),
    ] {
        let reply = api(
            &router,
            Method::POST,
            "/api/jobs",
            Some(body),
            StatusCode::BAD_REQUEST,
        )
        .await;
        assert!(
            reply["error"]["message"]
                .as_str()
                .unwrap()
                .contains("000852.SH")
        );
    }
    api(
        &router,
        Method::POST,
        "/api/jobs",
        Some(json!({"mining_arena_id":good_range,"model_id":1,"config_toml":"[llm]\n[eval]\nuniverse='all-stock'"})),
        StatusCode::ACCEPTED,
    )
    .await;
}

#[tokio::test]
async fn mining_universes_use_published_coverage_and_legacy_tables() {
    use qsuite_core::{
        Board, CALENDAR_START_DATE, Decimal, IndexConstituent, IndexDailyBar, IndexWeight,
        SecurityId, SecurityInfo, TradeDate, TradingCalendar,
    };
    let (_dir, manager, router) = fixture(None);
    let store = qsuite_store::DataStore::new(manager.layout().market_dir());
    let first: TradeDate = "2024-01-31".parse().unwrap();
    let second: TradeDate = "2024-02-01".parse().unwrap();
    let calendar = TradingCalendar::new(vec![CALENDAR_START_DATE, first, second]).unwrap();
    let [daily_only, regular, monthly, members_only, stock] = [
        "000016.SH",
        "000300.SH",
        "000852.SH",
        "000905.SH",
        "600000.SH",
    ]
    .map(|id| id.parse::<SecurityId>().unwrap());
    store.publish_trading_calendar(&calendar).unwrap();
    store
        .publish_security_info(&[
            SecurityInfo::index(daily_only, "仅日线", first, None).unwrap(),
            SecurityInfo::index(regular, "本地指数名", first, None).unwrap(),
            SecurityInfo::index(monthly, "月度指数", first, None).unwrap(),
            SecurityInfo::index(members_only, "仅成分", first, None).unwrap(),
            SecurityInfo::stock(stock, Board::Main, "股票", first, None).unwrap(),
        ])
        .unwrap();
    let bar = |id, date| {
        IndexDailyBar::new(
            id,
            date,
            1.into(),
            1.into(),
            1.into(),
            1.into(),
            1.into(),
            100,
            100.into(),
        )
        .unwrap()
    };
    store
        .publish_index_tables(
            &[
                bar(daily_only, first),
                bar(regular, second),
                bar(monthly, first),
                bar(monthly, second),
            ],
            &[
                IndexConstituent::new(regular, stock, first, None).unwrap(),
                IndexConstituent::new(members_only, stock, first, None).unwrap(),
            ],
        )
        .unwrap();
    store
        .publish_index_weight(&[IndexWeight {
            index_id: monthly,
            trade_date: first,
            security_id: stock,
            weight: Decimal::ONE,
        }])
        .unwrap();
    let mut manifest = store.read_manifest().unwrap();
    assert!(manifest.tables.index_info.take().is_some());
    let url = "/api/mining/universes";
    let options = get(&router, url).await;
    assert_eq!(options.as_array().unwrap().len(), 4);
    assert_eq!(
        options[2],
        json!({"id":"000300.SH","name":"本地指数名","coverage_start":"2024-02-01","monthly_approximation":false})
    );
    assert_eq!(
        options[3],
        json!({"id":"000852.SH","name":"月度指数","coverage_start":"2024-02-01","monthly_approximation":true})
    );
    fs::write(
        store.manifest_path(),
        serde_json::to_vec(&manifest).unwrap(),
    )
    .unwrap();
    assert_eq!(get(&router, url).await, options);
    let monthly_range = create_mining_arena(&router, "monthly_range", "000852.SH").await;
    api(
        &router,
        Method::POST,
        "/api/jobs",
        Some(json!({"mining_arena_id":monthly_range,"model_id":1,"config_toml":"[llm]\n[eval]\nuniverse='000852.SH'"})),
        StatusCode::ACCEPTED,
    )
    .await;
}

#[tokio::test]
async fn autoscaler_settings_validate_persist_and_release() {
    let (dir, manager, router) = fixture(None);
    let uri = "/api/autoscaler";
    let settings = "/api/autoscaler/settings";
    let initial = get(&router, uri).await;
    assert_eq!(initial["configured"], false);
    assert_eq!(initial["settings"], initial["defaults"]);
    assert_eq!(initial["settings"]["idle_shutdown_secs"], 600);
    for bad in [
        json!({"max_instances":17}),
        json!({"idle_shutdown_secs":59}),
        json!({"idle_shutdown_secs":86401}),
    ] {
        api(
            &router,
            Method::PUT,
            settings,
            Some(bad),
            StatusCode::BAD_REQUEST,
        )
        .await;
    }
    api(
        &router,
        Method::PUT,
        settings,
        Some(json!({"region_id":"other"})),
        StatusCode::UNPROCESSABLE_ENTITY,
    )
    .await;
    let mut cfg = JobsConfig::new(manager.layout().clone());
    cfg.worker_server = Some(config::WorkerServerConfig {
        bind: Some("127.0.0.1:7879".parse().unwrap()),
        auth_token: Some("private-token".into()),
        ..Default::default()
    });
    cfg.autoscaler.aliyun = Some(config::AliyunAutoscalerConfig {
        access_key_id: "private-id".into(),
        access_key_secret: "private-secret".into(),
        region_id: "cn-test".into(),
        master_private_ip: "10.0.0.1".into(),
        security_group_id: "sg".into(),
        vswitch_ids: vec!["vsw-a".into()],
        instance_types: vec!["ecs.c8a.4xlarge".into()],
        endpoint: Some("http://127.0.0.1:1".into()),
        ..Default::default()
    });
    drop(router);
    drop(manager);
    let reload = || {
        build_router(
            JobManager::new(cfg.clone()).unwrap(),
            dir.path().join("web"),
        )
    };
    let router = reload();
    let expected = json!({"scale_up_debounce_secs":60,"target_backlog_secs":300,"check_interval_secs":20,"boot_timeout_secs":420,"boot_estimate_secs":120,"enabled":true,"max_instances":3,"idle_shutdown_secs":120,"allow_pay_as_you_go_fallback":false});
    let saved = api(
        &router,
        Method::PUT,
        settings,
        Some(expected.clone()),
        StatusCode::OK,
    )
    .await;
    assert_eq!(saved["configured"], true);
    assert_eq!(saved["provider"]["region_id"], "cn-test");
    assert!(!saved.to_string().contains("private-"));
    drop(router);
    let router = reload();
    assert_eq!(get(&router, uri).await["settings"], expected);
    let released = api(
        &router,
        Method::POST,
        "/api/autoscaler/release-all",
        Some(json!({"op_id":"http-release-all"})),
        StatusCode::OK,
    )
    .await;
    assert_eq!(released["settings"]["enabled"], false);
    assert_eq!(released["settings"]["max_instances"], 3);
    drop(router);
    assert_eq!(get(&reload(), uri).await["settings"], released["settings"]);
}

#[tokio::test]
async fn factor_set_build_lifecycle_http() {
    let (_dir, manager, router) = fixture(None);
    let study = create_study(&router, "async").await;
    let (factor, _) = factor_library(&manager);
    let url = format!("/api/studies/{study}/factor-sets");
    let body = json!({"name":"orthogonal","spec":{"max_abs_rank_corr":0.7}});
    curation_market(&manager, 20);
    let queued = api(
        &router,
        Method::POST,
        &url,
        Some(body),
        StatusCode::ACCEPTED,
    )
    .await;
    assert_eq!(queued["status"], "queued");
    let detail = format!("{url}/{}", queued["id"]);
    let id = queued["build_task_id"].as_i64().unwrap();
    let ready = timeout(Duration::from_secs(25), async {
        loop {
            let set = get(&router, &detail).await;
            match set["status"].as_str().unwrap() {
                "queued" | "running" => sleep(Duration::from_millis(20)).await,
                _ => break set,
            }
        }
    })
    .await;
    let ready = factor_set_builds::finish_local_task(&manager, id, ready).await;
    assert_eq!(ready["status"], "ready", "{ready}");
    assert_eq!(ready["factor_ids"], json!([factor]));
    assert_eq!(ready["progress_done"], 1);
    assert_eq!(ready["progress_total"], 1);
    assert_eq!(ready["build_stage"], "正交去重");
    let page = get(&router, "/api/tasks?kind=factor_set").await;
    assert_eq!(page["total"], 1);
    assert_eq!(page["items"][0]["allowed_actions"], json!([]));
    assert_eq!(page["items"][0]["detail_route"], detail);
    assert!(manager.retry(id, "completed").is_err());
    api(
        &router,
        Method::POST,
        &format!("{detail}/retry"),
        None,
        StatusCode::CONFLICT,
    )
    .await;
}

#[tokio::test]
async fn factor_set_cancel_retry_delete_and_advance_http() {
    let (dir, _, _) = fixture(None);
    let layout = config::resolve(Some(dir.path().join("qsuited.toml"))).unwrap();
    let mut cfg = JobsConfig::new(layout);
    cfg.worker.local_enabled = false;
    let manager = JobManager::new(cfg).unwrap();
    let router = build_router(manager.clone(), dir.path().join("web"));
    let study = create_study(&router, "controls").await;
    factor_library(&manager);
    let url = format!("/api/studies/{study}/factor-sets");
    let body = json!({"name":"orthogonal","spec":{"max_abs_rank_corr":0.7}});
    let waiting = manager
        .factor_service()
        .create_study_factor_set(
            Some(&study.to_string()),
            &serde_json::from_value(body.clone()).unwrap(),
        )
        .unwrap()
        .set;
    api(
        &router,
        Method::DELETE,
        &format!("{url}/{}", waiting.id),
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(
        manager
            .task_view(waiting.build_task_id.unwrap())
            .unwrap()
            .status,
        qsuite_storage::tasks::TaskStatus::Cancelled
    );
    let queued = api(
        &router,
        Method::POST,
        &url,
        Some(body.clone()),
        StatusCode::ACCEPTED,
    )
    .await;
    let detail = format!("{url}/{}", queued["id"]);
    let wait_running = |path: String| {
        let router = router.clone();
        async move {
            timeout(Duration::from_secs(5), async {
                loop {
                    let row = get(&router, &path).await;
                    if row["status"] == "running" {
                        break;
                    }
                    sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
        }
    };
    wait_running(detail.clone()).await;
    let stopped = api(
        &router,
        Method::POST,
        &format!("{detail}/cancel"),
        None,
        StatusCode::OK,
    )
    .await;
    assert!(
        matches!(stopped["status"].as_str(), Some("running" | "cancelled")),
        "unexpected cancel status: {stopped}"
    );
    timeout(Duration::from_secs(5), async {
        loop {
            if get(&router, &detail).await["status"] == "cancelled" {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let retry = api(
        &router,
        Method::POST,
        &format!("{detail}/retry"),
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(retry["id"], queued["id"]);
    assert_ne!(retry["build_task_id"], queued["build_task_id"]);
    let old = queued["build_task_id"].as_i64().unwrap();
    assert!(manager.retry(old, "duplicate").is_err());
    wait_running(detail.clone()).await;
    api(&router, Method::DELETE, &detail, None, StatusCode::OK).await;
    assert_eq!(
        manager
            .task_view(retry["build_task_id"].as_i64().unwrap())
            .unwrap()
            .status,
        qsuite_storage::tasks::TaskStatus::Cancelled
    );
    assert!(manager.retry(old, "deleted").is_err());
    let next = api(
        &router,
        Method::POST,
        &url,
        Some(body),
        StatusCode::ACCEPTED,
    )
    .await;
    let detail = format!("{url}/{}", next["id"]);
    wait_running(detail.clone()).await;
    let study_url = format!("/api/studies/{study}");
    let info = get(&router, &study_url).await;
    assert!(
        info["advance_warnings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w["code"] == "active_factor_set_builds")
    );
    api(
        &router,
        Method::POST,
        &format!("{study_url}/advance"),
        None,
        StatusCode::OK,
    )
    .await;
    timeout(Duration::from_secs(5), async {
        loop {
            let row = get(&router, &detail).await;
            if row["status"] == "cancelled" {
                assert_eq!(
                    row["error_message"],
                    "课题阶段推进或状态变更，自动取消在途建集"
                );
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    api(
        &router,
        Method::POST,
        &format!("{detail}/retry"),
        None,
        StatusCode::CONFLICT,
    )
    .await;
}

async fn gru_queue_fixture() -> (TempDir, JobManager, Router) {
    let (dir, manager, router) = study_fixture();
    let (_shutdown, stopped) = watch::channel(true);
    manager.run_scheduler(stopped).await.unwrap();
    (dir, manager, router)
}

#[tokio::test]
async fn gru_tasks_share_progress_cancellation_and_retry_with_study_runs() {
    let (_dir, manager, r) = gru_queue_fixture().await;
    let range = create_mining_arena(&r, "gru_range", "all-stock").await;
    let runs = format!("/api/mining-arenas/{range}/gru-runs");
    let run = api(
        &r,
        Method::POST,
        &runs,
        Some(json!({"mode":"train","device":"cpu","name":"test_gru"})),
        StatusCode::ACCEPTED,
    )
    .await;
    let id = run["id"].as_i64().unwrap();
    let task = format!("/api/tasks/{id}");
    for path in ["/api/tasks", "/api/tasks?kind=gru"] {
        let page = get(&r, path).await;
        assert_eq!(page["status_counts"]["queued"], 1);
        let item = &page["items"][0];
        assert_eq!(item["kind"], "gru");
        assert_eq!(item["task_id"], id);
        assert_eq!(item["title"], "test_gru");
        assert_eq!(item["scope_kind"], "mining_arena");
        assert_eq!(item["scope_id"], range);
        assert_eq!(item["scope_name"], "gru_range");
        assert_eq!(item["detail_route"], format!("{runs}/{id}"));
        assert_eq!(item["progress"]["total"], 1);
        assert_eq!(item["progress"]["unit"], "试验");
    }
    let version = get(&r, &task).await["state_version"].clone();
    api(
        &r,
        Method::POST,
        &format!("{task}/cancel"),
        Some(json!({"expected_state_version":version})),
        StatusCode::OK,
    )
    .await;
    assert_eq!(
        get(&r, &format!("{runs}/{id}")).await["status"],
        "cancelled"
    );
    let cancelled = get(&r, &task).await;
    assert_eq!(cancelled["status"], "cancelled");
    let retry = api(
        &r,
        Method::POST,
        &format!("{task}/retry"),
        Some(json!({"expected_state_version":cancelled["state_version"],"op_id":"retry-gru"})),
        StatusCode::OK,
    )
    .await;
    let new_id = retry["task_id"].as_i64().unwrap();
    assert_ne!(new_id, id);
    let page = get(&r, "/api/tasks?kind=gru").await;
    assert_eq!(page["status_counts"]["queued"], 1);
    assert_eq!(page["status_counts"]["cancelled"], 1);
    let new_task = &page["items"][0];
    assert_eq!(new_task["task_id"], new_id);
    assert_eq!(new_task["status"], "queued");
    assert_eq!(new_task["progress"]["total"], 1);
    assert_eq!(new_task["progress"]["unit"], "试验");
    let list = get(&r, &runs).await;
    assert_eq!(list[0]["id"], new_id);
    assert_eq!(list[0]["status"], "queued");
    assert_eq!(list[0]["config_toml"], run["config_toml"]);
    assert_eq!(list[0]["trials_completed"], 0);
    manager
        .factor_service()
        .update_gru_mining_run(qsuite_factor_service::UpdateGruMiningRunInput {
            run_id: new_id,
            status: qsuite_factor_service::GruMiningRunStatus::Running,
            error_message: None,
        })
        .unwrap();
    assert_eq!(
        get(&r, &format!("/api/tasks/{new_id}")).await["status"],
        "running"
    );
    api(
        &r,
        Method::POST,
        &format!("{runs}/{new_id}/cancel"),
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(
        get(&r, &format!("/api/tasks/{new_id}")).await["status"],
        "cancelled"
    );
    assert_eq!(
        get(&r, &format!("{runs}/{new_id}")).await["status"],
        "cancelled"
    );
}

#[tokio::test]
async fn gru_submission_validates_factor_name_upfront() {
    let (_dir, manager, r) = gru_queue_fixture().await;
    let range = create_mining_arena(&r, "gru_name_check", "all-stock").await;
    let runs_url = format!("/api/mining-arenas/{range}/gru-runs");
    let mine_cfg = json!({
        "eval": {"start_date": "2000-01-01", "universe": "000300.SH", "exec_price": "close"},
        "walk_forward": {"window_mode": "rolling", "train_window": 240, "valid_window": 40, "retrain_every": 20, "embargo_days": 11, "label_mode": "cs_rank", "preprocess": "cs_zscore"},
        "search": {"strategy": "grid", "max_trials": 3, "max_accepted": 1, "search_seed": 1, "device": "cpu", "feature_sets": ["ohlcv_basic"], "seq_lens": [10], "hidden_sizes": [16], "num_layers": [1], "dropouts": [0.1], "losses": ["ic_loss"], "label_horizons": [5], "learning_rates": [0.001], "epochs": 2, "early_stopping_patience": 1, "days_per_batch": 4, "seeds_groups": [[42]]}
    });
    for bad in ["f010_G0_bench_pv10_h5", "123_abc", "bad-name"] {
        api(
            &r,
            Method::POST,
            &runs_url,
            Some(json!({"mode": "train", "device": "cpu", "name": bad})),
            StatusCode::BAD_REQUEST,
        )
        .await;
        api(
            &r,
            Method::POST,
            &runs_url,
            Some(json!({"mode": "mine", "device": "cpu", "name": bad, "mine_config": mine_cfg})),
            StatusCode::BAD_REQUEST,
        )
        .await;
    }
    let study = create_study(&r, "gru_name_study").await;
    api(
        &r,
        Method::POST,
        &format!("/api/studies/{study}/gru-combines"),
        Some(json!({"mode": "train", "device": "cpu", "factor_set_id": 1, "name": "f010_G0_bench_pv10_h5"})),
        StatusCode::BAD_REQUEST,
    )
    .await;
    let row_count: i64 = manager
        .db_pool()
        .read()
        .query_row("SELECT COUNT(*) FROM gru_mining_runs", [], |row| row.get(0))
        .unwrap();
    assert_eq!(row_count, 0);

    let trimmed = api(
        &r,
        Method::POST,
        &runs_url,
        Some(json!({"mode": "train", "device": "cpu", "name": "  valid_gru_1  "})),
        StatusCode::ACCEPTED,
    )
    .await;
    let cfg: toml::Table = toml::from_str(trimmed["config_toml"].as_str().unwrap()).unwrap();
    assert_eq!(
        cfg.get("name").and_then(toml::Value::as_str),
        Some("valid_gru_1")
    );

    let unnamed = api(
        &r,
        Method::POST,
        &runs_url,
        Some(json!({"mode": "train", "device": "cpu", "name": "   "})),
        StatusCode::ACCEPTED,
    )
    .await;
    let cfg_unnamed: toml::Table =
        toml::from_str(unnamed["config_toml"].as_str().unwrap()).unwrap();
    assert!(cfg_unnamed.get("name").is_none());
}

#[tokio::test]
async fn gru_runs_are_study_scoped_and_lock_evaluation_settings() {
    let (_dir, m, r) = gru_queue_fixture().await;
    let range = create_mining_arena(&r, "gru_range_a", "all-stock").await;
    let other = create_mining_arena(&r, "gru_range_b", "all-stock").await;
    let url = format!("/api/mining-arenas/{range}/gru-runs");
    let train = api(
        &r,
        Method::POST,
        &url,
        Some(json!({"mode":"train","device":"cpu","gru_config":{"seq_len":12}})),
        StatusCode::ACCEPTED,
    )
    .await;
    let id = train["id"].as_i64().unwrap();
    assert_eq!(train["status"], "queued");
    assert_eq!(train["trials_total"], 1);
    assert_eq!(get(&r, &url).await[0]["id"], id);
    let detail = get(&r, &format!("{url}/{id}")).await;
    assert_eq!(detail["attempts"], json!([]));
    let (status, _, _) = request(
        &r,
        Method::POST,
        &format!("/api/mining-arenas/{other}/gru-runs/{id}/cancel"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let cancelled = api(
        &r,
        Method::POST,
        &format!("{url}/{id}/cancel"),
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(cancelled["status"], "cancelled");
    let mine=api(&r,Method::POST,&url,Some(json!({"mode":"mine","mine_config":{
 "eval":{"start_date":"2000-01-01","universe":"000300.SH","exec_price":"close"},
 "walk_forward":{"window_mode":"rolling","train_window":240,"valid_window":40,"retrain_every":20,"embargo_days":11,"label_mode":"cs_rank","preprocess":"cs_zscore"},
 "search":{"strategy":"grid","max_trials":3,"max_accepted":1,"search_seed":1,"device":"cpu","feature_sets":["ohlcv_basic"],"seq_lens":[10,20],"hidden_sizes":[16],"num_layers":[1],"dropouts":[0.1],"losses":["ic_loss"],"label_horizons":[5],"learning_rates":[0.001],"epochs":2,"early_stopping_patience":1,"days_per_batch":4,"seeds_groups":[[42]]}
 }})),StatusCode::ACCEPTED).await;
    assert_eq!(mine["trials_total"], 2);
    let run_id = mine["id"].as_i64().unwrap();
    let store = m.factor_service();
    assert!(store.get_mining_arena("gru_range_a").unwrap().is_locked);
    store
        .update_gru_mining_run(qsuite_factor_service::UpdateGruMiningRunInput {
            run_id,
            status: qsuite_factor_service::GruMiningRunStatus::Running,
            error_message: None,
        })
        .unwrap();
    store
        .record_gru_mining_attempt(qsuite_factor_service::CreateGruMiningAttemptInput {
            run_id,
            trial_index: 0,
            factor_id: None,
            spec_hash: "duplicate",
            candidate_json: "{}",
            outcome: qsuite_factor_service::GruMiningOutcome::HashDup,
            diagnostic_json: "{}",
            elapsed_ms: 1,
        })
        .unwrap();
    m.recover_running_jobs().unwrap();
    let recovered = get(&r, &format!("/api/tasks/{run_id}")).await;
    assert_eq!(recovered["status"], "queued");
    assert_eq!(recovered["title"], "GRU 因子挖掘 (2 次试验)");
    assert_eq!(
        recovered["progress"],
        json!({"done":1,"total":2,"unit":"试验"})
    );
    let saved = get(&r, &format!("{url}/{run_id}")).await;
    assert_eq!(saved["status"], "queued");
    assert_eq!(saved["attempts"].as_array().unwrap().len(), 1);
    let cursor: String = m
        .db_pool()
        .read()
        .query_row(
            "SELECT cursor_json FROM task_checkpoints WHERE task_id=?",
            [run_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&cursor).unwrap(),
        json!({
            "mining_arena_id":range,"segment":null,"config_hash":mine["config_hash"],"trials_total":2
        })
    );
    let cfg: toml::Value = toml::from_str(mine["config_toml"].as_str().unwrap()).unwrap();
    assert_eq!(cfg["eval"]["start"].as_str(), Some("2020-01-02"));
    assert_eq!(cfg["eval"]["end"].as_str(), Some("2025-01-02"));
    assert_eq!(cfg["mine"]["eval"]["universe"].as_str(), Some("all-stock"));
    assert_eq!(cfg["eval"]["exec_price"].as_str(), Some("open"));
    let study = create_study(&r, "gru_factor_study").await;
    let factor_id=m.db_pool().write_tx(|tx|->Result<i64,qsuite_jobs::JobsError>{
 tx.execute("INSERT INTO factors(kind,expr_toml,expr_hash,source,created_at,updated_at) VALUES('gru',NULL,'gru-http','gru','2024-01-01','2024-01-01')",[])?;
 let id=tx.last_insert_rowid();
 tx.execute("INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at) VALUES(?,?,'accepted','mined','2024-01-01','2024-01-01')",[study,id])?;
 tx.execute("INSERT INTO factor_gru_specs(factor_id,train_universe,train_benchmark,train_min_list_days,train_start_date,train_end_date,gru_config_json,extra_factors_json,model_blob_sha256,folds_json,oos_predicted_cells,factor_set_id) VALUES(?,'000905.SH','000905.SH',60,'2020-01-02','2025-01-02','{}','[]',?,'[]',123,NULL)",params![id,"a".repeat(64)])?;
 Ok(id)
 }).unwrap();
    for suffix in ["", "&kind=gru"] {
        let page = get(&r, &format!("/api/factors?study_id={study}{suffix}")).await;
        assert_eq!(page["items"][0]["factor"]["kind"], "gru");
    }
    let detail = get(&r, &format!("/api/factors/{factor_id}?study_id={study}")).await;
    assert_eq!(detail["gru_spec"]["model_blob_sha256"], "a".repeat(64));
    assert_eq!(detail["gru_spec"]["oos_predicted_cells"], 123);
    assert!(detail["gru_spec"]["gru_config"].is_object());
}

#[tokio::test]
async fn draining_sole_worker_clears_accepting_capacity_eta_and_sets_task_wait_reason() {
    let server = mining::Server::new(0).await;
    let layout = config::resolve(Some(server.path.clone())).unwrap();
    let store = FactorService::open_pool_default(layout.db_path()).unwrap();
    mining::seed_study(&store, "default");
    mining::seed_study(&store, "target_study");
    __test_create_default(
        &store,
        Some("seed_close"),
        None,
        "[steps]\noutput = 'close'",
        &[],
    );

    let mut cfg = JobsConfig::new(layout);
    cfg.worker.local_enabled = false;
    cfg.qworker_bin = server.dir.path().join("missing-local-worker");
    cfg.worker_server = Some(config::WorkerServerConfig {
        bind: Some("127.0.0.1:0".parse().unwrap()),
        auth_token: Some("secret".into()),
        ..Default::default()
    });
    let manager = JobManager::new(cfg).unwrap();
    let router = build_router(manager.clone(), server.dir.path().join("web"));
    let (shutdown, rx) = watch::channel(false);
    let scheduler = tokio::spawn({
        let manager = manager.clone();
        async move { manager.run_scheduler(rx).await }
    });
    let addr = timeout(Duration::from_secs(5), async {
        loop {
            if let Some(addr) = manager.cluster_status().worker_server_addr {
                break addr;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let worker_cfg = server.dir.path().join("sole_remote.toml");
    qsuite_storage::fs::atomic_write_str(
        &worker_cfg,
        &format!(
            "[node]\nmaster='{addr}'\nname='sole'\nauth_token='secret'\n[cas]\ncache_dir='{}'\n[worker]\ncompute_threads=1\n",
            server.dir.path().join("cache").display()
        ),
    )
    .unwrap();
    let mut child = tokio::process::Command::new(worker::binary())
        .arg("--config")
        .arg(worker_cfg)
        .kill_on_drop(true)
        .spawn()
        .unwrap();

    let initial = timeout(Duration::from_secs(8), async {
        loop {
            let s = get(&router, "/api/workers?summary=true").await;
            if s["node_count"] == 1 {
                break s;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(initial["connected_threads"], 1);
    assert_eq!(initial["effective_threads"], 1);
    let wid = initial["nodes"][0]["worker_id"].as_u64().unwrap();
    let sid = initial["nodes"][0]["session_id"]
        .as_str()
        .unwrap()
        .to_string();
    let ver = initial["nodes"][0]["state_version"].as_u64().unwrap();

    let drained = api(
        &router,
        Method::POST,
        &format!("/api/workers/{wid}/drain"),
        Some(json!({
            "session_id": sid,
            "expected_state_version": ver,
            "op_id": "drain-sole-1",
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(drained["state"], "Draining");
    let stale = api(
        &router,
        Method::POST,
        &format!("/api/workers/{wid}/resume"),
        Some(json!({"session_id":sid,"expected_state_version":ver,"op_id":"stale-resume"})),
        StatusCode::CONFLICT,
    )
    .await;
    let current = &stale["current"];
    let listed = get(&router, "/api/workers").await;
    let keys = |v: &Value| {
        v.as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect::<std::collections::BTreeSet<_>>()
    };
    assert_eq!(keys(current), keys(&listed["nodes"][0]));
    assert_eq!(current["state"], "draining");

    let seed = api(
        &router,
        Method::POST,
        "/api/studies/target_study/seed",
        Some(json!({"auto_curate": false})),
        StatusCode::ACCEPTED,
    )
    .await;
    let task_id = seed["id"].as_i64().unwrap();

    let (task_waiting, summary_draining) = timeout(Duration::from_secs(8), async {
        loop {
            let t = get(&router, &format!("/api/tasks/{task_id}")).await;
            let s = get(&router, "/api/workers?summary=true").await;
            if t["status"] == "running"
                && t["wait_reason"] == "worker"
                && s["remaining_core_secs"].as_f64().unwrap_or(0.0) > 0.0
            {
                break (t, s);
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(task_waiting["wait_started_at"].is_string());
    assert_eq!(summary_draining["node_count"], 1);
    assert_eq!(summary_draining["connected_threads"], 1);
    assert_eq!(summary_draining["effective_threads"], 0);
    assert_eq!(summary_draining["available_threads"], 0);
    assert_eq!(summary_draining["eta_secs"], Value::Null);

    let events_while_waiting = get(&router, &format!("/api/tasks/{task_id}/events")).await;
    assert!(
        events_while_waiting["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["event_kind"] == "wait" && e["wait_reason"] == "worker"),
        "{events_while_waiting}"
    );

    let ver2 = summary_draining["nodes"][0]["state_version"]
        .as_u64()
        .unwrap();
    let resumed = api(
        &router,
        Method::POST,
        &format!("/api/workers/{wid}/resume"),
        Some(json!({
            "session_id": sid,
            "expected_state_version": ver2,
            "op_id": "resume-sole-1",
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(resumed["state"], "Active");

    let finished = timeout(Duration::from_secs(10), async {
        loop {
            let t = get(&router, &format!("/api/tasks/{task_id}")).await;
            if t["status"] == "completed" {
                break t;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(finished["wait_reason"], Value::Null);
    assert_eq!(finished["wait_started_at"], Value::Null);

    child.kill().await.unwrap();
    shutdown.send_replace(true);
    scheduler.await.unwrap().unwrap();
}

#[tokio::test]
async fn design03_study_completed_cancels_jobs_and_advance_warnings() {
    let (_dir, manager, router) = study_fixture();
    let study = api(
        &router,
        Method::POST,
        "/api/studies",
        Some(json!({
            "name": "d03_complete",
            "universe": "000905.SH",
            "neutralize": "sector",
            "segments": [
                { "name": "训练", "start_date": "2020-01-02", "end_date": "2025-01-02" }
            ],
            "phases": [
                { "phase_kind": "factor_screening", "segment_seq": 1 }
            ]
        })),
        StatusCode::CREATED,
    )
    .await["id"]
        .as_i64()
        .unwrap();
    api(
        &router,
        Method::POST,
        &format!("/api/studies/{study}/set-default"),
        None,
        StatusCode::OK,
    )
    .await;
    let job_id = submit(&router).await;
    let factor = api(
        &router,
        Method::POST,
        "/api/factors",
        Some(json!({
            "name": "d03_f1",
            "toml": "[steps]\noutput = 'close'"
        })),
        StatusCode::CREATED,
    )
    .await;
    api(
        &router,
        Method::POST,
        &format!("/api/studies/{study}/factors"),
        Some(json!({ "factor": "d03_f1" })),
        StatusCode::CREATED,
    )
    .await;
    assert!(factor["id"].is_i64());
    let eval_job = api(
        &router,
        Method::POST,
        &format!("/api/studies/{study}/factor-evals"),
        Some(json!({ "factor": "d03_f1" })),
        StatusCode::ACCEPTED,
    )
    .await;
    let eval_task_id = eval_job["task_id"].as_i64().unwrap();

    // Mark study Completed -> must cancel factor_eval task, while decoupled global mining job stays queued!
    api(
        &router,
        Method::PUT,
        &format!("/api/studies/{study}"),
        Some(json!({ "status": "completed" })),
        StatusCode::OK,
    )
    .await;
    timeout(Duration::from_secs(5), async {
        loop {
            if get(&router, &format!("/api/tasks/{eval_task_id}")).await["status"] == "cancelled" {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let global_status = get(&router, &format!("/api/jobs/{job_id}")).await["status"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(
        matches!(global_status.as_str(), "queued" | "running"),
        "expected global mining job to stay active, got {global_status}"
    );
    assert!(matches!(
        manager.task(job_id).unwrap().status,
        qsuite_storage::tasks::TaskStatus::Queued | qsuite_storage::tasks::TaskStatus::Running
    ));

    // Also verify GET study detail exposes active_factor_evals advance_warning on an advanceable study!
    let adv_study = create_study(&router, "d03_adv_warn").await;
    api(
        &router,
        Method::POST,
        "/api/factors",
        Some(json!({
            "name": "d03_warn_f",
            "toml": "[steps]\noutput = 'open'"
        })),
        StatusCode::CREATED,
    )
    .await;
    api(
        &router,
        Method::POST,
        &format!("/api/studies/{adv_study}/factors"),
        Some(json!({ "factor": "d03_warn_f" })),
        StatusCode::CREATED,
    )
    .await;
    api(
        &router,
        Method::POST,
        &format!("/api/studies/{adv_study}/factor-evals"),
        Some(json!({ "factor": "d03_warn_f" })),
        StatusCode::ACCEPTED,
    )
    .await;
    let detail = get(&router, &format!("/api/studies/{adv_study}")).await;
    assert!(
        detail["advance_warnings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w["code"] == "active_factor_evals"),
        "expected active_factor_evals warning: {detail}"
    );
}

#[tokio::test]
async fn design03_mining_llm_reconcile_discard_and_abort() {
    let (_dir, manager, router) = study_fixture();
    let study = create_study(&router, "d03_reconcile").await;
    api(
        &router,
        Method::POST,
        &format!("/api/studies/{study}/set-default"),
        None,
        StatusCode::OK,
    )
    .await;
    let id_resume = submit(&router).await;
    let id_abort = submit(&router).await;

    manager
        .db_pool()
        .write_tx(|tx| {
            for id in [id_resume, id_abort] {
                tx.execute(
                    "UPDATE tasks SET status='failed', error_message='unconfirmed LLM request requires manual reconciliation' WHERE task_id=?",
                    [id],
                )?;
                tx.execute(
                    "INSERT INTO mining_requests(task_id, run_id, round_no, digest, response_json, reconcile_status) VALUES(?, 1, 1, 'abc', NULL, 'pending')",
                    [id],
                )?;
            }
            Ok::<_, rusqlite::Error>(())
        })
        .unwrap();

    // Discard and resume -> marks discarded and requeues!
    let ver = get(&router, &format!("/api/tasks/{id_resume}")).await["state_version"]
        .as_i64()
        .unwrap();
    let resumed = api(
        &router,
        Method::POST,
        &format!("/api/jobs/{id_resume}/reconcile-llm-request"),
        Some(json!({ "expected_state_version": ver, "action": "discard_and_resume" })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(resumed["status"], "queued");
    let rec_status: String = manager
        .db_pool()
        .read()
        .query_row(
            "SELECT reconcile_status FROM mining_requests WHERE task_id=?",
            [id_resume],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(rec_status, "discarded");

    // Abort -> marks discarded and cancels!
    let aborted = api(
        &router,
        Method::POST,
        &format!("/api/jobs/{id_abort}/reconcile-llm-request"),
        Some(json!({ "action": "abort" })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(aborted["status"], "cancelled");
}

#[tokio::test]
async fn design03_curation_and_factor_eval_managed_in_tasks() {
    let (_dir, manager, router) = study_fixture();
    let study = create_study(&router, "d03_managed").await;
    // 1. CLI /api/curation/run folds into managed TaskKind::Curation
    let cur = api(
        &router,
        Method::POST,
        "/api/curation/run",
        Some(json!({ "mode": "incremental", "wait": false })),
        StatusCode::ACCEPTED,
    )
    .await;
    let cur_id = cur["task_id"].as_i64().unwrap();
    let cur_task = get(&router, &format!("/api/tasks/{cur_id}")).await;
    assert_eq!(cur_task["kind"], "curation");
    // Cancel via unified /api/tasks cancel endpoint and verify cancelled (retry once on mid-flight claim conflict).
    loop {
        let cur_ver = get(&router, &format!("/api/tasks/{cur_id}")).await["state_version"]
            .as_i64()
            .unwrap();
        let req = Request::builder()
            .method(Method::POST)
            .uri(format!("/api/tasks/{cur_id}/cancel"))
            .header("content-type", "application/json")
            .body(Body::from(
                json!({"expected_state_version": cur_ver}).to_string(),
            ))
            .unwrap();
        let resp = router.clone().oneshot(req).await.unwrap();
        let status = resp.status();
        if status == StatusCode::CONFLICT {
            continue;
        }
        assert_eq!(status, StatusCode::OK);
        break;
    }
    timeout(Duration::from_secs(5), async {
        loop {
            if get(&router, &format!("/api/tasks/{cur_id}")).await["status"] == "cancelled" {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();

    // 2. factor_eval is persisted in tasks + study_factor_eval_tasks
    api(
        &router,
        Method::POST,
        "/api/factors",
        Some(json!({
            "name": "d03_fe",
            "toml": "[steps]\noutput = 'close'"
        })),
        StatusCode::CREATED,
    )
    .await;
    api(
        &router,
        Method::POST,
        &format!("/api/studies/{study}/factors"),
        Some(json!({ "factor": "d03_fe" })),
        StatusCode::CREATED,
    )
    .await;
    let fe = api(
        &router,
        Method::POST,
        &format!("/api/studies/{study}/factor-evals"),
        Some(json!({ "factor": "d03_fe" })),
        StatusCode::ACCEPTED,
    )
    .await;
    let fe_id = fe["eval_id"].as_str().unwrap().to_string();
    let fe_task_id = fe["task_id"].as_i64().unwrap();
    assert_eq!(
        get(&router, &format!("/api/tasks/{fe_task_id}")).await["kind"],
        "factor_eval"
    );

    // Mark completed and verify default /api/tasks hides completed factor_eval while toggle shows it
    manager
        .db_pool()
        .write_tx(|tx| {
            tx.execute(
                "UPDATE tasks SET status='completed', finished_at='2026-01-01T00:00:00Z' WHERE task_id=?",
                [fe_task_id],
            )?;
            Ok::<_, rusqlite::Error>(())
        })
        .unwrap();
    let hidden = get(&router, "/api/tasks").await;
    assert!(
        !hidden["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["task_id"] == fe_task_id),
        "completed factor_eval must be hidden by default"
    );
    let shown = get(&router, "/api/tasks?include_short_factor_evals=true").await;
    assert!(
        shown["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["task_id"] == fe_task_id),
        "include_short_factor_evals=true must include completed factor_eval"
    );

    // 3. Submit another factor_eval, then advance study -> cancels active factor_eval & forbids frozen segment eval
    let fe2 = api(
        &router,
        Method::POST,
        &format!("/api/studies/{study}/factor-evals"),
        Some(json!({ "factor": "d03_fe" })),
        StatusCode::ACCEPTED,
    )
    .await;
    let fe2_task_id = fe2["task_id"].as_i64().unwrap();
    let fe2_cancel_check = get(
        &router,
        &format!("/api/studies/{study}/factor-evals/{fe_id}"),
    )
    .await;
    assert_eq!(fe2_cancel_check["status"], "succeeded");

    // Advance study to segment 2 (create_study has segments 1, 2, 3 with FactorMining only in segment 1)
    let multi = create_study(&router, "d03_adv").await;
    api(
        &router,
        Method::POST,
        &format!("/api/studies/{multi}/set-default"),
        None,
        StatusCode::OK,
    )
    .await;
    api(
        &router,
        Method::POST,
        "/api/factors",
        Some(json!({
            "name": "d03_adv_f",
            "toml": "[steps]\noutput = 'open'"
        })),
        StatusCode::CREATED,
    )
    .await;
    api(
        &router,
        Method::POST,
        &format!("/api/studies/{multi}/factors"),
        Some(json!({ "factor": "d03_adv_f" })),
        StatusCode::CREATED,
    )
    .await;
    let mining_id = submit(&router).await;
    let adv_fe = api(
        &router,
        Method::POST,
        &format!("/api/studies/{multi}/factor-evals"),
        Some(json!({ "factor": "d03_adv_f" })),
        StatusCode::ACCEPTED,
    )
    .await["task_id"]
        .as_i64()
        .unwrap();
    // Advance cancels study-scoped factor_eval while leaving global mining_id active.
    api(
        &router,
        Method::POST,
        &format!("/api/studies/{multi}/advance"),
        None,
        StatusCode::OK,
    )
    .await;
    timeout(Duration::from_secs(5), async {
        loop {
            if get(&router, &format!("/api/tasks/{adv_fe}")).await["status"] == "cancelled" {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let mining_status = get(&router, &format!("/api/tasks/{mining_id}")).await["status"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(
        matches!(mining_status.as_str(), "queued" | "running"),
        "expected global mining job to stay active after study advance, got {mining_status}"
    );
    // Submitting factor_eval targeting frozen segment 1 must return 409 Conflict
    api(
        &router,
        Method::POST,
        &format!("/api/studies/{multi}/factor-evals"),
        Some(json!({ "factor": "d03_adv_f", "segment_seq": 1 })),
        StatusCode::CONFLICT,
    )
    .await;
    // Archiving the owning mining range cancels mining_id and blocks retry with 409 Conflict.
    let mining_arena_id = get(&router, &format!("/api/tasks/{mining_id}")).await["mining_arena_id"]
        .as_i64()
        .unwrap();
    api(
        &router,
        Method::PUT,
        &format!("/api/mining-arenas/{mining_arena_id}"),
        Some(json!({ "status": "archived" })),
        StatusCode::OK,
    )
    .await;
    timeout(Duration::from_secs(5), async {
        loop {
            if get(&router, &format!("/api/tasks/{mining_id}")).await["status"] == "cancelled" {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let mining_ver = get(&router, &format!("/api/tasks/{mining_id}")).await["state_version"]
        .as_i64()
        .unwrap();
    api(
        &router,
        Method::POST,
        &format!("/api/tasks/{mining_id}/retry"),
        Some(json!({ "expected_state_version": mining_ver, "op_id": "retry-after-advance" })),
        StatusCode::CONFLICT,
    )
    .await;
    // Also verify async cancel endpoint on study factor-evals
    let cancelled_fe2 = api(
        &router,
        Method::POST,
        &format!("/api/studies/{study}/factor-evals/fe_{fe2_task_id}/cancel"),
        None,
        StatusCode::OK,
    )
    .await;
    assert!(
        matches!(
            cancelled_fe2["status"].as_str(),
            Some("cancelling" | "cancelled")
        ),
        "unexpected factor_eval cancel status: {cancelled_fe2}"
    );
    timeout(Duration::from_secs(5), async {
        loop {
            if get(&router, &format!("/api/tasks/{fe2_task_id}")).await["status"] == "cancelled" {
                break;
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn curation_task_does_not_resolve_a_same_numbered_history_record() {
    let (_dir, manager, router) = fixture(None);
    curation_market(&manager, 12);
    let store = FactorService::open_pool_default(manager.layout().db_path()).unwrap();
    let previous = store
        .start_curation_run(qsuite_factor_service::CurationRunMode::FullRebuild)
        .unwrap();
    let conn = Connection::open(store.path()).unwrap();
    conn.execute("UPDATE factor_curation_runs SET status='completed',finished_at='old',scanned_count=999 WHERE id=?",[previous.id]).unwrap();
    let submitted = api(
        &router,
        Method::POST,
        "/api/curation/run",
        None,
        StatusCode::ACCEPTED,
    )
    .await;
    assert_eq!(submitted["task_id"], previous.id);
    assert_eq!(submitted["status"], "queued");
    assert!(submitted["curation_run_id"].is_null());
    assert!(submitted.get("id").is_none());
    let path = format!("/api/curation/tasks/{}", previous.id);
    api(
        &router,
        Method::GET,
        "/api/curation/tasks/999999",
        None,
        StatusCode::NOT_FOUND,
    )
    .await;
    timeout(Duration::from_secs(10), async {
        loop {
            let task = get(&router, &path).await;
            assert_eq!(task["task_id"], previous.id);
            assert_ne!(task["curation_run_id"], previous.id);
            assert_ne!(task["scanned_count"], 999);
            if task["status"] == "completed" {
                break;
            }
            assert!(
                matches!(task["status"].as_str(), Some("queued" | "running")),
                "{task}"
            );
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let old = get(&router, &format!("/api/curation/runs/{}", previous.id)).await;
    assert_eq!(old["scanned_count"], 999);
}

#[tokio::test]
async fn capabilities_use_index_metadata_and_report_all_extensions() {
    let (_dir, manager, router) = fixture(None);
    curation_market(&manager, 12);
    let store = qsuite_store::DataStore::new(manager.layout().market_dir());
    let tables = store.read_manifest().unwrap().tables;
    let mut legacy = store.read_manifest().unwrap();
    legacy.tables.index_info = None;
    assert!(store.published_index_info(&legacy).unwrap().is_empty());
    for entry in [
        tables.index_constituent.unwrap(),
        tables.index_daily_bar.unwrap(),
    ] {
        fs::remove_file(store.root().join(entry.path)).unwrap();
    }
    let caps = get(&router, "/api/capabilities").await;
    assert_eq!(caps["build_id"], qsuite_worker_proto::QSUITE_BUILD_ID);
    assert_eq!(
        caps["protocol_version"],
        qsuite_worker_proto::PROTOCOL_VERSION
    );
    let combine = &caps["combine"];
    assert_eq!(combine["model_kinds"], json!(["lgbm", "linear"]));
    assert!(
        combine["config_fields"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v == "post_neutralize")
    );
    assert_eq!(combine["post_neutralize"]["markets"], json!(["cn_a"]));
    assert_eq!(
        combine["post_neutralize"]["styles"],
        json!(["vol", "size", "vol_size"])
    );
    assert_eq!(
        combine["post_neutralize"]["controls"],
        json!(["sector_size", "sector", "none"])
    );
    assert_eq!(combine["post_neutralize"]["default_lookback_days"], 20);
    assert_eq!(
        combine["post_neutralize"]["recommended_lookback_days"],
        json!([20, 60])
    );
    assert_eq!(
        combine["post_neutralize"]["lookback_days_range"],
        json!([5, 250])
    );
    assert_eq!(combine["post_neutralize"]["strength_range"], "(0.0, 1.0]");
    let crypto_caps = get(&router, "/api/capabilities?market=crypto").await;
    assert_eq!(
        crypto_caps["combine"]["linear_methods"],
        json!(["regularized"])
    );
    let data = &caps["data_store"];
    assert_eq!(data["available_index_universes"], json!(["000905.SH"]));
    assert_eq!(data["available_benchmarks"], json!(["000905.SH"]));
    for table in [
        "etf_nav",
        "daily_basic",
        "margin_trading",
        "money_flow",
        "fund_share",
        "pledge_stat",
        "financial_report",
        "forecast",
        "express",
        "index_weight",
        "share_float",
        "holder_trade",
        "repurchase",
        "holder_number",
    ] {
        assert_eq!(data["tables"][table], false, "{table}");
    }
}

#[path = "http/post_neutralize.rs"]
mod post_neutralize;

#[tokio::test]
async fn combine_post_neutralize_http_validation_and_crypto_rejection() {
    use qsuite_factor_service::*;
    let (_dir, manager, router) = study_fixture();
    let cn_study = combine_study(&manager, "pn-cna");

    // 1. Valid post_neutralize dry-run succeeds on cn_a and returns resolved_config.
    let valid_body = json!({
        "combine_config": {
            "linear": {"method": "equal_rank"},
            "post_neutralize": {"style": "vol", "lookback_days": 20, "strength": 0.5, "controls": "sector_size"}
        }
    });
    let ok_res = api(
        &router,
        Method::POST,
        &format!("/api/studies/{cn_study}/combine-runs/dry-run"),
        Some(valid_body),
        StatusCode::OK,
    )
    .await;
    assert_eq!(ok_res["valid"], true);
    assert_eq!(
        ok_res["resolved_config"]["post_neutralize"]["strength"],
        0.5
    );
    assert_eq!(
        ok_res["resolved_config"]["post_neutralize"]["controls"],
        "sector_size"
    );

    // 2. Invalid strength / lookback_days rejected with 400; unknown field rejected with 422.
    for bad in [
        json!({"combine_config": {"post_neutralize": {"style": "vol", "lookback_days": 20, "strength": 0.0}}}),
        json!({"combine_config": {"post_neutralize": {"style": "vol", "lookback_days": 20, "strength": -0.1}}}),
        json!({"combine_config": {"post_neutralize": {"style": "vol", "lookback_days": 20, "strength": 1.1}}}),
        json!({"combine_config": {"post_neutralize": {"style": "vol", "lookback_days": 4, "strength": 0.5}}}),
        json!({"combine_config": {"post_neutralize": {"style": "vol", "lookback_days": 251, "strength": 0.5}}}),
    ] {
        api(
            &router,
            Method::POST,
            &format!("/api/studies/{cn_study}/combine-runs/dry-run"),
            Some(bad),
            StatusCode::BAD_REQUEST,
        )
        .await;
    }
    api(
        &router,
        Method::POST,
        &format!("/api/studies/{cn_study}/combine-runs/dry-run"),
        Some(json!({"combine_config": {"post_neutralize": {"style": "vol", "strength": 0.5, "unknown_key": 1}}})),
        StatusCode::UNPROCESSABLE_ENTITY,
    )
    .await;

    // 3. Crypto study rejects post_neutralize on both dry-run and create with 400.
    let store = FactorService::open_pool_default(manager.layout().db_path()).unwrap();
    let crypto_study = store
        .create_study(CreateStudyInput {
            market: "crypto",
            bar_interval: "1d",
            fee_bps: 4.0,
            name: "pn-crypto",
            description: "",
            universe: "BTCUSDT-PERP.BINANCE",
            benchmark: "BTCUSDT.BINANCE",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            ignore_discovery_watermark: false,
            holdout_policy: HoldoutCombinePolicy::default(),
            set_default: false,
            segments: &[StudySegmentInput {
                name: "train".into(),
                start_date: "2024-01-01".into(),
                end_date: Some("2024-06-01".into()),
            }],
            phases: &[
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorScreening,
                    segment_seq: 1,
                },
                StudyPhaseBinding {
                    phase_kind: PhaseKind::FactorCombine,
                    segment_seq: 1,
                },
            ],
        })
        .unwrap();
    let crypto_body = json!({
        "combine_config": {
            "preprocess": "none",
            "label_mode": "vol_scaled_return",
            "post_neutralize": {"style": "vol", "lookback_days": 20, "strength": 0.5}
        }
    });
    for suffix in ["dry-run", ""] {
        let path = if suffix.is_empty() {
            format!("/api/studies/{}/combine-runs", crypto_study.id)
        } else {
            format!("/api/studies/{}/combine-runs/{suffix}", crypto_study.id)
        };
        let err = api(
            &router,
            Method::POST,
            &path,
            Some(crypto_body.clone()),
            StatusCode::BAD_REQUEST,
        )
        .await;
        assert!(
            err["error"]["message"]
                .as_str()
                .unwrap_or("")
                .contains("post_neutralize")
        );
    }
}

#[tokio::test]
async fn issue93_factors_multi_kinds_pagination_factor_sets_page_and_reconcile_summary() {
    let (_dir, manager, router) = study_fixture();
    let study = create_study(&router, "cc93").await;
    api(
        &router,
        Method::POST,
        &format!("/api/studies/{study}/set-default"),
        None,
        StatusCode::OK,
    )
    .await;

    // 1. Insert 203 mixed factors (68 expr + 68 gru + 67 lgbm) with NULL and tied fitness.
    manager
        .db_pool()
        .write_tx(|tx| {
            for i in 1..=203i64 {
                let kind = match i % 3 {
                    1 => "expr",
                    2 => "gru",
                    _ => "lgbm",
                };
                let hash = format!("h{i:04}");
                let (expr_toml, canonical_hash, source) = match kind {
                    "expr" => (Some("[steps]\noutput=\"close\""), Some(hash.as_str()), "manual"),
                    "gru" => (None, None, "gru"),
                    _ => (None, None, "combine"),
                };
                tx.execute(
                    "INSERT INTO factors(id,name,description,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,kind,source,created_at,updated_at)
                     VALUES(?1,?2,'',?3,?4,?5,?5,?6,?7,'2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')",
                    rusqlite::params![i, format!("f_{i}"), expr_toml, hash, canonical_hash, kind, source],
                )?;
                tx.execute(
                    "INSERT INTO study_factors(study_id,factor_id,origin,status,added_at,updated_at)
                     VALUES(?1,?2,'manual','evaluated','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')",
                    rusqlite::params![study, i],
                )?;
                if i % 5 != 0 {
                    let fitness = ((i % 7) as f64) * 0.25;
                    tx.execute(
                        "INSERT INTO factor_evals(id,factor_id,eval_config_hash,data_latest_date,start_date,end_date,trading_days,universe,benchmark,min_list_days,neutralize,exec_price,truncation,decay,booksize,ic_horizon,param_overrides_json,ic_periods,excess_pnl,total_excess_return,ann_excess_return,ann_raw_return,max_drawdown,max_dd_days,win_days_ratio,fitness,ir,rank_ic_ir,avg_long_count,avg_pool_count,two_sided_turnover,limit_up_blocked_count,limit_up_blocked_ratio,limit_down_blocked_count,suspended_blocked_count,detail_json,evaluated_at)
                         VALUES(?1,?2,?3,'2024-12-31','2020-01-02','2024-12-31',240,'all-stock','000300.SH',60,'sector','open',0.05,0,1.0,1,'{}',240,0.1,0.1,0.1,0.1,0.1,10,0.5,?4,1.0,0.5,50.0,100.0,0.2,0,0.0,0,0,'{}','2026-01-01T00:00:00Z')",
                        rusqlite::params![i, i, format!("eh{i:04}"), fitness],
                    )?;
                    tx.execute(
                        "INSERT INTO study_segment_evals(study_id,factor_id,segment_seq,eval_id) VALUES(?1,?2,1,?3)",
                        rusqlite::params![study, i, i],
                    )?;
                }
            }
            Ok::<_, rusqlite::Error>(())
        })
        .unwrap();

    // Conflict and malformed kinds return 400.
    for bad in [
        format!("/api/factors?study_id={study}&kind=expr&kinds=gru"),
        format!("/api/factors?study_id={study}&kinds="),
        format!("/api/factors?study_id={study}&kinds=expr,"),
        format!("/api/factors?study_id={study}&kinds=bad"),
    ] {
        api(&router, Method::GET, &bad, None, StatusCode::BAD_REQUEST).await;
    }

    // 3 pages over expr+gru = 50 + 50 + 36 = 136 unique IDs with NULLs last & id ASC ties.
    let mut seen = Vec::new();
    for (offset, expected_len) in [(0, 50), (50, 50), (100, 36)] {
        let page = get(
            &router,
            &format!(
                "/api/factors?study_id={study}&segment_seq=1&kinds=expr,gru,expr&sort=fitness&order=desc&limit=50&offset={offset}"
            ),
        )
        .await;
        assert_eq!(page["total"], 136);
        assert_eq!(page["status_counts"]["total"], 136);
        let items = page["items"].as_array().unwrap();
        assert_eq!(items.len(), expected_len);
        for item in items {
            let kind = item["factor"]["kind"].as_str().unwrap();
            assert!(matches!(kind, "expr" | "gru"), "{kind}");
            seen.push((
                item["factor"]["id"].as_i64().unwrap(),
                item["eval"]["fitness"].as_f64(),
            ));
        }
    }
    let unique: std::collections::HashSet<_> = seen.iter().map(|(id, _)| *id).collect();
    assert_eq!(unique.len(), 136);
    for w in seen.windows(2) {
        let (id_a, fa) = w[0];
        let (id_b, fb) = w[1];
        match (fa, fb) {
            (Some(a), Some(b)) => assert!(a > b || (a.total_cmp(&b).is_eq() && id_a < id_b)),
            (Some(_), None) => {}
            (None, None) => assert!(id_a < id_b),
            (None, Some(_)) => panic!("null preceded non-null"),
        }
    }

    // 2. Paginated ready FactorSets endpoint & GRU submit rejects unready factor set.
    let ready_a = manager
        .factor_service()
        .create_study_factor_set(
            Some(&study.to_string()),
            &serde_json::from_value(json!({"name":"量价精选","factor_ids":[1,4]})).unwrap(),
        )
        .unwrap()
        .set;
    let ready_b = manager
        .factor_service()
        .create_study_factor_set(
            Some(&study.to_string()),
            &serde_json::from_value(json!({"name":"量价突破","factor_ids":[1]})).unwrap(),
        )
        .unwrap()
        .set;
    let mut unready_id = 0i64;
    manager
        .db_pool()
        .write_tx(|tx| {
            tx.execute(
                "INSERT INTO study_factor_sets(study_id,name,description,source_kind,spec_json,created_at,updated_at)
                 VALUES(?1,'量价构建中','','derived','{}','2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')",
                [study],
            )?;
            unready_id = tx.last_insert_rowid();
            let tid = qsuite_storage::tasks::TaskStore::create_task_in(
                tx,
                qsuite_storage::tasks::TaskKind::FactorSet,
                "量价构建中",
                Some(study),
                qsuite_storage::tasks::TaskPriority::Normal,
                None,
                "2026-01-01T00:00:00Z",
            )?;
            tx.execute(
                "INSERT INTO study_factor_set_tasks(task_id,study_id,set_id,segment_seq) VALUES(?1,?2,?3,1)",
                rusqlite::params![tid, study, unready_id],
            )?;
            Ok::<_, rusqlite::Error>(())
        })
        .unwrap();
    let legacy_list = get(&router, &format!("/api/studies/{study}/factor-sets")).await;
    assert!(legacy_list.is_array());
    let filtered = get(
        &router,
        &format!("/api/studies/{study}/factor-sets/page?status=ready&q=量价&limit=1&offset=0"),
    )
    .await;
    assert_eq!(filtered["total"], 2);
    assert_eq!(filtered["items"].as_array().unwrap().len(), 1);
    let by_id = get(
        &router,
        &format!(
            "/api/studies/{study}/factor-sets/page?status=ready&q={}",
            ready_a.id
        ),
    )
    .await;
    assert_eq!(by_id["total"], 1);
    assert_eq!(by_id["items"][0]["id"], ready_a.id);
    assert_ne!(ready_a.id, ready_b.id);
    api(
        &router,
        Method::POST,
        &format!("/api/studies/{study}/gru-combines"),
        Some(json!({"mode":"train","device":"cpu","factor_set_id":unready_id})),
        StatusCode::CONFLICT,
    )
    .await;

    // 3. Mining job detail reconcile summary & study detail active_task_counts.
    let job_id = submit(&router).await;
    manager
        .db_pool()
        .write_tx(|tx| {
            tx.execute(
                "UPDATE tasks SET status='paused', state_version=3 WHERE task_id=?1",
                [job_id],
            )?;
            tx.execute(
                "INSERT INTO mining_requests(task_id,run_id,round_no,digest,response_json,reconcile_status,updated_at)
                 VALUES(?1,1,1,'d1',NULL,'pending','2026-01-01T00:00:00Z')",
                [job_id],
            )?;
            Ok::<_, rusqlite::Error>(())
        })
        .unwrap();
    let job_detail = get(&router, &format!("/api/jobs/{job_id}")).await;
    assert_eq!(job_detail["state_version"], 3);
    assert_eq!(job_detail["unconfirmed_llm_requests"], 1);
    assert_eq!(
        job_detail["reconcile_actions"],
        json!(["discard_and_resume", "abort"])
    );
    assert!(job_detail.get("request_json").is_none());
    assert!(job_detail.get("digest").is_none());
    assert!(job_detail.get("response_json").is_none());

    // Study active_task_counts reflects study-owned tasks (e.g., seed), not global mining jobs.
    manager
        .db_pool()
        .write_tx(|tx| {
            qsuite_storage::tasks::TaskStore::create_task_in(
                tx,
                qsuite_storage::tasks::TaskKind::Seed,
                "study_seed_http",
                Some(study),
                qsuite_storage::tasks::TaskPriority::Normal,
                None,
                "2026-01-01T00:00:00Z",
            )
        })
        .unwrap();
    let study_detail = get(&router, &format!("/api/studies/{study}")).await;
    assert_eq!(study_detail["active_task_counts"]["seed"], 1);
    assert!(study_detail["active_task_counts"].get("mining").is_none());
    assert!(study_detail.get("job_counts").is_none());

    // Move to failed and archive the range so only abort remains allowed.
    manager
        .db_pool()
        .write_tx(|tx| {
            tx.execute(
                "UPDATE tasks SET status='failed' WHERE task_id=?1",
                [job_id],
            )?;
            tx.execute(
                "UPDATE mining_arenas SET status='archived'
                 WHERE id=(SELECT mining_arena_id FROM jobs WHERE task_id=?1)",
                [job_id],
            )?;
            Ok::<_, rusqlite::Error>(())
        })
        .unwrap();
    let job_detail_after = get(&router, &format!("/api/jobs/{job_id}")).await;
    assert_eq!(job_detail_after["reconcile_actions"], json!(["abort"]));
}

#[tokio::test]
async fn mining_ranges_lifecycle_global_eval_firewall_and_dual_track_gru() {
    let (_dir, manager, router) = gru_queue_fixture().await;
    let cna_range = api(
        &router,
        Method::POST,
        "/api/mining-arenas",
        Some(json!({
            "market": "cn_a",
            "bar_interval": "1d",
            "fee_bps": 0.0,
            "name": "cna_2024",
            "description": "draft",
            "universe": "all-stock",
            "benchmark": "000905.SH",
            "min_list_days": 60,
            "neutralize": "sector",
            "exec_price": "open",
            "start_date": "2020-01-02",
            "end_date": "2024-12-31"
        })),
        StatusCode::CREATED,
    )
    .await;
    let rid = cna_range["id"].as_i64().unwrap();
    let crypto_range = api(
        &router,
        Method::POST,
        "/api/mining-arenas",
        Some(json!({
            "market": "crypto",
            "bar_interval": "1h",
            "fee_bps": 5.0,
            "name": "btc_2024",
            "universe": "BTCUSDT-PERP.BINANCE",
            "benchmark": "BTCUSDT-PERP.BINANCE",
            "min_list_days": 0,
            "neutralize": "none",
            "exec_price": "open",
            "start_date": "2023-01-01",
            "end_date": "2024-12-31"
        })),
        StatusCode::CREATED,
    )
    .await;
    let crypto_rid = crypto_range["id"].as_i64().unwrap();

    // Draft range contract can be edited before first task or factor.
    let updated = api(
        &router,
        Method::PUT,
        &format!("/api/mining-arenas/{rid}"),
        Some(json!({"end_date": "2024-06-30", "description": "updated"})),
        StatusCode::OK,
    )
    .await;
    assert_eq!(updated["arena"]["end_date"], "2024-06-30");
    assert_eq!(updated["is_locked"], false);

    // Pure-market range GRU forbids factor_set_id and feature_set = "none".
    api(
        &router,
        Method::POST,
        &format!("/api/mining-arenas/{rid}/gru-runs"),
        Some(json!({"mode":"train","factor_set_id":1})),
        StatusCode::BAD_REQUEST,
    )
    .await;
    api(
        &router,
        Method::POST,
        &format!("/api/mining-arenas/{rid}/gru-runs"),
        Some(json!({"mode":"train","gru_config":{"feature_set":"none"}})),
        StatusCode::BAD_REQUEST,
    )
    .await;

    // Submit a global mining job + pure-market GRU run -> locks range contract.
    let job = api(
        &router,
        Method::POST,
        "/api/jobs",
        Some(json!({"mining_arena_id":rid,"model_id":1,"config_toml":"[llm]","cost_policy":{"window_secs":60}})),
        StatusCode::ACCEPTED,
    )
    .await;
    let gru = api(
        &router,
        Method::POST,
        &format!("/api/mining-arenas/{rid}/gru-runs"),
        Some(json!({"mode":"train","device":"cpu","name":"range_gru"})),
        StatusCode::ACCEPTED,
    )
    .await;
    let gru_id = gru["id"].as_i64().unwrap();
    api(
        &router,
        Method::PUT,
        &format!("/api/mining-arenas/{rid}"),
        Some(json!({"end_date": "2025-01-01"})),
        StatusCode::CONFLICT,
    )
    .await;

    // Market filters on global jobs and gru-runs.
    assert_eq!(
        get(&router, "/api/jobs?market=cn_a")
            .await
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        get(&router, "/api/jobs?market=crypto")
            .await
            .as_array()
            .unwrap()
            .len(),
        0
    );
    assert_eq!(
        get(&router, "/api/gru-runs?market=cn_a")
            .await
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        get(&router, "/api/gru-runs?market=crypto")
            .await
            .as_array()
            .unwrap()
            .len(),
        0
    );

    // TaskCenter exposes scope metadata, API detail_route, and Web ui_route.
    let tasks = get(&router, &format!("/api/tasks?mining_arena_id={rid}")).await;
    let items = tasks["items"].as_array().unwrap();
    assert_eq!(items.len(), 2);
    let gru_task = items.iter().find(|t| t["task_id"] == gru_id).unwrap();
    assert_eq!(gru_task["scope_kind"], "mining_arena");
    assert_eq!(gru_task["scope_id"], rid);
    assert_eq!(gru_task["scope_name"], "cna_2024");
    assert_eq!(
        gru_task["detail_route"],
        format!("/api/mining-arenas/{rid}/gru-runs/{gru_id}")
    );
    assert_eq!(
        gru_task["ui_route"],
        format!("/factor-library/mining?tab=gru&arena={rid}&run={gru_id}")
    );

    // Global factor creation & range factor-eval submission (no study required).
    let factor = api(
        &router,
        Method::POST,
        "/api/factors",
        Some(json!({
            "market": "cn_a",
            "name": "global_alpha",
            "toml": "[steps]\noutput = 'close / open'"
        })),
        StatusCode::CREATED,
    )
    .await;
    let fid = factor["id"].as_i64().unwrap();
    let fe = api(
        &router,
        Method::POST,
        &format!("/api/mining-arenas/{rid}/factor-evals"),
        Some(json!({"factor":fid.to_string()})),
        StatusCode::ACCEPTED,
    )
    .await;
    assert_eq!(fe["mining_arena_id"], rid);
    assert!(fe["study_id"].is_null());

    // Removed legacy fields must be rejected with 422.
    api(
        &router,
        Method::POST,
        &format!("/api/mining-arenas/{rid}/factor-evals"),
        Some(json!({"factor":fid.to_string(),"register_in_range":true})),
        StatusCode::UNPROCESSABLE_ENTITY,
    )
    .await;
    api(
        &router,
        Method::POST,
        "/api/factors",
        Some(json!({"toml":"[steps]\noutput='close'","is_composite":true})),
        StatusCode::UNPROCESSABLE_ENTITY,
    )
    .await;

    // Study-combine GRU requires active factor_combine and factor_set_id.
    let study = create_study(&router, "combine_gru_study").await;
    api(
        &router,
        Method::POST,
        &format!("/api/studies/{study}/gru-combines"),
        Some(json!({"mode":"train","device":"cpu"})),
        StatusCode::BAD_REQUEST,
    )
    .await;
    api(
        &router,
        Method::POST,
        &format!("/api/studies/{study}/gru-combines"),
        Some(json!({"mode":"train","device":"cpu","factor_set_id":1})),
        StatusCode::CONFLICT,
    )
    .await;

    // Seed firewall blocks factor with discovery_end_date > study segment end_date.
    manager
        .db_pool()
        .write_tx(|tx| {
            tx.execute(
                "INSERT INTO factors(market,kind,name,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,source,discovery_end_date,created_at,updated_at)
                 VALUES('cn_a','expr','future_f','[steps]\noutput=\"high\"','fh1','fh1','fh1','llm','2026-01-01','2025-01-01','2025-01-01')",
                [],
            )?;
            let future_fid = tx.last_insert_rowid();
            tx.execute(
                "INSERT INTO factor_evals(factor_id,eval_config_hash,data_latest_date,start_date,end_date,trading_days,universe,benchmark,min_list_days,neutralize,exec_price,truncation,decay,booksize,ic_horizon,param_overrides_json,ic_periods,excess_pnl,total_excess_return,ann_excess_return,ann_raw_return,max_drawdown,max_dd_days,win_days_ratio,avg_long_count,avg_pool_count,limit_up_blocked_count,limit_up_blocked_ratio,limit_down_blocked_count,suspended_blocked_count,detail_json,evaluated_at)
                 VALUES(?1,'feh','2026-01-01','2020-01-02','2026-01-01',200,'000905.SH','000905.SH',60,'sector','open',0.1,1,1.0,5,'{}',200,0.1,0.1,0.1,0.1,0.05,10,0.5,10.0,100.0,0,0.0,0,0,'{}','2025-01-01')",
                [future_fid],
            )?;
            Ok::<_, rusqlite::Error>(())
        })
        .unwrap();
    let study_detail = get(&router, &format!("/api/studies/{study}")).await;
    assert_eq!(study_detail["firewall_blocked_count"], 1);
    let seed = api(
        &router,
        Method::POST,
        &format!("/api/studies/{study}/seed"),
        Some(json!({})),
        StatusCode::ACCEPTED,
    )
    .await;
    assert!(seed["id"].as_i64().is_some());

    // Archiving the range cancels all active jobs, GRU runs, and range factor evals.
    api(
        &router,
        Method::PUT,
        &format!("/api/mining-arenas/{rid}"),
        Some(json!({"status": "archived"})),
        StatusCode::OK,
    )
    .await;
    assert_eq!(
        get(&router, &format!("/api/jobs/{}", job["id"])).await["status"],
        "cancelled"
    );
    assert_eq!(
        get(&router, &format!("/api/tasks/{gru_id}")).await["status"],
        "cancelled"
    );
    assert_eq!(
        get(&router, &format!("/api/tasks/{}", fe["task_id"])).await["status"],
        "cancelled"
    );
    // Crypto range remains active and untouched.
    assert_eq!(
        get(&router, &format!("/api/mining-arenas/{crypto_rid}")).await["arena"]["status"],
        "active"
    );
    let model_stats = get(&router, &format!("/api/mining-arenas/{rid}/model-stats")).await;
    let stats_rows = model_stats.as_array().unwrap();
    assert_eq!(stats_rows.len(), 1);
    assert_eq!(stats_rows[0]["job_count"], 1);
    assert_eq!(stats_rows[0]["total_accepted"], 0);
    assert_eq!(stats_rows[0]["currency"], "CNY");
}

#[tokio::test]
async fn studies_list_sort_and_trimmed_description() {
    let (_dir, manager, router) = fixture(None);
    let make = |name: &str, desc: &str| {
        json!({
            "name": name,
            "description": desc,
            "universe": "000300.SH",
            "benchmark": "000300.SH",
            "min_list_days": 60,
            "neutralize": "sector",
            "exec_price": "open",
            "segments": [{"name": "S1", "start_date": "2024-01-02", "end_date": "2024-12-31"}],
            "phases": [
                {"phase_kind": "factor_screening", "segment_seq": 1},
                {"phase_kind": "strategy_backtest", "segment_seq": 1}
            ]
        })
    };
    let s1 = api(
        &router,
        Method::POST,
        "/api/studies",
        Some(make("s_one", "  first study  ")),
        StatusCode::CREATED,
    )
    .await;
    assert_eq!(s1["description"], "first study");
    let s1_id = s1["id"].as_i64().unwrap();
    let s2 = api(
        &router,
        Method::POST,
        "/api/studies",
        Some(make("s_two", "")),
        StatusCode::CREATED,
    )
    .await;
    let s2_id = s2["id"].as_i64().unwrap();

    manager
        .db_pool()
        .write_tx(|tx| -> Result<(), qsuite_jobs::JobsError> {
            tx.execute(
                "UPDATE studies SET updated_at='2026-12-01T00:00:00Z' WHERE id=?1",
                [s2_id],
            )?;
            tx.execute(
                "UPDATE studies SET updated_at='2026-12-02T00:00:00Z' WHERE id=?1",
                [s1_id],
            )?;
            Ok(())
        })
        .unwrap();

    let default_page = get(&router, "/api/studies?market=cn_a").await;
    assert_eq!(default_page["items"][0]["study"]["id"], s1_id);
    assert_eq!(
        default_page["items"][0]["study"]["description"],
        "first study"
    );
    assert_eq!(default_page["items"][1]["study"]["id"], s2_id);

    let by_id_asc = get(&router, "/api/studies?market=cn_a&sort=id&order=asc").await;
    assert_eq!(by_id_asc["items"][0]["study"]["id"], s1_id);
    let by_id_desc = get(&router, "/api/studies?market=cn_a&sort=id&order=desc").await;
    assert_eq!(by_id_desc["items"][0]["study"]["id"], s2_id);
    let by_factors = get(&router, "/api/studies?market=cn_a&sort=factors&order=desc").await;
    assert_eq!(by_factors["total"], 2);

    api(
        &router,
        Method::GET,
        "/api/studies?sort=bogus",
        None,
        StatusCode::BAD_REQUEST,
    )
    .await;
}

#[tokio::test]
async fn cli_ux_dry_run_backtest_groups_and_task_logs_http() {
    let (_dir, manager, router) = fixture(None);
    curation_market(&manager, 25);
    let study = combine_study(&manager, "cli_ux_study");
    let url = format!("/api/studies/{study}");
    let sets = format!("{url}/factor-sets");
    let fset = api(
        &router,
        Method::POST,
        &sets,
        Some(json!({"name":"fs_ux"})),
        StatusCode::CREATED,
    )
    .await;
    let fset_id = fset["id"].as_i64().unwrap();

    // 1) POST /combine-runs/dry-run validates partial deep-merge without creating DB rows.
    let dry = api(
        &router,
        Method::POST,
        &format!("{url}/combine-runs/dry-run"),
        Some(json!({
            "factor_set_id": fset_id,
            "target_name": "new_combo_dry",
            "combine_config": {
                "window_mode": "expanding",
                "lgbm": { "max_depth": 3, "lambda_l2": 100 }
            }
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(dry["valid"], true);
    assert_eq!(dry["factor_count"], 2);
    assert_eq!(dry["resolved_config"]["window_mode"], "expanding");
    assert_eq!(dry["resolved_config"]["lgbm"]["max_depth"], 3);
    assert!(
        get(&router, &format!("{url}/combine-runs"))
            .await
            .as_array()
            .unwrap()
            .is_empty()
    );

    // Duplicate target_name -> 409; invalid base_factor_id -> 400.
    api(
        &router,
        Method::POST,
        &format!("{url}/combine-runs/dry-run"),
        Some(json!({"factor_set_id": fset_id, "target_name": "parent_factor"})),
        StatusCode::CONFLICT,
    )
    .await;
    api(
        &router,
        Method::POST,
        &format!("{url}/combine-runs/dry-run"),
        Some(json!({"factor_set_id": fset_id, "base_factor_id": 999_999})),
        StatusCode::BAD_REQUEST,
    )
    .await;

    // 2) GET /tasks/{id}/logs handles Combine text logs (with multibyte UTF-8) and event logs.
    let created_run = api(
        &router,
        Method::POST,
        &format!("{url}/combine-runs"),
        Some(json!({"factor_set_id": fset_id, "combine_config": {"lgbm": {"max_depth": 3}}})),
        StatusCode::ACCEPTED,
    )
    .await;
    let combine_task_id = created_run["id"].as_i64().unwrap();
    let fstore = FactorService::open_pool_default(manager.layout().db_path()).unwrap();
    fstore
        .write_tx(|tx| {
            tx.execute(
                "UPDATE study_combine_runs SET log_text = ? WHERE task_id = ?",
                rusqlite::params!["阶段一完成\n阶段二开始\n", combine_task_id],
            )?;
            Ok::<_, qsuite_factor_service::FactorServiceError>(())
        })
        .unwrap();
    let log_page = get(
        &router,
        &format!("/api/tasks/{combine_task_id}/logs?offset=1&limit=12"),
    )
    .await;
    assert!(log_page["content"].is_string());
    assert_eq!(log_page["eof"], false);
    let log_full = get(
        &router,
        &format!("/api/tasks/{combine_task_id}/logs?offset=0&limit=1000"),
    )
    .await;
    assert!(log_full["content"].as_str().unwrap().contains("阶段二开始"));
    assert_eq!(log_full["eof"], true);

    // 3) Advance to strategy_backtest phase & verify backtest-groups (incomplete, complete, empty, missing).
    api(
        &router,
        Method::POST,
        &format!("{url}/advance"),
        None,
        StatusCode::OK,
    )
    .await;
    // Advancing cancels the log fixture's combine run if it is still active.
    factor_set_builds::wait_for_local_worker_exit(&manager, combine_task_id).await;
    let bt_store =
        qsuite_backtest_store::BacktestStore::open_cli(manager.layout().db_path()).unwrap();
    let strat = bt_store
        .create_strategy(&qsuite_backtest_store::CreateStrategyInput {
            name: "grp_strat".into(),
            market: "cn_a".into(),
            description: String::new(),
            factor_slots: vec![],
            param_specs: vec![],
            source_code: "fn main() {}".into(),
        })
        .unwrap();
    let build = bt_store
        .record_strategy_build_success(
            strat.strategy.id,
            &qsuite_backtest_store::RecordBuildSuccessInput {
                source_code: "fn main() {}".into(),
                source_sha256: "a".repeat(64),
                meta_name: "grp_strat".into(),
                meta_version: "0.1.0".into(),
                meta_description: String::new(),
                factor_slots: vec![],
                param_specs: vec![],
                compiler_output: String::new(),
                compile_duration_ms: 1,
                diagnostics: vec![],
            },
        )
        .unwrap();
    let build_id = build.id;
    let req_p = |off: u8| qsuite_backtest_store::BacktestTaskRequest {
        phase: Some(qsuite_backtest_store::BacktestPhase {
            group_id: "grp_http".into(),
            manifest_id: "m1".into(),
            offset: off,
            count: 2,
            group_name: None,
        }),
        ..Default::default()
    };
    let t0 = bt_store
        .create_backtest_task(study, 2, None, strat.strategy.id, build_id, &req_p(0))
        .unwrap();
    let t1 = bt_store
        .create_backtest_task(study, 2, None, strat.strategy.id, build_id, &req_p(1))
        .unwrap();
    // Claim both synthetic tasks immediately so the background dispatcher cannot
    // fail them on the dummy strategy source under slow instrumentation.
    fstore
        .write_tx(|tx| {
            tx.execute(
                "UPDATE tasks SET status='running' WHERE task_id IN (?1, ?2) AND status='queued'",
                rusqlite::params![t0.id, t1.id],
            )?;
            Ok::<_, qsuite_factor_service::FactorServiceError>(())
        })
        .unwrap();

    // Generic task event log endpoint works on queued non-combine task too.
    fstore
        .write_tx(|tx| {
            tx.execute(
                "INSERT INTO task_events(task_id,run_epoch,event_kind,to_status,stage,wait_reason,created_at)
                 VALUES(?,0,'state_change','queued','排队','worker','2026-01-01T00:00:00Z')",
                [fset["build_task_id"].as_i64().unwrap_or(t0.id)],
            )?;
            Ok::<_, qsuite_factor_service::FactorServiceError>(())
        })
        .unwrap();
    let non_combine_task = fstore
        .write_tx(|tx| {
            Ok::<i64, qsuite_factor_service::FactorServiceError>(
                qsuite_storage::tasks::TaskStore::create_task_in(
                    tx,
                    qsuite_storage::tasks::TaskKind::Curation,
                    "cur",
                    None,
                    qsuite_storage::tasks::TaskPriority::Normal,
                    None,
                    "2026-01-01T00:00:00Z",
                )?,
            )
        })
        .unwrap();
    fstore
        .write_tx(|tx| {
            tx.execute(
                "INSERT INTO task_events(task_id,run_epoch,event_kind,to_status,stage,wait_reason,created_at)
                 VALUES(?,0,'state_change','failed','失败','worker','2026-01-01T00:00:00Z')",
                [non_combine_task],
            )?;
            tx.execute(
                "UPDATE tasks SET status='failed', error_message='boom' WHERE task_id=?",
                [non_combine_task],
            )?;
            Ok::<_, qsuite_factor_service::FactorServiceError>(())
        })
        .unwrap();
    let ev_log = get(&router, &format!("/api/tasks/{non_combine_task}/logs")).await;
    assert!(ev_log["content"].as_str().unwrap().contains("ERROR: boom"));
    assert!(
        ev_log["content"]
            .as_str()
            .unwrap()
            .contains("(wait=worker)")
    );

    // Incomplete phase group.
    let inc = get(&router, &format!("{url}/backtest-groups/grp_http")).await;
    assert_eq!(inc["completed"], false);
    assert!(inc["phase_sweep_summary"].is_null());
    assert_eq!(inc["phases"].as_array().unwrap().len(), 2);

    // Complete both phases with distinct cagr/sharpe -> phase_sweep_summary populated.
    let make_run = |cagr: f64, sharpe: f64| {
        let start: qsuite_core::TradeDate = "2024-01-02".parse().unwrap();
        let end: qsuite_core::TradeDate = "2024-01-03".parse().unwrap();
        qsuite_backtest_types::BacktestRunInput {
            market: "cn_a".into(),
            bar_interval: "1d".into(),
            quote_currency: "CNY".into(),
            max_leverage: 1.into(),
            total_funding_pnl: 0.into(),
            liquidation_count: 0,
            strategy_name: "grp_strat".into(),
            strategy_version: "0.1.0".into(),
            strategy_description: String::new(),
            start_date: start,
            end_date: end,
            data_latest_date: end,
            benchmark: None,
            initial_cash: 1_000_000.into(),
            config_json: json!({}),
            params: Default::default(),
            metrics: qsuite_backtest_types::BacktestMetrics {
                trading_days: 2,
                start_date: start,
                end_date: end,
                initial_cash: 1_000_000.into(),
                final_equity: 1_010_000.into(),
                total_return: Some(0.01),
                cagr: Some(cagr),
                benchmark_total_return: None,
                benchmark_annualized_return: None,
                excess_return: None,
                annualized_excess_return: None,
                volatility: Some(0.1),
                sharpe: Some(sharpe),
                sortino: None,
                max_drawdown: 0.02,
                max_drawdown_peak_date: Some(start),
                max_drawdown_trough_date: Some(end),
                max_drawdown_recovery_date: None,
                max_drawdown_days: 1,
                calmar: Some(cagr / 0.02),
                information_ratio: None,
                daily_win_rate: None,
                total_fills: 0,
                closed_trades: 0,
                trade_win_rate: None,
                profit_loss_ratio: None,
                avg_daily_turnover: None,
                turnover: Some(1.0),
                utilization: None,
                min_utilization: None,
                utilization_error: None,
                capacity_wan: None,
                cost_ratio: None,
                trades_per_year: None,
                total_commission: 0.into(),
                total_stamp_duty: 0.into(),
                total_dividend_tax: 0.into(),
                total_transfer_fee: 0.into(),
                total_slippage_cost: 0.into(),
                reject_stats: Default::default(),
                notices: Vec::new(),
                yearly: Vec::new(),
            },
            equity_curve: Vec::new(),
            trades: Vec::new(),
            timing: None,
            holdings_attribution: None,
        }
    };
    bt_store
        .save_and_complete_backtest_task(t0.id, "p0", make_run(0.10, 1.0))
        .unwrap();
    bt_store
        .save_and_complete_backtest_task(t1.id, "p1", make_run(0.20, 2.0))
        .unwrap();
    let done = get(&router, &format!("{url}/backtest-groups/grp_http")).await;
    assert_eq!(done["completed"], true);
    assert_eq!(done["run_ids"].as_array().unwrap().len(), 2);
    assert_eq!(done["phase_sweep_summary"]["best_phase"], 1);
    assert_eq!(done["phase_sweep_summary"]["worst_phase"], 0);
    assert_eq!(done["phases"][0]["metrics"]["cagr"], 0.10);
    assert_eq!(done["phases"][1]["metrics"]["sharpe"], 2.0);

    // Missing group -> 404; blank group -> 400.
    api(
        &router,
        Method::GET,
        &format!("{url}/backtest-groups/does_not_exist"),
        None,
        StatusCode::NOT_FOUND,
    )
    .await;
    api(
        &router,
        Method::GET,
        &format!("{url}/backtest-groups/%20%20"),
        None,
        StatusCode::BAD_REQUEST,
    )
    .await;
}

#[tokio::test]
async fn experiment_assets_leaderboard_resolve_compare_and_meta_http() {
    let (_dir, m, r) = fixture(None);
    let created = api(
        &r,
        Method::POST,
        "/api/studies",
        Some(json!({
            "name": "exp_http",
            "universe": "000300.SH",
            "benchmark": "000300.SH",
            "min_list_days": 60,
            "neutralize": "market",
            "exec_price": "open",
            "segments": [{"name": "S1", "start_date": "2024-01-02", "end_date": "2024-12-31"}],
            "phases": [
                {"phase_kind": "factor_screening", "segment_seq": 1},
                {"phase_kind": "factor_combine", "segment_seq": 1},
                {"phase_kind": "strategy_backtest", "segment_seq": 1}
            ]
        })),
        StatusCode::CREATED,
    )
    .await;
    let sid = created["id"].as_i64().unwrap();
    let gid = "11223344556677889900aabbccddeeff";
    let (f1, f2, combo_task_id, fset_id) = m
        .db_pool()
        .write_tx(|tx| -> Result<(i64, i64, i64, i64), qsuite_jobs::JobsError> {
            tx.execute(
                "INSERT INTO strategies(id,name,description,source_code,created_at,updated_at) VALUES(1,'st_a','','code','2026-01-01','2026-01-01')",
                [],
            )?;
            tx.execute(
                "INSERT INTO strategy_builds(id,strategy_id,build_seq,source_code,source_sha256,meta_name,meta_version,meta_description,compile_duration_ms,created_at) VALUES(1,1,1,'code','sha','st_a','1.0','',1,'2026-01-01')",
                [],
            )?;
            let metrics = |cagr: f64, sharpe: f64, mdd: f64, calmar: f64| {
                format!(
                    r#"{{"trading_days":10,"start_date":"2024-01-02","end_date":"2024-12-31","initial_cash":"1000000","final_equity":"1200000","total_return":{cagr},"annualized_return":{cagr},"benchmark_total_return":null,"benchmark_annualized_return":null,"excess_return":null,"annualized_excess_return":null,"annualized_volatility":null,"sharpe_ratio":{sharpe},"sortino_ratio":null,"max_drawdown":{mdd},"max_drawdown_peak_date":null,"max_drawdown_trough_date":null,"max_drawdown_recovery_date":null,"max_drawdown_days":0,"calmar_ratio":{calmar},"information_ratio":null,"daily_win_rate":0.5,"total_fills":2,"closed_trades":1,"trade_win_rate":null,"profit_loss_ratio":null,"avg_daily_turnover":0.0,"annualized_turnover":0.5,"total_commission":"0","total_stamp_duty":"0","total_dividend_tax":"0","total_transfer_fee":"0","total_slippage_cost":"0","reject_stats":{{"not_listed_or_delisted":0,"suspended":0,"invalid_lot_size":0,"insufficient_sellable_qty":0,"insufficient_cash":0,"limit_up_blocked":0,"limit_down_blocked":0,"price_out_of_limit":0,"zero_volume":0,"invalid_phase":0,"total_rejected":0,"partial_fill_count":0}},"yearly":[]}}"#
                )
            };
            for (id, name, g, off, cnt, gname, mjson) in [
                (101_i64, "grp-p00", Some(gid), Some(0_i32), Some(2_i32), Some("grp"), metrics(0.20, 1.5, 0.10, 2.0)),
                (102_i64, "grp-p01", Some(gid), Some(1_i32), Some(2_i32), Some("grp"), metrics(0.30, 2.5, 0.12, 2.5)),
                (103_i64, "solo_one", None, None, None, None, metrics(0.40, 3.0, 0.06, 6.6)),
            ] {
                tx.execute(
                    "INSERT INTO backtest_runs(id,name,strategy_name,strategy_version,strategy_description,plugin_sha256,start_date,end_date,data_latest_date,initial_cash,final_equity,config_json,params_json,metrics_json,created_at,study_id,segment_seq,strategy_id,strategy_build_id,factor_bindings_json,phase_group_id,phase_offset,phase_count,group_name)
                     VALUES(?1,?2,'st_a','1.0','','plug','2024-01-02','2024-12-31','2024-12-31','1000000','1200000','{}','{}',?3,'2026-01-01',?4,1,1,1,'[{\"slot\":\"signal\",\"factor_id\":1,\"factor_name\":\"alpha\"}]',?5,?6,?7,?8)",
                    params![id, name, mjson, sid, g, off, cnt, gname],
                )?;
            }
            tx.execute(
                "INSERT INTO factors(name,description,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,kind,source,created_at,updated_at) VALUES('f1','','[steps]\noutput=''close''','h1','h1','h1','expr','manual','2026-01-01','2026-01-01'),('f2','','[steps]\noutput=''open''','h2','h2','h2','expr','manual','2026-01-01','2026-01-01')",
                [],
            )?;
            let f2 = tx.last_insert_rowid();
            let f1 = f2 - 1;
            tx.execute(
                "INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at) VALUES(?1,?2,'evaluated','manual','2026-01-01','2026-01-01'),(?1,?3,'evaluated','manual','2026-01-01','2026-01-01')",
                params![sid, f1, f2],
            )?;
            tx.execute(
                "INSERT INTO study_factor_sets(study_id,name,description,tags_json,source_kind,spec_json,created_at,updated_at) VALUES(?1,'fs_http','note','[\"clean\"]','manual','{}','2026-01-01','2026-01-01')",
                [sid],
            )?;
            let fset_id = tx.last_insert_rowid();
            tx.execute(
                "INSERT INTO tasks(kind,title,study_id,priority,status,created_at,enqueued_at,updated_at) VALUES('combine','cmb_http',?1,2,'completed','2026-01-01','2026-01-01','2026-01-01')",
                [sid],
            )?;
            let tid = tx.last_insert_rowid();
            let cfg_json = r#"{"window_mode":"rolling","train_window":242,"valid_window":60,"retrain_every":20,"embargo_days":null,"label_horizon":5,"label_mode":"cs_rank","preprocess":"cs_rank","lgbm":{"objective":"regression","num_boost_round":150,"early_stopping_rounds":20,"learning_rate":0.05,"num_leaves":15,"max_depth":4,"min_data_in_leaf":100,"feature_fraction":0.7,"bagging_fraction":0.8,"bagging_freq":1,"lambda_l1":1.0,"lambda_l2":5.0,"seed":42,"num_threads":4}}"#;
            tx.execute(
                "INSERT INTO study_combine_runs(task_id,study_id,segment_seq,target_name,description,tags_json,input_factor_ids_json,combine_config_json) VALUES(?1,?2,1,'cmb_http','d','[\"r18\"]',?3,?4)",
                params![tid, sid, format!("[{f1},{f2}]"), cfg_json],
            )?;
            Ok((f1, f2, tid, fset_id))
        })
        .unwrap();
    let _ = (f1, f2);

    // Experiments list with sorting & filters
    for sort in ["created", "sharpe", "calmar", "cagr", "maxdd"] {
        let page = get(
            &r,
            &format!(
                "/api/studies/{sid}/backtests/experiments?sort={sort}&strategy=st_a&factor=alpha"
            ),
        )
        .await;
        assert_eq!(page["total"], 2);
    }
    // Expanded flat list with filters
    for sort in ["created", "sharpe", "calmar", "cagr", "maxdd"] {
        let flat = get(
            &r,
            &format!("/api/studies/{sid}/backtests?sort={sort}&strategy=st_a&factor=alpha&q=grp"),
        )
        .await;
        assert_eq!(flat["total"], 2);
    }
    // Resolve single, group, hex prefix, 404
    assert_eq!(
        get(
            &r,
            &format!("/api/studies/{sid}/backtests/resolve/solo_one")
        )
        .await["kind"],
        "single"
    );
    assert_eq!(
        get(
            &r,
            &format!("/api/studies/{sid}/backtests/resolve/g:{}", &gid[..10])
        )
        .await["kind"],
        "group"
    );
    api(
        &r,
        Method::GET,
        &format!("/api/studies/{sid}/backtests/resolve/nonexistent"),
        None,
        StatusCode::NOT_FOUND,
    )
    .await;

    // Seed equity curves so report & compare-targets return full diagnostics & correlation matrices
    m.db_pool()
        .write_tx(|tx| -> Result<(), qsuite_jobs::JobsError> {
            let rows = [
                (101i64, "2024-01-02", "1010000", 0.01f64, "800000", "3000"),
                (101, "2024-01-03", "1030200", 0.02, "820000", "3030"),
                (101, "2024-01-04", "1019898", -0.01, "810000", "3000"),
                (102, "2024-01-02", "1020000", 0.02, "750000", "3000"),
                (102, "2024-01-03", "1009800", -0.01, "740000", "3030"),
                (102, "2024-01-04", "1040094", 0.03, "760000", "3000"),
                (103, "2024-01-02", "1015000", 0.015, "900000", "3000"),
                (103, "2024-01-03", "1035300", 0.02, "910000", "3030"),
                (103, "2024-01-04", "1066359", 0.03, "920000", "3000"),
            ];
            for (rid, dt, eq, ret, mv, bclose) in rows {
                tx.execute(
                    "INSERT OR REPLACE INTO backtest_equity(
                        run_id, trade_date, cash, market_value, total_equity,
                        daily_return, benchmark_close, benchmark_nav, drawdown,
                        position_count, turnover_amount, unrealized_pnl, margin_used, cumulative_funding
                     ) VALUES (?1,?2,'200000',?3,?4,?5,?6,1.0,0.0,5,'0','0','0','0')",
                    rusqlite::params![rid, dt, mv, eq, ret, bclose],
                )?;
            }
            Ok(())
        })
        .unwrap();

    // Seed gzipped CAS archive logs for run 103 (with missing rolling log file) to verify fallback.
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    std::io::Write::write_all(
        &mut gz,
        b"[2024-01-02 Open WARN] cas warn\n[2024-01-02 Close INFO] [RISK_SUMMARY] ok\n",
    )
    .unwrap();
    let gz_bytes = gz.finish().unwrap();
    let log_hash = qsuite_storage::blobs::put_blob(&m.layout().blobs_dir(), &gz_bytes).unwrap();
    let pos_hash = "0".repeat(64);
    m.db_pool()
        .write_tx(|tx| -> Result<(), qsuite_jobs::JobsError> {
            tx.execute(
                "INSERT INTO tasks(kind,title,study_id,priority,status,created_at,enqueued_at,updated_at) VALUES('backtest','bt_103',?1,2,'completed','2026-01-01','2026-01-01','2026-01-01')",
                [sid],
            )?;
            let bt_tid = tx.last_insert_rowid();
            tx.execute(
                "INSERT INTO backtest_tasks(task_id,study_id,segment_seq,strategy_id,strategy_build_id,request_json,run_id) VALUES(?1,?2,1,1,1,'{}',103)",
                rusqlite::params![bt_tid, sid],
            )?;
            tx.execute(
                "INSERT INTO backtest_archives(run_id,position_parts,log_parts) VALUES(103,1,1)",
                [],
            )?;
            tx.execute(
                "INSERT INTO backtest_archive_chunks(run_id,part,blob_sha256) VALUES(103,0,?1),(103,1,?2)",
                rusqlite::params![pos_hash, log_hash],
            )?;
            Ok(())
        })
        .unwrap();
    let run_logs = get(&r, &format!("/api/studies/{sid}/backtests/103/logs")).await;
    assert!(
        run_logs["content"]
            .as_str()
            .is_some_and(|s| s.contains("cas warn") && s.contains("[RISK_SUMMARY]")),
        "{run_logs}"
    );

    // Report endpoint: single with monthly+top_dd, group, 404, 400 on invalid top_dd
    let rep_single = get(
        &r,
        &format!("/api/studies/{sid}/backtests/report/solo_one?monthly=true&top_dd=3"),
    )
    .await;
    assert_eq!(rep_single["kind"], "single");
    assert!(
        rep_single["monthly"]
            .as_array()
            .is_some_and(|a| !a.is_empty())
    );
    assert!(rep_single["reject_stats"].is_object());
    assert_eq!(rep_single["log_diagnostics"]["source"], "archive");
    assert_eq!(rep_single["log_diagnostics"]["warn_count"], 1);
    assert_eq!(rep_single["log_diagnostics"]["risk_summary_total"], 1);
    assert!(rep_single["index_exposures"].is_object());

    let rep_group = get(
        &r,
        &format!(
            "/api/studies/{sid}/backtests/report/g:{}?monthly=true",
            &gid[..10]
        ),
    )
    .await;
    assert_eq!(rep_group["kind"], "group");
    assert_eq!(rep_group["composite"]["overlap_days"], 3);
    assert!(
        rep_group["yearly"]
            .as_array()
            .is_some_and(|a| !a.is_empty())
    );
    assert!(
        rep_group["monthly"]
            .as_array()
            .is_some_and(|a| !a.is_empty())
    );

    api(
        &r,
        Method::GET,
        &format!("/api/studies/{sid}/backtests/report/nonexistent"),
        None,
        StatusCode::NOT_FOUND,
    )
    .await;
    for bad_dd in [0, 21] {
        api(
            &r,
            Method::GET,
            &format!("/api/studies/{sid}/backtests/report/solo_one?top_dd={bad_dd}"),
            None,
            StatusCode::BAD_REQUEST,
        )
        .await;
    }

    // Compare targets valid + invalid (<2 targets)
    let cmp = get(
        &r,
        &format!("/api/studies/{sid}/backtests/compare-targets?targets=grp,solo_one&baseline=grp&sort=sharpe"),
    )
    .await;
    assert_eq!(cmp["rows"].as_array().unwrap().len(), 2);
    assert_eq!(cmp["overlap_days"], 3);
    assert_eq!(
        cmp["correlation_matrix"]["ids"].as_array().unwrap().len(),
        2
    );
    assert_eq!(cmp["correlation_matrix"]["pair_overlap_days"][0][1], 3);
    let non_base = cmp["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["is_baseline"] == false)
        .unwrap();
    assert_eq!(non_base["excess_vs_baseline"]["overlap_days"], 3);
    assert!(non_base["utilization"].is_object());
    assert!(non_base["total_rejected"].is_number());
    assert!(non_base["index_exposures"].is_object());
    api(
        &r,
        Method::GET,
        &format!("/api/studies/{sid}/backtests/compare-targets?targets=grp"),
        None,
        StatusCode::BAD_REQUEST,
    )
    .await;
    // Duplicate target -> 400
    api(
        &r,
        Method::GET,
        &format!("/api/studies/{sid}/backtests/compare-targets?targets=grp,grp"),
        None,
        StatusCode::BAD_REQUEST,
    )
    .await;
    // Default baseline + all sort fields
    for sort in ["created", "calmar", "cagr", "maxdd"] {
        let c = get(
            &r,
            &format!(
                "/api/studies/{sid}/backtests/compare-targets?targets=grp,solo_one&sort={sort}"
            ),
        )
        .await;
        assert_eq!(c["rows"].as_array().unwrap().len(), 2);
    }
    // Config/date/segment mismatch warnings in compare-targets
    m.db_pool()
        .write_tx(|tx| -> Result<(), qsuite_jobs::JobsError> {
            tx.execute(
                "UPDATE backtest_runs SET end_date='2024-11-30', config_json='{\"slippage_bps\":5}' WHERE id=103",
                [],
            )?;
            Ok(())
        })
        .unwrap();
    let warned = get(
        &r,
        &format!("/api/studies/{sid}/backtests/compare-targets?targets=grp,solo_one&baseline=grp"),
    )
    .await;
    assert!(
        warned["warnings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|w| w.as_str().unwrap_or("").contains("date range"))
    );

    // Backtest meta PATCH on group & single + tag/archived filters
    api(
        &r,
        Method::PATCH,
        &format!("/api/studies/{sid}/backtests/targets/grp/meta"),
        Some(json!({"add_tags":["best"],"note":"kept","archived":true})),
        StatusCode::OK,
    )
    .await;
    assert_eq!(
        get(&r, &format!("/api/studies/{sid}/backtests/experiments")).await["total"],
        1
    );
    assert_eq!(
        get(
            &r,
            &format!("/api/studies/{sid}/backtests/experiments?include_archived=true&tag=best")
        )
        .await["total"],
        1
    );
    api(
        &r,
        Method::PATCH,
        &format!("/api/studies/{sid}/backtests/targets/solo_one/meta"),
        Some(json!({"add_tags":["solo"],"note":"s_note","archived":false})),
        StatusCode::OK,
    )
    .await;

    // Combine meta PATCH + list with status=ended, tag, include_archived
    api(
        &r,
        Method::PATCH,
        &format!("/api/studies/{sid}/combine-runs/{combo_task_id}/meta"),
        Some(json!({"add_tags":["cand"],"archived":true,"note":"c_note"})),
        StatusCode::OK,
    )
    .await;
    assert_eq!(
        get(&r, &format!("/api/studies/{sid}/combine-runs?status=ended"))
            .await
            .as_array()
            .unwrap()
            .len(),
        0
    );
    assert_eq!(
        get(
            &r,
            &format!("/api/studies/{sid}/combine-runs?status=ended&tag=cand&include_archived=true")
        )
        .await
        .as_array()
        .unwrap()
        .len(),
        1
    );

    // Factor-set meta PATCH + list with tag, include_archived
    api(
        &r,
        Method::PATCH,
        &format!("/api/studies/{sid}/factor-sets/{fset_id}/meta"),
        Some(json!({"add_tags":["old"],"archived":true,"note":"fs_note"})),
        StatusCode::OK,
    )
    .await;
    assert_eq!(
        get(&r, &format!("/api/studies/{sid}/factor-sets"))
            .await
            .as_array()
            .unwrap()
            .len(),
        0
    );
    assert_eq!(
        get(
            &r,
            &format!("/api/studies/{sid}/factor-sets?tag=old&include_archived=true")
        )
        .await
        .as_array()
        .unwrap()
        .len(),
        1
    );
}

fn __test_create_in_study(
    store: &qsuite_factor_service::FactorService,
    study_id: i64,
    name: Option<&str>,
    description: Option<&str>,
    expr_toml: &str,
    parents: &[String],
) -> qsuite_factor_service::FactorRecord {
    let study = store.resolve_study(Some(&study_id.to_string())).unwrap();
    let market = study.market.parse::<qsuite_core::MarketDomain>().unwrap();
    let checked = qsuite_factor::compile_expr(market, expr_toml).unwrap();
    let parent_ids: Vec<i64> = parents
        .iter()
        .map(|p| store.resolve_factor_id(market, p).unwrap())
        .collect();
    let outcome = store
        .create_factor(qsuite_factor_service::CreateFactorCmd {
            market,
            name,
            description,
            definition: qsuite_factor_service::FactorDefinition::Expr {
                checked: &checked,
                parents: &parent_ids,
            },
            origin: qsuite_factor_service::FactorCreateOrigin::Manual { watermark: None },
            on_duplicate: qsuite_factor_service::DuplicatePolicy::ReuseOriented,
        })
        .unwrap();
    let id = match outcome {
        qsuite_factor_service::CreateFactorOutcome::Created { factor }
        | qsuite_factor_service::CreateFactorOutcome::ReusedExisting { factor, .. } => factor.id,
    };
    store
        .attach_factor_to_study(
            study_id,
            id,
            qsuite_factor_service::StudyFactorOrigin::Manual,
        )
        .unwrap()
}

fn __test_create_default(
    store: &qsuite_factor_service::FactorService,
    name: Option<&str>,
    description: Option<&str>,
    expr_toml: &str,
    parents: &[String],
) -> qsuite_factor_service::FactorRecord {
    let study_id = store.resolve_study(None).unwrap().id;
    __test_create_in_study(store, study_id, name, description, expr_toml, parents)
}

#[tokio::test]
async fn factor_create_validation_check_with_arena_and_arena_factor_filters_http() {
    let (_dir, _m, r) = fixture(None);

    // Invalid watermark date -> 422.
    let bad_wm = api(
        &r,
        Method::POST,
        "/api/factors",
        Some(json!({
            "toml": "[steps]\noutput = 'close'",
            "watermark": "not-a-date"
        })),
        StatusCode::UNPROCESSABLE_ENTITY,
    )
    .await;
    assert!(
        bad_wm["error"]["message"]
            .as_str()
            .unwrap()
            .contains("invalid watermark date"),
        "{bad_wm}"
    );

    // Invalid market on POST /api/factors -> 400.
    let bad_mkt = api(
        &r,
        Method::POST,
        "/api/factors",
        Some(json!({
            "market": "mars",
            "toml": "[steps]\noutput = 'close'"
        })),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert_eq!(bad_mkt["error"]["code"], "invalid_market");

    // Valid parent + valid watermark -> 201, child references parent id.
    let parent = api(
        &r,
        Method::POST,
        "/api/factors",
        Some(json!({
            "name": "p_base",
            "toml": "[steps]\noutput = 'close'",
            "watermark": "2024-06-30"
        })),
        StatusCode::CREATED,
    )
    .await;
    let parent_id = parent["id"].as_i64().unwrap();
    assert_eq!(parent["discovery_end_date"], "2024-06-30");

    let child = api(
        &r,
        Method::POST,
        "/api/factors",
        Some(json!({
            "name": "c_derived",
            "toml": "[steps]\noutput = 'open'",
            "watermark": "2024-05-01",
            "parents": [parent_id.to_string()]
        })),
        StatusCode::CREATED,
    )
    .await;
    assert_eq!(child["parent_ids"], json!([parent_id]));
    assert_eq!(child["discovery_end_date"], "2024-06-30");

    // Creating a factor with `study` attaches it atomically and rejects market mismatch without creating an orphan.
    let study_id = create_study(&r, "create_attach_study").await;
    let attached = api(
        &r,
        Method::POST,
        "/api/factors",
        Some(json!({
            "toml": "[steps]\noutput = 'high - close'",
            "name": "auto_attached_f1",
            "study": study_id.to_string(),
        })),
        StatusCode::CREATED,
    )
    .await;
    let attached_id = attached["id"].as_i64().unwrap();
    let study_factors = get(&r, &format!("/api/factors?study_id={study_id}")).await;
    let study_items = study_factors
        .as_array()
        .or_else(|| study_factors.get("items").and_then(Value::as_array))
        .unwrap();
    assert!(
        study_items
            .iter()
            .any(|item| item["factor"]["id"].as_i64() == Some(attached_id)),
        "expected factor {attached_id} in study {study_id}: {study_factors}"
    );
    let mismatch = api(
        &r,
        Method::POST,
        "/api/factors",
        Some(json!({
            "market": "crypto",
            "toml": "[steps]\noutput = 'high - low'",
            "name": "orphan_mismatch",
            "study": study_id.to_string(),
        })),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert_eq!(mismatch["error"]["code"], "invalid_request");
    let orphan_count: i64 = _m
        .db_pool()
        .read()
        .query_row(
            "SELECT COUNT(*) FROM factors WHERE name = 'orphan_mismatch'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(orphan_count, 0);

    // Check against an existing mining arena resolves market from arena.
    let arena_id = create_mining_arena(&r, "check_arena_http", "all-stock").await;
    let checked = api(
        &r,
        Method::POST,
        "/api/factors/check",
        Some(json!({
            "toml": "[steps]\noutput = 'high'",
            "mining_arena": arena_id.to_string()
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(checked["ok"], true);
    assert_eq!(checked["market"], "cn_a");

    // Mining arena factors & rejections endpoints accept query filters cleanly.
    let factors = get(
        &r,
        &format!("/api/mining-arenas/{arena_id}/factors?status=accepted&limit=20&offset=0"),
    )
    .await;
    assert_eq!(factors["total"], 0);
    assert_eq!(factors["items"].as_array().unwrap().len(), 0);
    let rejections = get(
        &r,
        &format!(
            "/api/mining-arenas/{arena_id}/rejections?origin=llm&reason=quality_failed&limit=20&offset=0"
        ),
    )
    .await;
    assert_eq!(rejections["total"], 0);
    assert_eq!(rejections["items"].as_array().unwrap().len(), 0);

    // Authoring endpoints enforce market-scoped builtin shadowing guard.
    let err_check_cna = api(
        &r,
        Method::POST,
        "/api/factors/check",
        Some(json!({
            "toml": "[steps]\nid_vol = 'close'\noutput = 'id_vol'",
            "mining_arena": arena_id.to_string()
        })),
        StatusCode::UNPROCESSABLE_ENTITY,
    )
    .await;
    assert_eq!(err_check_cna["error"]["code"], "invalid_factor");
    assert!(
        err_check_cna["error"]["message"]
            .as_str()
            .unwrap()
            .contains("shadows built-in field 'id_vol'"),
        "{err_check_cna}"
    );
    let ok_check_cna_fr = api(
        &r,
        Method::POST,
        "/api/factors/check",
        Some(json!({
            "toml": "[steps]\nfunding_rate = 'close - open'\noutput = 'funding_rate'",
            "mining_arena": arena_id.to_string()
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(ok_check_cna_fr["ok"], true);
    assert_eq!(ok_check_cna_fr["market"], "cn_a");

    let err_create_cna = api(
        &r,
        Method::POST,
        "/api/factors",
        Some(json!({
            "market": "cn_a",
            "name": "shadow_id_vol",
            "toml": "[steps]\nid_vol = 'close'\noutput = 'id_vol'"
        })),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert!(
        err_create_cna["error"]["message"]
            .as_str()
            .unwrap()
            .contains("shadows built-in field 'id_vol'"),
        "{err_create_cna}"
    );
    let ok_create_cna_fr = api(
        &r,
        Method::POST,
        "/api/factors",
        Some(json!({
            "market": "cn_a",
            "name": "cross_mkt_funding_rate",
            "toml": "[steps]\nfunding_rate = 'close - open'\noutput = 'funding_rate'"
        })),
        StatusCode::CREATED,
    )
    .await;
    assert!(ok_create_cna_fr["id"].is_i64());

    let err_create_crypto = api(
        &r,
        Method::POST,
        "/api/factors",
        Some(json!({
            "market": "crypto",
            "name": "shadow_crypto_fr",
            "toml": "[steps]\nfunding_rate = 'close'\noutput = 'funding_rate'"
        })),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert!(
        err_create_crypto["error"]["message"]
            .as_str()
            .unwrap()
            .contains("shadows built-in field 'funding_rate'"),
        "{err_create_crypto}"
    );
    let ok_create_crypto_id_vol = api(
        &r,
        Method::POST,
        "/api/factors",
        Some(json!({
            "market": "crypto",
            "name": "cross_mkt_id_vol",
            "toml": "[steps]\nid_vol = 'close - open'\noutput = 'id_vol'"
        })),
        StatusCode::CREATED,
    )
    .await;
    assert!(ok_create_crypto_id_vol["id"].is_i64());
}

#[tokio::test]
async fn rolling_factor_set_slice_detail_http() {
    let (_dir, manager, r) = fixture(None);
    let created = api(
        &r,
        Method::POST,
        "/api/studies",
        Some(json!({
            "name": "roll_slice_http_study",
            "universe": "000300.SH",
            "benchmark": "000300.SH",
            "min_list_days": 60,
            "neutralize": "market",
            "exec_price": "open",
            "segments": [{"name": "研发期", "start_date": "2024-01-02", "end_date": "2024-12-31"}],
            "phases": [
                {"phase_kind": "factor_screening", "segment_seq": 1},
                {"phase_kind": "factor_combine", "segment_seq": 1}
            ]
        })),
        StatusCode::CREATED,
    )
    .await;
    let study_id = created["id"].as_i64().unwrap();
    let store = manager.factor_service();
    let f1 = __test_create_in_study(
        &store,
        study_id,
        Some("rs_f1"),
        None,
        "[steps]\noutput='close'",
        &[],
    );
    let f2 = __test_create_in_study(
        &store,
        study_id,
        Some("rs_f2"),
        None,
        "[steps]\noutput='open'",
        &[],
    );
    let f3 = __test_create_in_study(
        &store,
        study_id,
        Some("rs_f3"),
        None,
        "[steps]\noutput='high'",
        &[],
    );

    let mut set_id = 0i64;
    manager
        .db_pool()
        .write_tx(|tx| {
            let spec = json!({
                "rolling": {
                    "step_bars": 20,
                    "window_bars": 60,
                    "eval_horizon": 5,
                    "head_quantile": 0.05
                }
            })
            .to_string();
            tx.execute(
                "INSERT INTO study_factor_sets(study_id,name,source_kind,spec_json,factor_count,created_at,updated_at)
                 VALUES(?1,'roll_http','derived',?2,3,'2026-01-01T00:00:00Z','2026-01-01T00:00:00Z')",
                rusqlite::params![study_id, spec],
            )?;
            set_id = tx.last_insert_rowid();
            for (fid, active) in [(f1.id, 1), (f2.id, 2), (f3.id, 1)] {
                tx.execute(
                    "INSERT INTO study_factor_set_items(set_id,factor_id,folded_count,active_slices,total_slices)
                     VALUES(?1,?2,0,?3,2)",
                    rusqlite::params![set_id, fid, active],
                )?;
            }
            tx.execute(
                "INSERT INTO study_factor_set_slices(set_id,segment_seq,slice_seq,window_start,window_end,effective_date,eval_config_hash,factor_ids_json,replaced_count,jaccard_prev,created_at)
                 VALUES(?1,1,0,'2024-01-02','2024-04-01','2024-04-10','h_http_0',?2,0,NULL,'2026-01-01T00:00:00Z')",
                rusqlite::params![set_id, json!([f1.id, f2.id]).to_string()],
            )?;
            tx.execute(
                "INSERT INTO study_factor_set_slices(set_id,segment_seq,slice_seq,window_start,window_end,effective_date,eval_config_hash,factor_ids_json,replaced_count,jaccard_prev,created_at)
                 VALUES(?1,1,1,'2024-02-01','2024-05-01','2024-05-10','h_http_1',?2,1,?3,'2026-01-01T00:00:00Z')",
                rusqlite::params![set_id, json!([f2.id, f3.id]).to_string(), 1.0_f64 / 3.0_f64],
            )?;
            for (eid, fid, hash, sd, ed, ir) in [
                (99001, f1.id, "h_http_0", "2024-01-02", "2024-04-01", 1.35),
                (99002, f2.id, "h_http_0", "2024-01-02", "2024-04-01", 2.05),
                (99003, f2.id, "h_http_1", "2024-02-01", "2024-05-01", 1.75),
                (99004, f3.id, "h_http_1", "2024-02-01", "2024-05-01", 2.45),
            ] {
                tx.execute(
                    "INSERT INTO factor_evals(id,factor_id,eval_config_hash,market,bar_interval,fee_bps,data_latest_date,start_date,end_date,trading_days,universe,benchmark,min_list_days,neutralize,exec_price,truncation,decay,booksize,ic_horizon,param_overrides_json,ic_periods,excess_pnl,total_excess_return,ann_excess_return,ann_raw_return,ir,max_drawdown,max_dd_days,win_days_ratio,avg_long_count,avg_pool_count,limit_up_blocked_count,limit_up_blocked_ratio,limit_down_blocked_count,suspended_blocked_count,detail_json,evaluated_at)
                     VALUES(?1,?2,?3,'cn_a','1d',0.0,?5,?4,?5,60,'all-stock','000300.SH',0,'none','open',0.08,0,1.0,1,'{}',10,1,0.1,0.1,0.1,?6,0,0,0.5,10,100,0,0,0,0,'{}','2026-01-01T00:00:00Z')",
                    rusqlite::params![eid, fid, hash, sd, ed, ir],
                )?;
            }
            Ok::<_, rusqlite::Error>(())
        })
        .unwrap();

    let list = get(&r, &format!("/api/studies/{study_id}/factor-sets")).await;
    let entry = list
        .as_array()
        .unwrap()
        .iter()
        .find(|v| v["id"] == set_id)
        .unwrap();
    assert_eq!(entry["slice_count"], 2);

    let s0 = get(
        &r,
        &format!("/api/studies/{study_id}/factor-sets/{set_id}/slices/0"),
    )
    .await;
    assert_eq!(s0["slice"]["slice_seq"], 0);
    assert!(s0["prev_slice_seq"].is_null());
    assert_eq!(s0["items"][0]["factor_id"], f1.id);
    assert_eq!(s0["items"][0]["ir"], 1.35);
    assert_eq!(s0["items"][1]["ir"], 2.05);

    let s1 = get(
        &r,
        &format!("/api/studies/{study_id}/factor-sets/{set_id}/slices/1"),
    )
    .await;
    assert_eq!(s1["slice"]["slice_seq"], 1);
    assert_eq!(s1["prev_slice_seq"], 0);
    assert_eq!(s1["added_ids"], json!([f3.id]));
    assert_eq!(s1["dropped_ids"], json!([f1.id]));
    assert_eq!(s1["items"][0]["ir"], 1.75);
    assert_eq!(s1["items"][1]["ir"], 2.45);
    assert_eq!(s1["dropped_items"][0]["factor_id"], f1.id);
    assert!(s1["dropped_items"][0]["ir"].is_null());

    api(
        &r,
        Method::GET,
        &format!("/api/studies/{study_id}/factor-sets/{set_id}/slices/99"),
        None,
        StatusCode::NOT_FOUND,
    )
    .await;
}

#[tokio::test]
async fn factor_set_watermark_mode_and_source_filter_http_contract() {
    let (_dir, manager, r) = fixture(None);
    let created = api(
        &r,
        Method::POST,
        "/api/studies",
        Some(json!({
            "name": "wm_http_study",
            "universe": "all-stock",
            "benchmark": "000300.SH",
            "neutralize": "none",
            "exec_price": "open",
            "ignore_discovery_watermark": false,
            "segments": [
                {"name": "train", "start_date": "2018-01-02", "end_date": "2024-12-31"},
                {"name": "holdout", "start_date": "2025-01-02", "end_date": "2026-12-31"}
            ],
            "phases": [
                {"phase_kind": "factor_screening", "segment_seq": 1},
                {"phase_kind": "factor_combine", "segment_seq": 1},
                {"phase_kind": "holdout_audit", "segment_seq": 2}
            ]
        })),
        StatusCode::CREATED,
    )
    .await;
    let study_id = created["id"].as_i64().unwrap();
    let store = manager.factor_service();
    let f_llm = __test_create_in_study(
        &store,
        study_id,
        Some("http_llm_2024"),
        None,
        "[steps]\noutput='close'",
        &[],
    );
    let f_man = __test_create_in_study(
        &store,
        study_id,
        Some("http_man_2024"),
        None,
        "[steps]\noutput='open'",
        &[],
    );
    let f_late = __test_create_in_study(
        &store,
        study_id,
        Some("http_llm_2025"),
        None,
        "[steps]\noutput='high'",
        &[],
    );
    manager
        .db_pool()
        .write_tx(|tx| {
            tx.execute(
                "UPDATE factors SET source='llm', discovery_end_date='2024-12-14' WHERE id=?1",
                [f_llm.id],
            )?;
            tx.execute(
                "UPDATE factors SET source='manual', discovery_end_date='2024-12-14' WHERE id=?1",
                [f_man.id],
            )?;
            tx.execute(
                "UPDATE factors SET source='llm', discovery_end_date='2025-12-14' WHERE id=?1",
                [f_late.id],
            )?;
            for fid in [f_llm.id, f_man.id, f_late.id] {
                tx.execute(
                    "UPDATE study_factors SET status='evaluated' WHERE study_id=?1 AND factor_id=?2",
                    rusqlite::params![study_id, fid],
                )?;
            }
            Ok::<_, rusqlite::Error>(())
        })
        .unwrap();

    // Preview filters by sources / exclude_sources / max_discovery_end_date.
    let preview = api(
        &r,
        Method::POST,
        &format!("/api/studies/{study_id}/factor-sets/preview"),
        Some(json!({
            "sources": ["llm"],
            "exclude_sources": ["manual"],
            "max_discovery_end_date": "2024-12-31"
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(preview["selected_count"], 1);
    assert_eq!(preview["items"][0]["factor_id"], f_llm.id);

    // Creating a rolling factor set with watermark_mode="segment_end" and exclude_sources=["manual"] succeeds.
    factor_set_builds::hold_for_worker(&manager);
    let roll = api(
        &r,
        Method::POST,
        &format!("/api/studies/{study_id}/factor-sets"),
        Some(json!({
            "name": "roll_seg_end_http",
            "source_kind": "derived",
            "spec": {
                "exclude_sources": ["manual"],
                "max_discovery_end_date": "2024-12-31",
                "rolling": {
                    "step_bars": 20,
                    "window_bars": 60,
                    "eval_horizon": 5,
                    "watermark_mode": "segment_end"
                }
            }
        })),
        StatusCode::ACCEPTED,
    )
    .await;
    assert_eq!(roll["spec"]["exclude_sources"], json!(["manual"]));
    assert_eq!(roll["spec"]["max_discovery_end_date"], "2024-12-31");
    assert_eq!(roll["spec"]["rolling"]["watermark_mode"], "segment_end");
    assert_eq!(roll["status"], "queued");

    // watermark_mode="ignore" is rejected with 422.
    api(
        &r,
        Method::POST,
        &format!("/api/studies/{study_id}/factor-sets"),
        Some(json!({
            "name": "bad_ignore",
            "source_kind": "derived",
            "spec": {
                "rolling": {
                    "step_bars": 20,
                    "window_bars": 60,
                    "eval_horizon": 5,
                    "watermark_mode": "ignore"
                }
            }
        })),
        StatusCode::UNPROCESSABLE_ENTITY,
    )
    .await;

    // max_discovery_end_date > segment.end_date on strict study is rejected with 400.
    api(
        &r,
        Method::POST,
        &format!("/api/studies/{study_id}/factor-sets"),
        Some(json!({
            "name": "bad_over_end",
            "source_kind": "derived",
            "spec": {
                "max_discovery_end_date": "2025-01-01"
            }
        })),
        StatusCode::BAD_REQUEST,
    )
    .await;
    factor_set_builds::cancel_and_drain(&manager, &[roll["build_task_id"].as_i64().unwrap()]).await;
}

#[tokio::test]
async fn factor_set_neutralize_enum_validation_and_override_semantics() {
    let (_dir, manager, r) = fixture(None);
    let created = api(
        &r,
        Method::POST,
        "/api/studies",
        Some(json!({
            "name": "neut_http_study",
            "universe": "all-stock",
            "benchmark": "000300.SH",
            "neutralize": "sector_size",
            "exec_price": "open",
            "segments": [
                {"name": "train", "start_date": "2018-01-02", "end_date": "2024-12-31"}
            ],
            "phases": [
                {"phase_kind": "factor_screening", "segment_seq": 1},
                {"phase_kind": "factor_combine", "segment_seq": 1}
            ]
        })),
        StatusCode::CREATED,
    )
    .await;
    let study_id = created["id"].as_i64().unwrap();
    let store = manager.factor_service();
    let f1 = __test_create_in_study(
        &store,
        study_id,
        Some("neut_http_f1"),
        None,
        "[steps]\noutput='close'",
        &[],
    );
    manager
        .db_pool()
        .write_tx(|tx| {
            tx.execute(
                "UPDATE study_factors SET status='evaluated' WHERE study_id=?1 AND factor_id=?2",
                rusqlite::params![study_id, f1.id],
            )?;
            Ok::<_, rusqlite::Error>(())
        })
        .unwrap();

    // Preview with canonical snake_case matching study neutralize succeeds.
    let p_same = api(
        &r,
        Method::POST,
        &format!("/api/studies/{study_id}/factor-sets/preview"),
        Some(json!({"neutralize": "sector_size"})),
        StatusCode::OK,
    )
    .await;
    assert_eq!(p_same["selected_count"], 1);

    // Preview with legacy lowercase alias matching study neutralize succeeds.
    let p_alias = api(
        &r,
        Method::POST,
        &format!("/api/studies/{study_id}/factor-sets/preview"),
        Some(json!({"neutralize": "sectorsize"})),
        StatusCode::OK,
    )
    .await;
    assert_eq!(p_alias["selected_count"], 1);

    // Preview with explicit null neutralize succeeds.
    let p_null = api(
        &r,
        Method::POST,
        &format!("/api/studies/{study_id}/factor-sets/preview"),
        Some(json!({"neutralize": null})),
        StatusCode::OK,
    )
    .await;
    assert_eq!(p_null["selected_count"], 1);

    // Preview with a different neutralize mode is rejected rather than silently ignored.
    let p_override = api(
        &r,
        Method::POST,
        &format!("/api/studies/{study_id}/factor-sets/preview"),
        Some(json!({"neutralize": "market"})),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert!(
        p_override["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("neutralize override preview is not supported")
    );

    // Static create with same neutralize as study succeeds synchronously (201, ready, no async task).
    let same_created = api(
        &r,
        Method::POST,
        &format!("/api/studies/{study_id}/factor-sets"),
        Some(json!({
            "name": "same_neut_static",
            "source_kind": "derived",
            "spec": {"neutralize": "sector_size"}
        })),
        StatusCode::CREATED,
    )
    .await;
    assert_eq!(same_created["status"], "ready");
    assert!(same_created["build_task_id"].is_null());
    assert_eq!(same_created["spec"]["neutralize"], "sector_size");

    // Legacy lowercase alias is accepted and serialized canonically as snake_case.
    let alias_created = api(
        &r,
        Method::POST,
        &format!("/api/studies/{study_id}/factor-sets"),
        Some(json!({
            "name": "alias_neut_static",
            "source_kind": "derived",
            "spec": {"neutralize": "sectorsize"}
        })),
        StatusCode::CREATED,
    )
    .await;
    assert_eq!(alias_created["status"], "ready");
    assert_eq!(alias_created["spec"]["neutralize"], "sector_size");

    // Static create overriding neutralize without PIT or rolling is rejected with 400.
    let bad_override = api(
        &r,
        Method::POST,
        &format!("/api/studies/{study_id}/factor-sets"),
        Some(json!({
            "name": "bad_override_static",
            "source_kind": "derived",
            "spec": {"neutralize": "market"}
        })),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert!(
        bad_override["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("point-in-time")
    );

    // PIT create overriding neutralize is accepted asynchronously (202).
    factor_set_builds::hold_for_worker(&manager);
    let pit_override = api(
        &r,
        Method::POST,
        &format!("/api/studies/{study_id}/factor-sets"),
        Some(json!({
            "name": "pit_override",
            "source_kind": "derived",
            "spec": {"neutralize": "market", "eval_end": "2023-12-29"}
        })),
        StatusCode::ACCEPTED,
    )
    .await;
    assert_eq!(pit_override["spec"]["neutralize"], "market");
    assert_eq!(pit_override["status"], "queued");
    assert!(pit_override["build_task_id"].is_i64());

    // Crypto study must reject non-'none' neutralize on both preview and create.
    let crypto_created = api(
        &r,
        Method::POST,
        "/api/studies",
        Some(json!({
            "market": "crypto",
            "bar_interval": "1h",
            "fee_bps": 5.0,
            "name": "crypto_neut_http",
            "universe": "BTCUSDT-PERP.BINANCE",
            "benchmark": "BTCUSDT.BINANCE",
            "min_list_days": 0,
            "neutralize": "none",
            "exec_price": "open",
            "segments": [
                {"name": "train", "start_date": "2024-01-01", "end_date": "2024-12-31"}
            ],
            "phases": [
                {"phase_kind": "factor_screening", "segment_seq": 1},
                {"phase_kind": "factor_combine", "segment_seq": 1}
            ]
        })),
        StatusCode::CREATED,
    )
    .await;
    let crypto_id = crypto_created["id"].as_i64().unwrap();
    let crypto_preview_err = api(
        &r,
        Method::POST,
        &format!("/api/studies/{crypto_id}/factor-sets/preview"),
        Some(json!({"neutralize": "sector_size"})),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert!(
        crypto_preview_err["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("crypto")
    );
    let crypto_create_err = api(
        &r,
        Method::POST,
        &format!("/api/studies/{crypto_id}/factor-sets"),
        Some(json!({
            "name": "bad_crypto_neut",
            "source_kind": "derived",
            "spec": {"neutralize": "sector_size"}
        })),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert!(
        crypto_create_err["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("crypto")
    );
    api(
        &r,
        Method::POST,
        &format!("/api/studies/{crypto_id}/factor-sets/preview"),
        Some(json!({"neutralize": "none"})),
        StatusCode::OK,
    )
    .await;
    factor_set_builds::cancel_and_drain(
        &manager,
        &[pit_override["build_task_id"].as_i64().unwrap()],
    )
    .await;
}

#[tokio::test]
async fn mining_arena_admission_gates_http_tighten_pipelines_and_gp_task_filter() {
    let (_dir, manager, router) = fixture(None);
    // Check admission and task filtering without starting detached mining work.
    manager.disable_auto_dispatch();

    // 1. Default neutralization & min_list_days align with HTTP / Web UI (sector, 60).
    let def_arena = api(
        &router,
        Method::POST,
        "/api/mining-arenas",
        Some(json!({
            "name": "default_contract_arena",
            "universe": "all-stock",
            "benchmark": "000300.SH",
            "start_date": "2020-01-02",
            "end_date": "2024-12-31"
        })),
        StatusCode::CREATED,
    )
    .await;
    assert_eq!(def_arena["neutralize"], "sector");
    assert_eq!(def_arena["min_list_days"], 60);
    assert!(def_arena["max_two_sided_turnover"].is_null());

    // 2. Create sector_size arena with admission gates, update & clear while unlocked.
    let arena = api(
        &router,
        Method::POST,
        "/api/mining-arenas",
        Some(json!({
            "name": "cn_a_sector_size_2018_2024",
            "description": "strict sector_size arena",
            "market": "cn_a",
            "universe": "all-stock",
            "benchmark": "000300.SH",
            "neutralize": "sector_size",
            "exec_price": "open",
            "min_list_days": 60,
            "fee_bps": 0.0,
            "start_date": "2018-01-02",
            "end_date": "2024-12-31",
            "max_two_sided_turnover": 0.60,
            "min_margin_bps": 15.0,
            "min_rank_autocorr_1d": 0.50
        })),
        StatusCode::CREATED,
    )
    .await;
    let arena_id = arena["id"].as_i64().unwrap();
    assert_eq!(arena["neutralize"], "sector_size");
    assert_eq!(arena["max_two_sided_turnover"], 0.60);
    assert_eq!(arena["min_margin_bps"], 15.0);
    assert_eq!(arena["min_rank_autocorr_1d"], 0.50);

    // Clear one field via explicit null, leave others omitted.
    let cleared = api(
        &router,
        Method::PUT,
        &format!("/api/mining-arenas/{arena_id}"),
        Some(json!({ "max_two_sided_turnover": null })),
        StatusCode::OK,
    )
    .await;
    assert!(cleared["arena"]["max_two_sided_turnover"].is_null());
    assert_eq!(cleared["arena"]["min_margin_bps"], 15.0);
    assert_eq!(cleared["arena"]["min_rank_autocorr_1d"], 0.50);

    // Restore max_two_sided_turnover before submitting tasks.
    let restored = api(
        &router,
        Method::PUT,
        &format!("/api/mining-arenas/{arena_id}"),
        Some(json!({ "max_two_sided_turnover": 0.60 })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(restored["arena"]["max_two_sided_turnover"], 0.60);

    // 3. Submit GP run with looser gate -> persisted config must be tightened, and GET /api/tasks?mining_arena_id= must include it.
    let gp = api(
        &router,
        Method::POST,
        &format!("/api/mining-arenas/{arena_id}/gp-runs"),
        Some(json!({
            "name": "gp_tighten_check",
            "config": {
                "fitness": { "min_rank_autocorr": 0.20 },
                "quality_gate": {
                    "max_two_sided_turnover": 1.50,
                    "min_margin_bps": 1.0,
                    "min_rank_autocorr_1d": 0.10
                }
            }
        })),
        StatusCode::ACCEPTED,
    )
    .await;
    let gp_task_id = gp["task_id"].as_i64().unwrap();
    let gp_cfg: serde_json::Value =
        serde_json::from_str(gp["config_json"].as_str().unwrap()).unwrap();
    assert_eq!(gp_cfg["quality_gate"]["max_two_sided_turnover"], 0.60);
    assert_eq!(gp_cfg["quality_gate"]["min_margin_bps"], 15.0);
    assert_eq!(gp_cfg["quality_gate"]["min_rank_autocorr_1d"], 0.50);
    assert_eq!(gp_cfg["fitness"]["min_rank_autocorr"], 0.50);

    // Regression: GET /api/tasks?mining_arena_id={arena_id} must return GP runs!
    let arena_tasks = get(
        &router,
        &format!("/api/tasks?mining_arena_id={arena_id}&kind=gp"),
    )
    .await;
    let items = arena_tasks["items"].as_array().unwrap();
    assert!(
        items
            .iter()
            .any(|t| t["task_id"].as_i64() == Some(gp_task_id)),
        "expected GP task #{gp_task_id} in filtered tasks: {arena_tasks}"
    );

    // 4. Submit GRU mine run with looser gate -> persisted config_toml must be tightened.
    let gru = api(
        &router,
        Method::POST,
        &format!("/api/mining-arenas/{arena_id}/gru-runs"),
        Some(json!({
            "mode": "mine",
            "device": "cpu",
            "mine_config": {
                "walk_forward": {
                    "window_mode": "rolling",
                    "train_window": 240,
                    "valid_window": 40,
                    "retrain_every": 20,
                    "embargo_days": 11,
                    "label_mode": "cs_rank",
                    "preprocess": "cs_zscore"
                },
                "search": {
                    "strategy": "grid",
                    "max_trials": 1,
                    "max_accepted": 1,
                    "search_seed": 1,
                    "device": "cpu",
                    "feature_sets": ["ohlcv_basic"],
                    "seq_lens": [10],
                    "hidden_sizes": [16],
                    "num_layers": [1],
                    "dropouts": [0.1],
                    "losses": ["ic_loss"],
                    "label_horizons": [5],
                    "learning_rates": [0.001],
                    "epochs": 2,
                    "early_stopping_patience": 1,
                    "days_per_batch": 4,
                    "seeds_groups": [[42]]
                },
                "quality_gate": {
                    "max_two_sided_turnover": 1.80,
                    "min_margin_bps": 2.0
                }
            }
        })),
        StatusCode::ACCEPTED,
    )
    .await;
    let gru_toml: toml::Value = toml::from_str(gru["config_toml"].as_str().unwrap()).unwrap();
    assert_eq!(
        gru_toml["mine"]["quality_gate"]["max_two_sided_turnover"].as_float(),
        Some(0.60)
    );
    assert_eq!(
        gru_toml["mine"]["quality_gate"]["min_margin_bps"].as_float(),
        Some(15.0)
    );
    assert_eq!(
        gru_toml["mine"]["quality_gate"]["min_rank_autocorr_1d"].as_float(),
        Some(0.50)
    );

    // 4b. GRU train run in gated arena persists arena_admission_gate in config_toml.
    let gru_train = api(
        &router,
        Method::POST,
        &format!("/api/mining-arenas/{arena_id}/gru-runs"),
        Some(json!({
            "mode": "train",
            "device": "cpu",
            "name": "gru_train_gate_persist"
        })),
        StatusCode::ACCEPTED,
    )
    .await;
    let gru_train_toml: toml::Value =
        toml::from_str(gru_train["config_toml"].as_str().unwrap()).unwrap();
    assert_eq!(
        gru_train_toml["arena_admission_gate"]["max_two_sided_turnover"].as_float(),
        Some(0.60)
    );
    assert_eq!(
        gru_train_toml["arena_admission_gate"]["min_margin_bps"].as_float(),
        Some(15.0)
    );
    assert_eq!(
        gru_train_toml["arena_admission_gate"]["min_rank_autocorr_1d"].as_float(),
        Some(0.50)
    );

    // 4c. Out-of-range raw quality_gate thresholds on GRU mine MUST fail 400 BEFORE arena tightening.
    for bad_gate in [
        json!({ "min_rank_autocorr_1d": -1.5 }),
        json!({ "max_two_sided_turnover": -0.1 }),
    ] {
        api(
            &router,
            Method::POST,
            &format!("/api/mining-arenas/{arena_id}/gru-runs"),
            Some(json!({
                "mode": "mine",
                "device": "cpu",
                "mine_config": {
                    "walk_forward": {
                        "window_mode": "rolling",
                        "train_window": 240,
                        "valid_window": 40,
                        "retrain_every": 20,
                        "embargo_days": 11,
                        "label_mode": "cs_rank",
                        "preprocess": "cs_zscore"
                    },
                    "search": {
                        "strategy": "grid",
                        "max_trials": 1,
                        "max_accepted": 1,
                        "search_seed": 1,
                        "device": "cpu",
                        "feature_sets": ["ohlcv_basic"],
                        "seq_lens": [10],
                        "hidden_sizes": [16],
                        "num_layers": [1],
                        "dropouts": [0.1],
                        "losses": ["ic_loss"],
                        "label_horizons": [5],
                        "learning_rates": [0.001],
                        "epochs": 2,
                        "early_stopping_patience": 1,
                        "days_per_batch": 4,
                        "seeds_groups": [[42]]
                    },
                    "quality_gate": bad_gate
                }
            })),
            StatusCode::BAD_REQUEST,
        )
        .await;
    }

    // 5. Submit LLM mining job with looser gate -> persisted config_toml must be tightened.
    let model = manager
        .store()
        .list_models()
        .unwrap()
        .into_iter()
        .next()
        .unwrap();
    // Out-of-range raw quality_gate thresholds on LLM MUST fail 400 BEFORE arena tightening.
    for bad_toml in [
        "[llm]\nbatch_size = 2\n[quality_gate]\nmin_rank_autocorr_1d = -1.5\n",
        "[llm]\nbatch_size = 2\n[quality_gate]\nmax_two_sided_turnover = -0.1\n",
    ] {
        api(
            &router,
            Method::POST,
            "/api/jobs",
            Some(json!({
                "mining_arena_id": arena_id,
                "title": "llm_bad_raw_gate",
                "model_id": model.id,
                "config_toml": bad_toml,
                "cost_policy": { "window_secs": 3600 }
            })),
            StatusCode::BAD_REQUEST,
        )
        .await;
    }
    let llm_job = api(
        &router,
        Method::POST,
        "/api/jobs",
        Some(json!({
            "mining_arena_id": arena_id,
            "title": "llm_tighten_check",
            "model_id": model.id,
            "config_toml": "[llm]\nbatch_size = 2\n[quality_gate]\nmax_two_sided_turnover = 1.5\nmin_margin_bps = 2.0\n",
            "cost_policy": { "window_secs": 3600 }
        })),
        StatusCode::ACCEPTED,
    )
    .await;
    let job_id = llm_job["id"].as_i64().unwrap();
    let job_detail = get(&router, &format!("/api/jobs/{job_id}")).await;
    let llm_cfg =
        qsuite_mining::MineConfig::deserialize_toml(job_detail["config_toml"].as_str().unwrap())
            .unwrap();
    assert_eq!(llm_cfg.quality_gate.max_two_sided_turnover, Some(0.60));
    assert_eq!(llm_cfg.quality_gate.min_margin_bps, 15.0);
    assert_eq!(llm_cfg.quality_gate.min_rank_autocorr_1d, Some(0.50));

    let gp_task = manager.task(gp_task_id).unwrap();
    assert_eq!(gp_task.run_epoch, 0, "{gp_task:?}");

    // 6. Locked cn_a arena rejects modifying or clearing admission gates with 409 Conflict, leaving DB unchanged.
    for body in [
        json!({ "min_margin_bps": 5.0 }),
        json!({ "min_margin_bps": null }),
    ] {
        api(
            &router,
            Method::PUT,
            &format!("/api/mining-arenas/{arena_id}"),
            Some(body),
            StatusCode::CONFLICT,
        )
        .await;
    }
    let after_locked = get(&router, &format!("/api/mining-arenas/{arena_id}")).await;
    assert_eq!(after_locked["arena"]["min_margin_bps"], 15.0);
    assert_eq!(after_locked["arena"]["max_two_sided_turnover"], 0.60);
    assert_eq!(after_locked["arena"]["min_rank_autocorr_1d"], 0.50);

    // 7. Locked crypto arena PUT with non-null cross-sectional gates returns 400 naming unsupported fields BEFORE 409.
    let crypto_arena = api(
        &router,
        Method::POST,
        "/api/mining-arenas",
        Some(json!({
            "market": "crypto",
            "bar_interval": "1h",
            "fee_bps": 5.0,
            "name": "crypto_locked_http_gate",
            "universe": "BTCUSDT-PERP.BINANCE",
            "benchmark": "BTCUSDT-PERP.BINANCE",
            "min_list_days": 0,
            "neutralize": "none",
            "exec_price": "open",
            "start_date": "2023-01-01",
            "end_date": "2024-12-31"
        })),
        StatusCode::CREATED,
    )
    .await;
    let crypto_id = crypto_arena["id"].as_i64().unwrap();
    manager
        .factor_service()
        .create_mining_run_in_arena(
            crypto_id,
            qsuite_factor_service::CreateMiningRunInput {
                model: "test-model",
                endpoint: "http://localhost",
                config_hash: "crypto-http-lock",
                config_toml: "",
            },
        )
        .unwrap();
    let crypto_bad_put = api(
        &router,
        Method::PUT,
        &format!("/api/mining-arenas/{crypto_id}"),
        Some(json!({
            "max_two_sided_turnover": 0.50,
            "min_margin_bps": 10.0,
            "min_rank_autocorr_1d": 0.40
        })),
        StatusCode::BAD_REQUEST,
    )
    .await;
    let err_msg = crypto_bad_put["error"]["message"]
        .as_str()
        .unwrap_or_default();
    assert!(err_msg.contains("max_two_sided_turnover"), "{err_msg}");
    assert!(err_msg.contains("min_margin_bps"), "{err_msg}");
    assert!(err_msg.contains("min_rank_autocorr_1d"), "{err_msg}");
}

#[tokio::test]
async fn factor_field_groups_and_factor_set_quotas_http_end_to_end() {
    let (_dir, m, r) = fixture(None);

    // 1. /api/capabilities exposes field_group on every builtin field.
    let caps = api(&r, Method::GET, "/api/capabilities", None, StatusCode::OK).await;
    let fields = caps["factor_dsl"]["builtin_fields"].as_array().unwrap();
    let id_vol_field = fields.iter().find(|f| f["name"] == "id_vol").unwrap();
    assert_eq!(id_vol_field["field_group"], "intraday");
    let close_field = fields.iter().find(|f| f["name"] == "close").unwrap();
    assert_eq!(close_field["field_group"], "ohlcv");

    // 2. /api/factors/check returns field_groups.
    let checked = api(
        &r,
        Method::POST,
        "/api/factors/check",
        Some(json!({
            "toml": "[steps]\noutput = 'id_ret_first30m + ts_ret(close, 5)'"
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(checked["field_groups"], json!(["ohlcv", "intraday"]));

    // 3. Create study & un-curated factors (manual + llm across ohlcv, intraday, fundamental).
    let study_body = api(
        &r,
        Method::POST,
        "/api/studies",
        Some(json!({
            "name": "fg_http_e2e",
            "universe": "all-stock",
            "benchmark": "000300.SH",
            "min_list_days": 0,
            "neutralize": "none",
            "exec_price": "open",
            "segments": [{"name": "seg1", "start_date": "2020-01-02", "end_date": "2024-12-31"}],
            "phases": [{"phase_kind": "factor_screening", "segment_seq": 1}]
        })),
        StatusCode::CREATED,
    )
    .await;
    let study_id = study_body["id"].as_i64().unwrap();

    let svc = FactorService::from_pool(m.db_pool().clone());
    let arena = svc
        .create_mining_arena(qsuite_factor_service::CreateMiningArenaInput {
            market: "cn_a",
            name: "arena_fg_http",
            description: "",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 0,
            neutralize: "none",
            exec_price: "open",
            start_date: "2020-01-02",
            end_date: "2024-12-31",
            bar_interval: "1d",
            fee_bps: 0.0,
            ..Default::default()
        })
        .unwrap();

    let mk = |expr: &str, mined: bool, fitness: f64| -> i64 {
        let compiled = qsuite_factor::compile_expr(
            qsuite_core::MarketDomain::CnA,
            &format!("[steps]\noutput = '{expr}'"),
        )
        .unwrap();
        let origin = if mined {
            qsuite_factor_service::FactorCreateOrigin::Mined {
                source: qsuite_factor_service::MinedFactorSource::Llm,
                source_model: Some("test-model"),
                arena_id: arena.id,
            }
        } else {
            qsuite_factor_service::FactorCreateOrigin::Manual {
                watermark: Some("2024-06-30".parse().unwrap()),
            }
        };
        let qsuite_factor_service::CreateFactorOutcome::Created { factor } = svc
            .create_factor(qsuite_factor_service::CreateFactorCmd {
                market: qsuite_core::MarketDomain::CnA,
                name: None,
                description: None,
                definition: qsuite_factor_service::FactorDefinition::Expr {
                    checked: &compiled,
                    parents: &[],
                },
                origin,
                on_duplicate: qsuite_factor_service::DuplicatePolicy::RejectExisting,
            })
            .unwrap()
        else {
            panic!("expected new factor");
        };
        svc.attach_factor_to_study(
            study_id,
            factor.id,
            qsuite_factor_service::StudyFactorOrigin::Manual,
        )
        .unwrap();
        let detail_json = json!({
            "yearly_breakdown": [],
            "quantiles": null
        })
        .to_string();
        m.db_pool()
            .write_tx(|tx| {
                tx.execute(
                    "INSERT INTO factor_evals(factor_id,eval_config_hash,market,bar_interval,fee_bps,data_latest_date,start_date,end_date,trading_days,universe,benchmark,min_list_days,neutralize,exec_price,truncation,decay,booksize,ic_horizon,param_overrides_json,ic_periods,excess_pnl,total_excess_return,ann_excess_return,ann_raw_return,ir,fitness,max_drawdown,max_dd_days,win_days_ratio,avg_long_count,avg_pool_count,limit_up_blocked_count,limit_up_blocked_ratio,limit_down_blocked_count,suspended_blocked_count,detail_json,evaluated_at)
                     VALUES(?1,'h_http_fg','cn_a','1d',0.0,'2024-12-31','2020-01-02','2024-12-31',200,'all-stock','000300.SH',0,'none','open',0.08,0,1.0,1,'{}',20,1,0.1,0.1,0.1,2.0,?2,0,0,0.5,10,100,0,0,0,0,?3,'2025-01-01T00:00:00Z')",
                    rusqlite::params![factor.id, fitness, detail_json],
                )?;
                let eval_id = tx.last_insert_rowid();
                tx.execute(
                    "INSERT INTO study_segment_evals(study_id,factor_id,segment_seq,eval_id) VALUES(?1,?2,1,?3)",
                    rusqlite::params![study_id, factor.id, eval_id],
                )?;
                tx.execute(
                    "UPDATE study_factors SET status='accepted' WHERE study_id=?1 AND factor_id=?2",
                    rusqlite::params![study_id, factor.id],
                )?;
                Ok::<_, rusqlite::Error>(())
            })
            .unwrap();
        factor.id
    };

    let f_man = mk("close - open", false, 9.0);
    let f_o1 = mk("high - low", true, 5.0);
    let f_o2 = mk("close + open", true, 4.9);
    let f_id1 = mk("id_vol + ts_ret(close, 5)", true, 4.0);
    let f_id2 = mk("id_amihud", true, 3.8);
    let f_fund = mk("fin_roe", true, 3.5);

    // 4. GET /api/factors/{id} shows field_groups even when curation is null.
    let shown = api(
        &r,
        Method::GET,
        &format!("/api/factors/{f_id1}"),
        None,
        StatusCode::OK,
    )
    .await;
    assert!(shown["curation"].is_null());
    assert_eq!(
        shown["factor"]["field_groups"],
        json!(["ohlcv", "intraday"])
    );

    // 5. GET /api/factors?field_group=intraday filters accurately.
    let listed = api(
        &r,
        Method::GET,
        "/api/factors?market=cn_a&field_group=intraday",
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(listed["total"], 2);

    // 6. Preview with exclude_sources + include_field_groups returns field_group_counts.
    let preview = api(
        &r,
        Method::POST,
        &format!("/api/studies/{study_id}/factor-sets/preview"),
        Some(json!({
            "exclude_sources": ["manual"],
            "max_discovery_end_date": "2024-12-31",
            "include_field_groups": ["intraday", "fundamental"]
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(preview["selected_count"], 3);
    assert_eq!(preview["field_group_counts"]["intraday"], 2);
    assert_eq!(preview["field_group_counts"]["fundamental"], 1);
    assert_eq!(preview["field_group_counts"]["ohlcv"], 1);

    // 7. Create factor-set with PM acceptance shape (exclude_sources, watermark, exact_orthogonal, max_factors, field_group_quotas).
    let created = api(
        &r,
        Method::POST,
        &format!("/api/studies/{study_id}/factor-sets"),
        Some(json!({
            "name": "pm_acceptance_quotas",
            "source_kind": "derived",
            "spec": {
                "exclude_sources": ["manual"],
                "max_discovery_end_date": "2024-12-31",
                "exact_orthogonal": true,
                "max_factors": 4,
                "sort_by": "fitness",
                "field_group_quotas": {
                    "intraday": {"min": 2},
                    "ohlcv": {"max_ratio": 0.5},
                    "fundamental": {"min": 2}
                }
            }
        })),
        StatusCode::CREATED,
    )
    .await;
    let fids: Vec<i64> = created["factor_ids"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_i64().unwrap())
        .collect();
    assert_eq!(fids.len(), 4);
    assert!(!fids.contains(&f_man));
    assert!(fids.contains(&f_id1));
    assert!(fids.contains(&f_id2));
    assert!(fids.contains(&f_fund));
    assert!(fids.contains(&f_o1) && !fids.contains(&f_o2));
    assert_eq!(created["field_group_counts"]["intraday"], 2);
    assert_eq!(created["field_group_counts"]["ohlcv"], 2);
    assert_eq!(created["field_group_counts"]["fundamental"], 1);
    assert_eq!(
        created["quota_shortfalls"],
        json!([{"field_group": "fundamental", "required_min": 2, "actual_count": 1}])
    );

    // 8. Ratio without max_factors is rejected with 400.
    api(
        &r,
        Method::POST,
        &format!("/api/studies/{study_id}/factor-sets"),
        Some(json!({
            "name": "bad_ratio_no_cap",
            "source_kind": "derived",
            "spec": {
                "field_group_quotas": {"intraday": {"min_ratio": 0.3}}
            }
        })),
        StatusCode::BAD_REQUEST,
    )
    .await;

    // 9. Explicit factor_ids cannot bypass spec field-group filters or quota upper bounds.
    for (name, body) in [
        (
            "bad_explicit_exclude",
            json!({
                "name": "bad_explicit_exclude",
                "source_kind": "derived",
                "factor_ids": [f_o1],
                "spec": {
                    "exclude_field_groups": ["ohlcv"],
                    "field_group_quotas": {"ohlcv": {"max": 0}, "fundamental": {"min": 1}}
                }
            }),
        ),
        (
            "bad_explicit_include",
            json!({
                "name": "bad_explicit_include",
                "source_kind": "derived",
                "factor_ids": [f_o1],
                "spec": {"include_field_groups": ["intraday"]}
            }),
        ),
        (
            "bad_explicit_max",
            json!({
                "name": "bad_explicit_max",
                "source_kind": "derived",
                "factor_ids": [f_o1],
                "spec": {"field_group_quotas": {"ohlcv": {"max": 0}}}
            }),
        ),
        (
            "bad_explicit_cap",
            json!({
                "name": "bad_explicit_cap",
                "source_kind": "derived",
                "factor_ids": [f_o1, f_o2],
                "spec": {"max_factors": 1, "field_group_quotas": {"ohlcv": {"max_ratio": 1.0}}}
            }),
        ),
    ] {
        api(
            &r,
            Method::POST,
            &format!("/api/studies/{study_id}/factor-sets"),
            Some(body),
            StatusCode::BAD_REQUEST,
        )
        .await;
        let _ = name;
    }

    // Valid explicit factor_ids with quotas persists accurate quota_shortfalls.
    let explicit_ok = api(
        &r,
        Method::POST,
        &format!("/api/studies/{study_id}/factor-sets"),
        Some(json!({
            "name": "explicit_with_shortfall",
            "source_kind": "derived",
            "factor_ids": [f_o1],
            "spec": {
                "field_group_quotas": {
                    "ohlcv": {"max": 1},
                    "fundamental": {"min": 1}
                }
            }
        })),
        StatusCode::CREATED,
    )
    .await;
    let explicit_id = explicit_ok["id"].as_i64().unwrap();
    assert_eq!(explicit_ok["factor_ids"], json!([f_o1]));
    assert_eq!(
        explicit_ok["quota_shortfalls"],
        json!([{"field_group": "fundamental", "required_min": 1, "actual_count": 0}])
    );
    let reloaded = api(
        &r,
        Method::GET,
        &format!("/api/studies/{study_id}/factor-sets/{explicit_id}"),
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(
        reloaded["quota_shortfalls"],
        explicit_ok["quota_shortfalls"]
    );

    // 10. IEEE-754 boundary ratios (0.07*100=7, 0.29*100=29) pass HTTP validation cleanly.
    api(
        &r,
        Method::POST,
        &format!("/api/studies/{study_id}/factor-sets/preview"),
        Some(json!({
            "max_factors": 100,
            "field_group_quotas": {
                "intraday": {"min_ratio": 0.07, "max": 7},
                "ohlcv": {"min": 29, "max_ratio": 0.29}
            }
        })),
        StatusCode::OK,
    )
    .await;
}

#[tokio::test]
async fn factors_http_server_filters_global_study_and_adversarial() {
    let (_dir, m, r) = fixture(None);
    let study_body = api(
        &r,
        Method::POST,
        "/api/studies",
        Some(json!({
            "name": "list_filters_http",
            "universe": "all-stock",
            "benchmark": "000300.SH",
            "min_list_days": 0,
            "neutralize": "none",
            "exec_price": "open",
            "segments": [{"name": "seg1", "start_date": "2020-01-02", "end_date": "2025-12-31"}],
            "phases": [{"phase_kind": "factor_screening", "segment_seq": 1}]
        })),
        StatusCode::CREATED,
    )
    .await;
    let study_id = study_body["id"].as_i64().unwrap();
    let svc = FactorService::from_pool(m.db_pool().clone());

    let mk_expr = |expr: &str, source: &str, wm: Option<&str>, rank_ic_5d: f64| -> i64 {
        let compiled = qsuite_factor::compile_expr(
            qsuite_core::MarketDomain::CnA,
            &format!("[steps]\noutput = '{expr}'"),
        )
        .unwrap();
        let qsuite_factor_service::CreateFactorOutcome::Created { factor } = svc
            .create_factor(qsuite_factor_service::CreateFactorCmd {
                market: qsuite_core::MarketDomain::CnA,
                name: None,
                description: None,
                definition: qsuite_factor_service::FactorDefinition::Expr {
                    checked: &compiled,
                    parents: &[],
                },
                origin: qsuite_factor_service::FactorCreateOrigin::Manual { watermark: None },
                on_duplicate: qsuite_factor_service::DuplicatePolicy::RejectExisting,
            })
            .unwrap()
        else {
            panic!("expected created factor");
        };
        svc.attach_factor_to_study(
            study_id,
            factor.id,
            qsuite_factor_service::StudyFactorOrigin::Manual,
        )
        .unwrap();
        let detail = json!({
            "research": {"rank_ic_5d": rank_ic_5d},
            "yearly_breakdown": [],
            "quantiles": null
        })
        .to_string();
        m.db_pool()
            .write_tx(|tx| {
                tx.execute(
                    "UPDATE factors SET source=?1, discovery_end_date=?2 WHERE id=?3",
                    rusqlite::params![source, wm, factor.id],
                )?;
                tx.execute(
                    "INSERT INTO factor_evals(factor_id,eval_config_hash,market,bar_interval,fee_bps,data_latest_date,start_date,end_date,trading_days,universe,benchmark,min_list_days,neutralize,exec_price,truncation,decay,booksize,ic_horizon,param_overrides_json,ic_periods,excess_pnl,total_excess_return,ann_excess_return,ann_raw_return,ir,fitness,max_drawdown,max_dd_days,win_days_ratio,avg_long_count,avg_pool_count,limit_up_blocked_count,limit_up_blocked_ratio,limit_down_blocked_count,suspended_blocked_count,detail_json,evaluated_at)
                     VALUES(?1,'h_list_flt','cn_a','1d',0.0,'2024-12-31','2020-01-02','2024-12-31',200,'all-stock','000300.SH',0,'none','open',0.08,0,1.0,1,'{}',20,1,0.1,0.1,0.1,2.0,3.0,0,0,0.5,10,100,0,0,0,0,?2,'2024-12-31T00:00:00Z')",
                    rusqlite::params![factor.id, detail],
                )?;
                let eval_id = tx.last_insert_rowid();
                tx.execute(
                    "INSERT INTO study_segment_evals(study_id,factor_id,segment_seq,eval_id) VALUES(?1,?2,1,?3)",
                    rusqlite::params![study_id, factor.id, eval_id],
                )?;
                tx.execute(
                    "UPDATE study_factors SET status='accepted' WHERE study_id=?1 AND factor_id=?2",
                    rusqlite::params![study_id, factor.id],
                )?;
                Ok::<_, rusqlite::Error>(())
            })
            .unwrap();
        factor.id
    };

    let f_llm_2024_fund = mk_expr("fin_roe", "llm", Some("2024-12-31"), 0.08);
    let f_gp_2024_evt = mk_expr(
        "evt_pledge_ratio + ts_ret(close, 5)",
        "gp",
        Some("2024-12-31"),
        0.09,
    );
    let f_llm_2025_fund = mk_expr("fin_roe * 2.0", "llm", Some("2025-01-01"), 0.10);
    let f_man_null_fund = mk_expr("fin_roe + 1.0", "manual", None, 0.11);
    let f_man_2024_id = mk_expr("id_amihud", "manual", Some("2024-06-30"), 0.03);
    let f_llm_2024_empty = mk_expr("open", "llm", Some("2024-12-31"), 0.07);
    let f_combine_2024: i64 = m
        .db_pool()
        .write_tx(|tx| {
            tx.execute(
                "UPDATE factors SET field_groups_json='[]' WHERE id=?1",
                [f_llm_2024_empty],
            )?;
            tx.execute(
                "INSERT INTO factors(market,kind,name,expr_hash,source,discovery_end_date,field_groups_json,created_at,updated_at)
                 VALUES('cn_a','lgbm','comb_m','hash_comb_m','combine','2024-12-31',NULL,'2024-01-01T00:00:00Z','2024-01-01T00:00:00Z')",
                [],
            )?;
            let id = tx.last_insert_rowid();
            tx.execute(
                "INSERT INTO study_factors(study_id,factor_id,origin,status,added_at,updated_at)
                 VALUES(?1,?2,'manual','accepted','2024-01-01T00:00:00Z','2024-01-01T00:00:00Z')",
                rusqlite::params![study_id, id],
            )?;
            let detail = json!({"research": {"rank_ic_5d": 0.095}, "yearly_breakdown": [], "quantiles": null}).to_string();
            tx.execute(
                "INSERT INTO factor_evals(factor_id,eval_config_hash,market,bar_interval,fee_bps,data_latest_date,start_date,end_date,trading_days,universe,benchmark,min_list_days,neutralize,exec_price,truncation,decay,booksize,ic_horizon,param_overrides_json,ic_periods,excess_pnl,total_excess_return,ann_excess_return,ann_raw_return,ir,fitness,max_drawdown,max_dd_days,win_days_ratio,avg_long_count,avg_pool_count,limit_up_blocked_count,limit_up_blocked_ratio,limit_down_blocked_count,suspended_blocked_count,detail_json,evaluated_at)
                 VALUES(?1,'h_comb_m','cn_a','1d',0.0,'2024-12-31','2020-01-02','2024-12-31',200,'all-stock','000300.SH',0,'none','open',0.08,0,1.0,1,'{}',20,1,0.1,0.1,0.1,2.0,3.0,0,0,0.5,10,100,0,0,0,0,?2,'2024-12-31T00:00:00Z')",
                rusqlite::params![id, detail],
            )?;
            let eval_id = tx.last_insert_rowid();
            tx.execute(
                "INSERT INTO study_segment_evals(study_id,factor_id,segment_seq,eval_id) VALUES(?1,?2,1,?3)",
                rusqlite::params![study_id, id, eval_id],
            )?;
            Ok::<_, rusqlite::Error>(id)
        })
        .unwrap();

    let extract_ids = |v: &Value| -> Vec<i64> {
        v["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| item["factor"]["id"].as_i64().unwrap())
            .collect()
    };

    // Verify Global and Study endpoints return identical results for every filter scenario.
    for prefix in ["market=cn_a".to_owned(), format!("study_id={study_id}")] {
        // 1. max_discovery_end_date=2024-12-31: includes <=, excludes >, excludes NULL.
        let wm = api(
            &r,
            Method::GET,
            &format!("/api/factors?{prefix}&max_discovery_end_date=2024-12-31&sort=id&order=asc"),
            None,
            StatusCode::OK,
        )
        .await;
        assert_eq!(wm["total"], 5);
        assert_eq!(
            extract_ids(&wm),
            vec![
                f_llm_2024_fund,
                f_gp_2024_evt,
                f_man_2024_id,
                f_llm_2024_empty,
                f_combine_2024,
            ]
        );

        // 2. exclude_source + alias exclude_sources (keep llm & combine).
        for key in ["exclude_source", "exclude_sources"] {
            let exc = api(
                &r,
                Method::GET,
                &format!("/api/factors?{prefix}&{key}=manual,gp&sort=id&order=asc"),
                None,
                StatusCode::OK,
            )
            .await;
            assert_eq!(exc["total"], 4);
            assert_eq!(
                extract_ids(&exc),
                vec![
                    f_llm_2024_fund,
                    f_llm_2025_fund,
                    f_llm_2024_empty,
                    f_combine_2024,
                ]
            );
        }

        // 3. Multi field_group OR semantics, alias field_groups, dedup, and strict NULL/[] exclusion.
        for qs in [
            "field_group=fundamental,event",
            "field_groups=fundamental,event",
            "field_group=fundamental,fundamental,event",
        ] {
            let fg = api(
                &r,
                Method::GET,
                &format!("/api/factors?{prefix}&{qs}&sort=id&order=asc"),
                None,
                StatusCode::OK,
            )
            .await;
            assert_eq!(fg["total"], 4);
            assert_eq!(
                extract_ids(&fg),
                vec![
                    f_llm_2024_fund,
                    f_gp_2024_evt,
                    f_llm_2025_fund,
                    f_man_null_fund,
                ]
            );
        }

        // 4. Backward-compatible single field_group.
        let single_fg = api(
            &r,
            Method::GET,
            &format!("/api/factors?{prefix}&field_group=intraday&sort=id&order=asc"),
            None,
            StatusCode::OK,
        )
        .await;
        assert_eq!(single_fg["total"], 1);
        assert_eq!(extract_ids(&single_fg), vec![f_man_2024_id]);

        // 5. All 3 filters + JSON --filter (ResearchFilter) + pagination.
        let p0 = api(
            &r,
            Method::GET,
            &format!(
                "/api/factors?{prefix}&max_discovery_end_date=2024-12-31&exclude_source=manual&field_group=fundamental,event&filter=%7B%22min_abs_rank_ic_5d%22%3A0.075%7D&sort=id&order=asc&limit=1&offset=0"
            ),
            None,
            StatusCode::OK,
        )
        .await;
        assert_eq!(p0["total"], 2);
        assert_eq!(extract_ids(&p0), vec![f_llm_2024_fund]);
        let p1 = api(
            &r,
            Method::GET,
            &format!(
                "/api/factors?{prefix}&max_discovery_end_date=2024-12-31&exclude_source=manual&field_group=fundamental,event&filter=%7B%22min_abs_rank_ic_5d%22%3A0.075%7D&sort=id&order=asc&limit=1&offset=1"
            ),
            None,
            StatusCode::OK,
        )
        .await;
        assert_eq!(p1["total"], 2);
        assert_eq!(extract_ids(&p1), vec![f_gp_2024_evt]);
    }

    // 6. Adversarial invalid inputs must all fail with HTTP 400.
    for bad_query in [
        "max_discovery_end_date=",
        "max_discovery_end_date=%20%20",
        "max_discovery_end_date=2024-02-30",
        "max_discovery_end_date=2024-1-1",
        "max_discovery_end_date=not-a-date",
        "exclude_source=",
        "exclude_source=%20",
        "exclude_source=manual,",
        "exclude_source=,llm",
        "exclude_source=manual,,gp",
        "exclude_source=MANUAL",
        "exclude_source=seed",
        "field_group=",
        "field_group=%20",
        "field_group=ohlcv,",
        "field_group=,event",
        "field_group=OHLCV",
        "field_group=unknown_group",
        "source=manual&exclude_source=manual",
        "exclude_source=manual&exclude_sources=gp",
        "field_group=ohlcv&field_groups=event",
    ] {
        api(
            &r,
            Method::GET,
            &format!("/api/factors?market=cn_a&{bad_query}"),
            None,
            StatusCode::BAD_REQUEST,
        )
        .await;
    }
}

#[tokio::test]
async fn backtest_export_returns_cn_a_stock_and_futures_realized_pnl_closing_nav() {
    use qsuite_core::Decimal;

    let (_tmp, manager, router) = fixture(None);
    curation_market(&manager, 25);
    let study_id = combine_study(&manager, "pnl_export_study");
    api(
        &router,
        Method::POST,
        &format!("/api/studies/{study_id}/advance"),
        None,
        StatusCode::OK,
    )
    .await;
    let bt_store = manager.backtest_store();
    let strat = bt_store
        .create_strategy(&qsuite_backtest_store::CreateStrategyInput {
            market: "cn_a".into(),
            name: "mixed_pnl_strat".into(),
            description: "mixed stock+futures export test".into(),
            factor_slots: Vec::new(),
            param_specs: Vec::new(),
            source_code: "pub struct S;".into(),
        })
        .unwrap();
    let build = bt_store
        .record_strategy_build_success(
            strat.strategy.id,
            &qsuite_backtest_store::RecordBuildSuccessInput {
                source_sha256: "a".repeat(64),
                meta_name: "mixed_pnl_strat".into(),
                meta_version: "1.0.0".into(),
                meta_description: String::new(),
                factor_slots: Vec::new(),
                param_specs: Vec::new(),
                compile_duration_ms: 1,
                source_code: "pub struct S;".into(),
                compiler_output: String::new(),
                diagnostics: Vec::new(),
            },
        )
        .unwrap();
    let task = bt_store
        .create_backtest_task(
            study_id,
            2,
            None,
            strat.strategy.id,
            build.id,
            &qsuite_backtest_store::BacktestTaskRequest::default(),
        )
        .unwrap();
    // Claim synthetic task as running before completing so background dispatch cannot race under llvm-cov.
    manager
        .db_pool()
        .write_tx(|tx| -> Result<(), qsuite_jobs::JobsError> {
            tx.execute(
                "UPDATE tasks SET status='running' WHERE task_id = ?1 AND status='queued'",
                params![task.id],
            )?;
            Ok(())
        })
        .unwrap();

    let d0: qsuite_core::TradeDate = "2024-03-04".parse().unwrap();
    let d1: qsuite_core::TradeDate = "2024-03-05".parse().unwrap();
    let dec = |s: &str| s.parse::<Decimal>().unwrap();
    let trades = vec![
        qsuite_backtest_types::StoredTradeInput {
            order_id: 1,
            trade_date: d0,
            security_id: "600000.SH".into(),
            side: "Buy".into(),
            qty: dec("1000"),
            price: dec("10.0000"),
            amount: dec("10000.0000"),
            commission: dec("5.0000"),
            stamp_duty: Decimal::ZERO,
            transfer_fee: dec("0.1000"),
            slippage_cost: Decimal::ZERO,
            liquidity_role: "taker".into(),
            realized_pnl: None,
        },
        qsuite_backtest_types::StoredTradeInput {
            order_id: 2,
            trade_date: d0,
            security_id: "IF2406.CCFX".into(),
            side: "Sell".into(),
            qty: dec("1"),
            price: dec("3500.0000"),
            amount: dec("1050000.0000"),
            commission: dec("24.1500"),
            stamp_duty: Decimal::ZERO,
            transfer_fee: Decimal::ZERO,
            slippage_cost: Decimal::ZERO,
            liquidity_role: "taker".into(),
            realized_pnl: None,
        },
        qsuite_backtest_types::StoredTradeInput {
            order_id: 3,
            trade_date: d1,
            security_id: "600000.SH".into(),
            side: "Sell".into(),
            qty: dec("1000"),
            price: dec("10.5000"),
            amount: dec("10500.0000"),
            commission: dec("5.0000"),
            stamp_duty: dec("5.2500"),
            transfer_fee: dec("0.1050"),
            slippage_cost: Decimal::ZERO,
            liquidity_role: "taker".into(),
            realized_pnl: Some(dec("484.5450")),
        },
        qsuite_backtest_types::StoredTradeInput {
            order_id: 4,
            trade_date: d1,
            security_id: "IF2406.CCFX".into(),
            side: "Buy".into(),
            qty: dec("1"),
            price: dec("3480.0000"),
            amount: dec("1044000.0000"),
            commission: dec("24.0120"),
            stamp_duty: Decimal::ZERO,
            transfer_fee: Decimal::ZERO,
            slippage_cost: Decimal::ZERO,
            liquidity_role: "taker".into(),
            realized_pnl: Some(dec("5951.8380")),
        },
        qsuite_backtest_types::StoredTradeInput {
            order_id: 5,
            trade_date: d1,
            security_id: "510300.SH".into(),
            side: "Sell".into(),
            qty: dec("100"),
            price: dec("4.0000"),
            amount: dec("400.0000"),
            commission: Decimal::ZERO,
            stamp_duty: Decimal::ZERO,
            transfer_fee: Decimal::ZERO,
            slippage_cost: Decimal::ZERO,
            liquidity_role: "taker".into(),
            realized_pnl: Some(dec("0.0000")),
        },
        qsuite_backtest_types::StoredTradeInput {
            order_id: 6,
            trade_date: d1,
            security_id: "600001.SH".into(),
            side: "Sell".into(),
            qty: dec("500"),
            price: dec("9.4000"),
            amount: dec("4700.0000"),
            commission: dec("5.0000"),
            stamp_duty: dec("2.3500"),
            transfer_fee: dec("0.0470"),
            slippage_cost: Decimal::ZERO,
            liquidity_role: "taker".into(),
            realized_pnl: Some(dec("-311.8473")),
        },
    ];
    let initial_cash = dec("1000000.0000");
    let final_equity = dec("1006124.5357");
    let run = qsuite_backtest_types::BacktestRunInput {
        market: "cn_a".into(),
        bar_interval: "1d".into(),
        quote_currency: "CNY".into(),
        max_leverage: Decimal::ONE,
        total_funding_pnl: Decimal::ZERO,
        liquidation_count: 0,
        strategy_name: "mixed_pnl_strat".into(),
        strategy_version: "1.0.0".into(),
        strategy_description: String::new(),
        start_date: d0,
        end_date: d1,
        data_latest_date: d1,
        benchmark: None,
        initial_cash,
        config_json: json!({}),
        params: Default::default(),
        metrics: qsuite_backtest_types::BacktestMetrics {
            trading_days: 2,
            start_date: d0,
            end_date: d1,
            initial_cash,
            final_equity,
            total_return: Some(0.0061245357),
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
            total_fills: 6,
            closed_trades: 4,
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
            total_commission: dec("63.1620"),
            total_stamp_duty: dec("7.6000"),
            total_dividend_tax: Decimal::ZERO,
            total_transfer_fee: dec("0.2520"),
            total_slippage_cost: Decimal::ZERO,
            reject_stats: Default::default(),
            notices: Vec::new(),
            yearly: Vec::new(),
        },
        equity_curve: Vec::new(),
        trades,
        timing: None,
        holdings_attribution: None,
    };
    let summary = bt_store
        .save_and_complete_backtest_task(task.id, "p_mixed", run)
        .unwrap();

    // HTTP export endpoint returns null on opens, exact signed decimal strings on closes, closing Δ NAV.
    let export = get(
        &router,
        &format!("/api/studies/{study_id}/backtests/{}/export", summary.id),
    )
    .await;
    let exported = export["trades"].as_array().unwrap();
    assert_eq!(exported.len(), 6);
    assert!(exported[0]["realized_pnl"].is_null());
    assert!(exported[1]["realized_pnl"].is_null());
    assert_eq!(exported[2]["realized_pnl"], "484.5450");
    assert_eq!(exported[3]["realized_pnl"], "5951.8380");
    assert_eq!(exported[4]["realized_pnl"], "0.0000");
    assert_eq!(exported[5]["realized_pnl"], "-311.8473");
    let sum_realized: Decimal = exported
        .iter()
        .filter_map(|t| t["realized_pnl"].as_str())
        .map(dec)
        .sum();
    assert_eq!(sum_realized, final_equity - initial_cash);

    // BacktestStore::export_run writes matching 13-column trades.csv including negative fractional PnL.
    let out_dir = tempfile::tempdir().unwrap();
    let export_dir = out_dir.path().join("csv");
    bt_store
        .export_run(&summary.id.to_string(), &export_dir)
        .unwrap();
    let csv = fs::read_to_string(export_dir.join("trades.csv")).unwrap();
    let lines: Vec<&str> = csv.lines().collect();
    assert_eq!(
        lines[0],
        "order_id,trade_date,symbol,side,qty,price,amount,commission,stamp_duty,transfer_fee,slippage_cost,liquidity_role,realized_pnl"
    );
    assert!(lines[1].ends_with(",taker,"));
    assert!(lines[2].ends_with(",taker,"));
    assert!(lines[3].ends_with(",taker,484.5450"));
    assert!(lines[4].ends_with(",taker,5951.8380"));
    assert!(lines[5].ends_with(",taker,0.0000"));
    assert!(lines[6].ends_with(",taker,-311.8473"));
}
