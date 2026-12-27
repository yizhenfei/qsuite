use super::*;
use qsuite_storage::{PathSource, StorageLayout};
use serde_json::json;

fn accepted_result(with_archive: bool) -> BacktestResult {
    let date = "2024-01-02";
    let run = serde_json::from_value(json!({
        "strategy_name":"local", "strategy_version":"1", "strategy_description":"",
        "start_date":date, "end_date":date, "data_latest_date":date,
        "initial_cash":"1", "config_json":{}, "params":{}, "equity_curve":[], "trades":[],
        "metrics":{
            "trading_days":1, "start_date":date, "end_date":date, "initial_cash":"1",
            "final_equity":"1", "max_drawdown":0, "max_drawdown_days":0, "total_fills":0,
            "closed_trades":0, "total_commission":"0", "total_stamp_duty":"0",
            "total_transfer_fee":"0", "total_slippage_cost":"0", "yearly":[],
            "reject_stats":qsuite_backtest_types::RejectStats::default()
        }
    }))
    .unwrap();
    let block = flate2::write::GzEncoder::new(Vec::new(), Default::default())
        .finish()
        .unwrap();
    let chunks = if with_archive {
        vec![block.len() as u32]
    } else {
        vec![]
    };
    BacktestResult {
        hash: "0".repeat(64),
        output: Box::new(RunBacktestOutput {
            run,
            panel_scope: String::new(),
            log_chunks: chunks.clone(),
            position_chunks: chunks,
            archive: block.repeat(2),
        }),
        winner: Some(observe::Winner {
            scope: observe::Scope::task(5, 3),
            key: observe::Key::new("private", 9),
            batch_id: 7,
            attempt_id: 8,
            worker_id: 2,
        }),
    }
}

#[test]
fn failed_archive_and_rejected_store_never_publish_a_winner() {
    if std::env::var_os("QSUITE_TEST_ARCHIVE_FAILURE").is_some() {
        let dir = tempfile::tempdir().unwrap();
        let layout = StorageLayout::new(dir.path().to_owned(), PathSource::Cli);
        let m = JobManager::new(crate::JobsConfig::new(layout)).unwrap();
        // The first archive has no chunks. The second has both real gzip
        // chunks but no running task, so complete_with_archive must reject.
        for valid in [false, true] {
            let err = m
                .finish_backtest(5, 3, Ok(Some(accepted_result(valid))))
                .unwrap_err();
            assert_eq!(err.to_string().contains("missing archive"), !valid);
            let runs: i64 = m
                .db_pool()
                .read()
                .query_row("SELECT COUNT(*) FROM backtest_runs", [], |r| r.get(0))
                .unwrap();
            assert_eq!(runs, 0);
        }
        return;
    }
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "failed_archive_and_rejected_store_never_publish_a_winner",
            "--nocapture",
        ])
        .env("QSUITE_TEST_ARCHIVE_FAILURE", "1")
        .env("QSUITE_TAIL_SECS", "60")
        .output()
        .unwrap();
    let log = String::from_utf8_lossy(&child.stderr);
    assert!(child.status.success(), "{log}");
    assert!(log.contains("\"stage\":\"archive\"") && log.contains("\"status\":\"interrupted\""));
    assert!(log.contains("\"stage\":\"backtest_tx\"") && log.contains("\"status\":\"stored\""));
    assert!(!log.contains("backtest_commit"));
}
