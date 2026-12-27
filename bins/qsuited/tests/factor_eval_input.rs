mod common;

use axum::{
    Router,
    http::{Method, StatusCode},
};
use common::{api, fixture, get};
use qsuite_storage::tasks::{TaskStatus, TaskStore};
use serde_json::{Value, json};

async fn post(router: &Router, path: &str, body: Value, status: StatusCode) -> Value {
    api(router, Method::POST, path, Some(body), status).await
}

async fn targets(router: &Router, market: &str) -> [String; 2] {
    let (universe, benchmark, interval) = match market {
        "crypto" => ("BTCUSDT-PERP.BINANCE", "BTCUSDT.BINANCE", "1h"),
        "cn_a" => ("all-stock", "000300.SH", "1d"),
        _ => panic!("unexpected market {market}"),
    };
    let study = post(
        router,
        "/api/studies",
        json!({
            "name": market, "market": market, "universe": universe,
            "segments": [{"name": "train", "start_date": "2024-01-01", "end_date": "2024-01-31"}],
            "phases": [{"phase_kind": "factor_screening", "segment_seq": 1}]
        }),
        StatusCode::CREATED,
    )
    .await;
    post(
        router,
        "/api/factors",
        json!({
            "study": study["id"].to_string(), "name": format!("alpha_{market}"),
            "toml": "[steps]\noutput = 'close'"
        }),
        StatusCode::CREATED,
    )
    .await;
    let arena = post(
        router,
        "/api/mining-arenas",
        json!({
            "name": market, "market": market, "universe": universe, "benchmark": benchmark,
            "bar_interval": interval, "neutralize": "none", "min_list_days": 0,
            "start_date": "2024-01-03", "end_date": "2024-01-29"
        }),
        StatusCode::CREATED,
    )
    .await;
    [
        format!("/api/studies/{}/factor-evals", study["id"]),
        format!("/api/mining-arenas/{}/factor-evals", arena["id"]),
    ]
}

async fn assert_dates_rejected(router: &Router, path: &str, factor: &str) {
    for dates in [
        json!({"start_date": "2024-01-10"}),
        json!({"end_date": "2024-01-17"}),
        json!({"start_date": "2024-01-10", "end_date": "2024-01-17"}),
    ] {
        let nested = json!({"factor": factor, "overrides": dates});
        let mut top = dates.clone();
        top["factor"] = json!(factor);
        for (body, prefix) in [(top, ""), (nested, "overrides.")] {
            let err = post(router, path, body, StatusCode::UNPROCESSABLE_ENTITY).await;
            assert_eq!(err["error"]["code"], "invalid_json");
            // Either key may come first when the request contains both dates.
            let field = err["error"]["field"].as_str().unwrap();
            assert!(
                field
                    .strip_prefix(prefix)
                    .is_some_and(|key| dates.get(key).is_some()),
                "{path}: {err}"
            );
        }
    }
}

#[tokio::test]
async fn factor_eval_inherits_target_window_and_rejects_date_fields() {
    let (_tmp, manager, router) = fixture(None);
    manager.disable_auto_dispatch();
    for market in ["cn_a", "crypto"] {
        let [study, arena] = targets(&router, market).await;
        let factor = format!("alpha_{market}");
        for (path, start, end) in [
            (study, "2024-01-01", "2024-01-31"),
            (arena, "2024-01-03", "2024-01-29"),
        ] {
            let job = post(
                &router,
                &path,
                json!({"factor": factor}),
                StatusCode::ACCEPTED,
            )
            .await;
            assert_eq!(job["status"], "queued");
            let raw: String = manager
                .db_pool()
                .read()
                .query_row(
                    "SELECT request_json FROM factor_eval_tasks WHERE task_id=?",
                    [job["task_id"].as_i64().unwrap()],
                    |row| row.get(0),
                )
                .unwrap();
            let spec: Value = serde_json::from_str(&raw).unwrap();
            if market == "crypto" {
                let millis = |time: &str| {
                    chrono::DateTime::parse_from_rfc3339(time)
                        .unwrap()
                        .timestamp_millis()
                };
                let cfg = &spec["ts_config"];
                assert_eq!(cfg["start_time_ms"], millis(&format!("{start}T00:00:00Z")));
                assert_eq!(cfg["end_time_ms"], millis(&format!("{end}T23:59:59.999Z")));
            } else {
                assert_eq!(spec["eval_config"]["start"], start);
                assert_eq!(spec["eval_config"]["end"], end);
            }

            assert_dates_rejected(&router, &path, &factor).await;
        }
    }
}

#[tokio::test]
async fn factor_eval_detail_distinguishes_cancelling_from_cancelled() {
    let (_tmp, manager, router) = fixture(None);
    manager.disable_auto_dispatch();
    for path in targets(&router, "cn_a").await {
        let job = post(
            &router,
            &path,
            json!({"factor": "alpha_cn_a"}),
            StatusCode::ACCEPTED,
        )
        .await;
        let detail = format!("{path}/{}", job["eval_id"].as_str().unwrap());
        // Hold the intermediate state without racing a live worker.
        let now = chrono::Utc::now().to_rfc3339();
        let task = manager
            .db_pool()
            .write_tx(|tx| {
                let claimed = TaskStore::claim_next_task_in(tx, 1, &now)?.unwrap();
                assert_eq!(job["task_id"], claimed.task_id);
                TaskStore::cancel_task_in(tx, claimed.task_id, None, None, None, &now)
            })
            .unwrap();
        assert_eq!(get(&router, &detail).await["status"], "cancelling");
        manager
            .db_pool()
            .write_tx(|tx| {
                TaskStore::transition_task_state_in(
                    tx,
                    task.task_id,
                    task.state_version,
                    TaskStatus::Cancelled,
                    &now,
                )
            })
            .unwrap();
        assert_eq!(get(&router, &detail).await["status"], "cancelled");
    }
}
