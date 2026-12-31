mod common;

use axum::http::{Method, StatusCode};
use common::{api, fixture, get};
use serde_json::json;

#[tokio::test]
async fn studies_list_exposes_counts_advanced_contract_and_set_default() {
    let (_dir, manager, router) = fixture(None);
    let make = |name: &str, ignore_wm: bool, policy: &str| {
        json!({
            "name": name,
            "description": "ux check",
            "universe": "000300.SH",
            "benchmark": "000300.SH",
            "min_list_days": 60,
            "neutralize": "sector",
            "exec_price": "open",
            "fee_bps": 2.5,
            "ignore_discovery_watermark": ignore_wm,
            "holdout_policy": policy,
            "segments": [
                {"name": "S1", "start_date": "2024-01-02", "end_date": "2024-12-31"},
                {"name": "H1", "start_date": "2025-01-02", "end_date": null}
            ],
            "phases": [
                {"phase_kind": "factor_screening", "segment_seq": 1},
                {"phase_kind": "factor_combine", "segment_seq": 1},
                {"phase_kind": "strategy_backtest", "segment_seq": 1},
                {"phase_kind": "holdout_audit", "segment_seq": 2}
            ]
        })
    };

    let s1 = api(
        &router,
        Method::POST,
        "/api/studies",
        Some(make("ux_s1", false, "frozen_last_fold")),
        StatusCode::CREATED,
    )
    .await;
    let s1_id = s1["id"].as_i64().unwrap();
    assert_eq!(s1["is_default"], true);
    assert_eq!(s1["ignore_discovery_watermark"], false);
    assert_eq!(s1["holdout_policy"], "frozen_last_fold");

    let s2 = api(
        &router,
        Method::POST,
        "/api/studies",
        Some(make("ux_s2", true, "rolling_continuation")),
        StatusCode::CREATED,
    )
    .await;
    let s2_id = s2["id"].as_i64().unwrap();
    assert_eq!(s2["is_default"], false);
    assert_eq!(s2["ignore_discovery_watermark"], true);
    assert_eq!(s2["holdout_policy"], "rolling_continuation");

    manager
        .db_pool()
        .write_tx(|tx| -> Result<(), qsuite_jobs::JobsError> {
            tx.execute(
                "INSERT INTO factors(id,market,source,kind,expr_hash,created_at,updated_at)
                 VALUES(501,'cn_a','combine','lgbm','ux_combo_h','2026-12-01','2026-12-01')",
                [],
            )?;
            tx.execute(
                "INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at)
                 VALUES(?1,501,'accepted','combined','2026-12-01','2026-12-01')",
                [s2_id],
            )?;
            tx.execute(
                "INSERT INTO tasks(task_id,kind,title,study_id,priority,status,enqueued_at,created_at,updated_at)
                 VALUES(601,'combine','running ux',?1,0,'running','2026-12-01','2026-12-01','2026-12-01')",
                [s2_id],
            )?;
            Ok(())
        })
        .unwrap();

    let page = get(&router, "/api/studies?market=cn_a").await;
    let row = page["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["study"]["id"] == s2_id)
        .unwrap();
    assert_eq!(row["accepted_combo_count"], 1);
    assert_eq!(row["backtest_run_count"], 0);
    assert_eq!(row["active_task_count"], 1);

    let updated = api(
        &router,
        Method::POST,
        &format!("/api/studies/{s2_id}/set-default"),
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(updated["study"]["is_default"], true);
    assert_eq!(
        get(&router, &format!("/api/studies/{s1_id}")).await["study"]["is_default"],
        false
    );
}
