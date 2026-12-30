mod common;

use axum::http::{Method, StatusCode};
use common::{api, fixture, get};
use serde_json::json;

#[tokio::test]
async fn crypto_jobs_check_explicit_period_gates_before_archive_conflicts() {
    let (_dir, manager, router) = fixture(None);
    manager.disable_auto_dispatch();
    let arena = api(
        &router,
        Method::POST,
        "/api/mining-arenas",
        Some(json!({
            "market": "crypto", "name": "btc-periods", "bar_interval": "1h",
            "universe": "BTCUSDT-PERP.BINANCE", "benchmark": "BTCUSDT.BINANCE",
            "min_list_days": 0, "neutralize": "none",
            "start_date": "2023-01-01", "end_date": "2023-12-31"
        })),
        StatusCode::CREATED,
    )
    .await;
    let models = get(&router, "/api/llm/models").await;
    let job = |raw: &str| {
        Some(json!({
            "mining_arena_id": arena["id"],
            "model_id": models[0]["id"],
            "config_toml": raw
        }))
    };
    let defaults = "[llm]\n[quality_gate]\nauto_flip_sign = false\nmax_two_sided_turnover = 0.6\n";
    let accepted = api(
        &router,
        Method::POST,
        "/api/jobs",
        job(defaults),
        StatusCode::ACCEPTED,
    )
    .await;
    assert!(accepted["id"].is_i64());
    let invalid = api(
        &router,
        Method::POST,
        "/api/jobs",
        job("[llm]\n[quality_gate]\nmin_positive_month_ratio = 0.8\n"),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert!(
        invalid["error"]["message"]
            .as_str()
            .unwrap()
            .contains("quality_gate.min_positive_month_ratio")
    );

    api(
        &router,
        Method::PUT,
        "/api/mining-arenas/btc-periods",
        Some(json!({"status": "archived"})),
        StatusCode::OK,
    )
    .await;
    let conflict = api(
        &router,
        Method::POST,
        "/api/jobs",
        job(defaults),
        StatusCode::CONFLICT,
    )
    .await;
    assert!(
        conflict["error"]["message"]
            .as_str()
            .unwrap()
            .contains("archived")
    );
    for key in [
        "min_ic_periods",
        "min_positive_year_ratio",
        "max_single_year_pnl_share",
        "min_positive_month_ratio",
        "max_single_month_pnl_share",
    ] {
        let invalid = api(
            &router,
            Method::POST,
            "/api/jobs",
            job(&format!("[llm]\n[quality_gate]\n{key} = false\n")),
            StatusCode::BAD_REQUEST,
        )
        .await;
        assert!(
            invalid["error"]["message"]
                .as_str()
                .unwrap()
                .contains(&format!("quality_gate.{key}")),
            "{invalid}"
        );
    }
}
