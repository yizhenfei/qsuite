mod common;

use axum::http::{Method, StatusCode};
use common::{api, fixture};
use qsuite_factor_types::{gate::StyleGateConfig, gp::GpMineConfig};
use serde_json::json;

#[tokio::test]
async fn gp_rejects_non_object_style_gate_with_field_path() {
    let (_dir, manager, router) = fixture(None);
    manager.disable_auto_dispatch();
    for gate in [
        json!([]),
        json!([null]),
        json!([0.2]),
        json!(null),
        json!(0.2),
    ] {
        let response = api(
            &router,
            Method::POST,
            "/api/mining-arenas/stock/gp-runs",
            Some(json!({"config": {"style_gate": gate}})),
            StatusCode::UNPROCESSABLE_ENTITY,
        )
        .await;
        assert_eq!(response["error"]["code"], "invalid_json");
        assert_eq!(response["error"]["field"], "config.style_gate");
    }
}

#[tokio::test]
async fn gp_uses_effective_style_intersection_for_submission_and_hashing() {
    let (_dir, manager, router) = fixture(None);
    manager.disable_auto_dispatch();
    for (name, universe) in [("stock", "all-stock"), ("etf", "all-etf")] {
        api(
            &router,
            Method::POST,
            "/api/mining-arenas",
            Some(json!({
                "name": name, "universe": universe, "benchmark": "000300.SH", "neutralize": "none",
                "start_date": "2020-01-02", "end_date": "2024-12-31", "ic_horizon": 5,
                "min_corr_vol": -0.1, "max_abs_corr_vol": 0.2
            })),
            StatusCode::CREATED,
        )
        .await;
    }
    for (name, style, field) in [
        ("stock", json!({"min_corr_vol":0.3}), "min_corr_vol"),
        ("stock", json!({"max_corr_vol":-0.15}), "max_corr_vol"),
        (
            "stock",
            json!({"max_abs_corr_size":1.01}),
            "max_abs_corr_size",
        ),
        ("etf", json!({"max_abs_corr_size":0.2}), "max_abs_corr_size"),
    ] {
        let response = api(
            &router,
            Method::POST,
            &format!("/api/mining-arenas/{name}/gp-runs"),
            Some(json!({"config": {"style_gate": style}})),
            StatusCode::BAD_REQUEST,
        )
        .await;
        assert!(response.to_string().contains(field), "{response}");
    }
    let path = "/api/mining-arenas/stock/gp-runs";
    let invalid = api(
        &router,
        Method::POST,
        path,
        Some(json!({"config": {"style_gate": {"max_corr_szie": 0.1}}})),
        StatusCode::UNPROCESSABLE_ENTITY,
    )
    .await;
    assert_eq!(invalid["error"]["code"], "invalid_json");
    let count: i64 = manager
        .db_pool()
        .read()
        .query_row("SELECT count(*) FROM gp_mining_runs", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count, 0);

    let run = api(
        &router,
        Method::POST,
        path,
        Some(json!({"config": {"style_gate": {
            "min_corr_vol": -0.5, "max_corr_vol": 0.1, "max_abs_corr_vol": 0.7,
            "min_corr_size": null, "max_abs_corr_size": 0.15
        }}})),
        StatusCode::ACCEPTED,
    )
    .await;
    let cfg: GpMineConfig = serde_json::from_str(run["config_json"].as_str().unwrap()).unwrap();
    assert_eq!(
        cfg.style_gate,
        StyleGateConfig {
            min_corr_vol: Some(-0.1),
            max_corr_vol: Some(0.1),
            max_abs_corr_vol: Some(0.2),
            max_abs_corr_size: Some(0.15),
            ..Default::default()
        }
    );
    assert_eq!(cfg.fitness.min_ic_periods, 24);
    assert_eq!(run["config_hash"], cfg.config_hash());
}
