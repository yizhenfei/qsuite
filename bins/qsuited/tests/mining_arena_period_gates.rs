mod common;

use axum::http::{Method, StatusCode};
use common::{api, fixture, get};
use serde_json::{Value, json};

#[tokio::test]
async fn period_gates_preserve_null_and_omission_and_accept_inherit_on_update() {
    let (_dir, _, router) = fixture(None);
    let root = "/api/mining-arenas";
    let created = api(
        &router,
        Method::POST,
        root,
        Some(json!({
            "name": "short", "universe": "all-stock", "benchmark": "000300.SH",
            "start_date": "2023-01-01", "end_date": "2023-12-31", "ic_horizon": 5,
            "min_ic_periods": null, "min_positive_year_ratio": null,
            "max_single_year_pnl_share": null, "min_positive_month_ratio": 0.5,
            "max_single_month_pnl_share": 1
        })),
        StatusCode::CREATED,
    )
    .await;
    for key in [
        "min_ic_periods",
        "min_positive_year_ratio",
        "max_single_year_pnl_share",
    ] {
        assert_eq!(created.get(key), Some(&Value::Null));
    }
    assert_eq!(created["min_positive_month_ratio"], 0.5);
    assert_eq!(created["max_single_month_pnl_share"], 1.0);
    let target = format!("{root}/short");
    let updated = api(
        &router,
        Method::PUT,
        &target,
        Some(json!({
            "min_ic_periods": 36, "min_positive_year_ratio": "inherit",
            "max_single_year_pnl_share": 0.9, "max_single_month_pnl_share": null,
        })),
        StatusCode::OK,
    )
    .await;
    let detail = get(&router, &target).await;
    assert_eq!(updated["arena"], detail["arena"]);
    let arena = &detail["arena"];
    assert_eq!(arena["min_ic_periods"], 36);
    assert!(arena.get("min_positive_year_ratio").is_none());
    assert_eq!(arena["max_single_year_pnl_share"], 0.9);
    assert_eq!(arena["min_positive_month_ratio"], 0.5);
    assert_eq!(arena.get("max_single_month_pnl_share"), Some(&Value::Null));
    for key in [
        "min_positive_year_ratio",
        "max_single_year_pnl_share",
        "min_positive_month_ratio",
        "max_single_month_pnl_share",
    ] {
        let error = api(
            &router,
            Method::PUT,
            &target,
            Some(json!({key: 1.1})),
            StatusCode::BAD_REQUEST,
        )
        .await;
        assert!(error.to_string().contains(key), "{error}");
    }
    for value in [json!(-1), json!(1.5), json!(false), json!("disable")] {
        let error = api(
            &router,
            Method::PUT,
            &target,
            Some(json!({"min_ic_periods": value})),
            StatusCode::UNPROCESSABLE_ENTITY,
        )
        .await;
        assert!(error.to_string().contains("min_ic_periods"), "{error}");
    }
    assert_eq!(get(&router, &target).await["arena"], *arena);
}

#[tokio::test]
async fn crypto_arenas_reject_period_gates_including_explicit_null() {
    let (_dir, _, router) = fixture(None);
    let root = "/api/mining-arenas";
    let mut crypto = json!({"name": "crypto-short", "market": "crypto", "bar_interval": "4h",
        "universe": "BTCUSDT-PERP.BINANCE", "benchmark":"BTCUSDT-PERP.BINANCE",
        "min_list_days": 0, "neutralize": "none", "start_date":"2023-01-01","end_date":"2023-12-31"});
    api(
        &router,
        Method::POST,
        root,
        Some(crypto.clone()),
        StatusCode::CREATED,
    )
    .await;
    crypto["min_ic_periods"] = Value::Null;
    crypto["min_positive_month_ratio"] = json!(0.8);
    let error = api(
        &router,
        Method::POST,
        root,
        Some(crypto),
        StatusCode::BAD_REQUEST,
    )
    .await;
    for key in ["min_ic_periods", "min_positive_month_ratio"] {
        assert!(error.to_string().contains(key), "{error}");
    }
    let error = api(
        &router,
        Method::PUT,
        "/api/mining-arenas/crypto-short",
        Some(json!({"max_single_month_pnl_share": 0.5, "min_ic_periods": "inherit"})),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert!(
        error.to_string().contains("max_single_month_pnl_share"),
        "{error}"
    );
    assert!(error.to_string().contains("min_ic_periods"), "{error}");
}
