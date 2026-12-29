mod common;

use axum::http::{Method, StatusCode};
use common::{api, fixture};
use qsuite_factor_types::gate::StyleGateConfig;
use serde_json::{Value, json};

#[tokio::test]
async fn arena_style_fields_round_trip_and_validate_partial_updates() {
    let (_tmp, _manager, router) = fixture(None);
    let caps = api(
        &router,
        Method::GET,
        "/api/capabilities",
        None,
        StatusCode::OK,
    )
    .await;
    let crypto = api(
        &router,
        Method::GET,
        "/api/capabilities?market=crypto",
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(crypto["llm_mining"]["style_gate_fields"], json!([]));
    for key in StyleGateConfig::FIELDS {
        assert!(
            !crypto["mining_arenas"]["admission_gate_fields"]
                .as_array()
                .unwrap()
                .contains(&json!(key))
        );
        assert!(
            caps["mining_arenas"]["admission_gate_fields"]
                .as_array()
                .unwrap()
                .contains(&json!(key))
        );
        for owner in ["llm_mining", "gp_mining"] {
            assert!(
                caps[owner]["style_gate_fields"]
                    .as_array()
                    .unwrap()
                    .contains(&json!(key))
            );
        }
    }
    let body = json!({
        "name":"style","universe":"all-stock","benchmark":"000300.SH",
        "start_date":"2018-01-02","end_date":"2022-12-30",
        "min_corr_vol":-0.3,"max_corr_vol":0.3,"max_abs_corr_vol":0.4,
        "min_corr_size":-0.15,"max_corr_size":0.25,"max_abs_corr_size":0.20
    });
    let create = "/api/mining-arenas";
    let target = "/api/mining-arenas/style";
    let created = api(
        &router,
        Method::POST,
        create,
        Some(body.clone()),
        StatusCode::CREATED,
    )
    .await;
    for key in StyleGateConfig::FIELDS {
        assert_eq!(created[key], body[key]);
    }
    for (invalid, field) in [
        (json!({"min_corr_size":0.21}), "min_corr_size"),
        (json!({"max_abs_corr_vol":-0.1}), "max_abs_corr_vol"),
        (
            json!({"universe":"all-etf","neutralize":"market"}),
            "max_abs_corr_size",
        ),
    ] {
        let error = api(
            &router,
            Method::PUT,
            target,
            Some(invalid),
            StatusCode::BAD_REQUEST,
        )
        .await;
        assert!(error.to_string().contains(field), "{error}");
    }
    let update = api(
        &router,
        Method::PUT,
        target,
        Some(json!({
            "min_corr_size":null,"max_abs_corr_size":null, "max_corr_size":0.12,
            "min_corr_vol":0.0,"max_corr_vol":0.25,"max_abs_corr_vol":null,
        })),
        StatusCode::OK,
    )
    .await;
    let arena = &update["arena"];
    assert_eq!(arena["min_corr_size"], Value::Null);
    assert_eq!(arena["max_abs_corr_size"], Value::Null);
    assert_eq!(arena["max_corr_size"], 0.12);
    assert_eq!(arena["min_corr_vol"], 0.0);
    assert_eq!(arena["max_corr_vol"], 0.25);
    assert_eq!(arena["max_abs_corr_vol"], Value::Null);
    let etf = api(
        &router,
        Method::PUT,
        target,
        Some(json!({
            "universe":"all-etf","neutralize":"market","max_corr_size":null,
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(etf["arena"]["max_corr_vol"], 0.25);
    assert_eq!(etf["arena"]["universe"], "all-etf");

    let crypto = json!({"name":"crypto","market":"crypto","max_abs_corr_vol":0.2,
        "universe":"BTCUSDT-PERP.BINANCE","benchmark":"BTCUSDT-PERP.BINANCE",
        "start_date":"2022-01-01","end_date":"2022-01-02"});
    let error = api(
        &router,
        Method::POST,
        create,
        Some(crypto),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert!(error.to_string().contains("max_abs_corr_vol"), "{error}");
}
