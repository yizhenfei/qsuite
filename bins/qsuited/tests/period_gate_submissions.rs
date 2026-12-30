mod common;
use axum::http::{Method, StatusCode};
use common::{api, get};
use serde_json::{Value, json};

#[tokio::test]
async fn llm_gp_gru_snapshots_preserve_disabled_and_tightened_gates() {
    let (_dir, manager, router) = common::fixture(None);
    manager.disable_auto_dispatch();
    let arena=api(&router, Method::POST, "/api/mining-arenas",Some(json!({
        "name":"seasonal","universe":"all-stock","benchmark":"000300.SH","start_date":"2023-01-03",
        "end_date":"2023-12-29","ic_horizon":5,"min_ic_periods":null,"max_single_year_pnl_share":null,
        "min_positive_month_ratio":0.5,"max_single_month_pnl_share":0.7
    })),StatusCode::CREATED).await;
    let task = json!({"min_positive_year_ratio":null,"min_positive_month_ratio":0.6,"max_single_month_pnl_share":0.8});
    let check = |gate: &qsuite_factor_types::gate::QualityGateConfig| {
        assert_eq!(gate.min_ic_periods, None);
        assert_eq!(gate.min_positive_year_ratio, None);
        assert_eq!(gate.max_single_year_pnl_share, None);
        assert_eq!(gate.min_positive_month_ratio, Some(0.6));
        assert_eq!(gate.max_single_month_pnl_share, Some(0.7));
    };
    let gp = api(
        &router,
        Method::POST,
        "/api/mining-arenas/seasonal/gp-runs",
        Some(json!({"config":{"quality_gate":task}})),
        StatusCode::ACCEPTED,
    )
    .await;
    let cfg: qsuite_factor_types::gp::GpMineConfig =
        serde_json::from_str(gp["config_json"].as_str().unwrap()).unwrap();
    check(&cfg.quality_gate);
    assert_eq!(cfg.fitness.min_ic_periods, 0);
    let gru=api(&router,Method::POST,"/api/mining-arenas/seasonal/gru-runs",
        Some(json!({"mode":"mine","mine_config":{
            "quality_gate":task,
            "search":{"strategy":"grid","max_trials":1,"max_accepted":1,"search_seed":42,"device":"cpu",
                "feature_sets":["ohlcv_basic"],"seq_lens":[20],"hidden_sizes":[32],"num_layers":[1],
                "dropouts":[0.1],"losses":["ic_loss"],"label_horizons":[5],"learning_rates":[0.001],
                "epochs":1,"early_stopping_patience":1,"days_per_batch":16,"seeds_groups":[[42]]},
            "walk_forward":{"window_mode":"rolling","train_window":40,"valid_window":10,"retrain_every":20,
            "label_mode":"excess_return","preprocess":"cs_rank"}
        }})),StatusCode::ACCEPTED).await;
    let cfg: toml::Value = toml::from_str(gru["config_toml"].as_str().unwrap()).unwrap();
    let mine: qsuite_factor_types::gru::GruMineConfig = cfg["mine"].clone().try_into().unwrap();
    check(&mine.quality_gate);
    let train = api(
        &router,
        Method::POST,
        "/api/mining-arenas/seasonal/gru-runs",
        Some(json!({"mode":"train","gru_config":{"feature_set":"ohlcv_basic"}})),
        StatusCode::ACCEPTED,
    )
    .await;
    let cfg: toml::Value = toml::from_str(train["config_toml"].as_str().unwrap()).unwrap();
    let gate: qsuite_factor_types::gate::ArenaAdmissionGate =
        cfg["arena_admission_gate"].clone().try_into().unwrap();
    assert_eq!(gate.min_ic_periods, None);
    assert_eq!(gate.min_positive_month_ratio, Some(Some(0.5)));
    let models = get(&router, "/api/llm/models").await;
    let llm=api(&router, Method::POST,"/api/jobs",Some(json!({
        "mining_arena_id":arena["id"],"model_id":models[0]["id"],
        "config_toml":"[llm]\n[quality_gate]\nmin_positive_year_ratio = false\nmin_positive_month_ratio = 0.6\nmax_single_month_pnl_share = 0.8\n"
    })),StatusCode::ACCEPTED).await;
    let job = get(&router, &format!("/api/jobs/{}", llm["id"])).await;
    let raw = job["config_toml"]
        .as_str()
        .or_else(|| job["job"]["config_toml"].as_str())
        .unwrap();
    let cfg = qsuite_mining::MineConfig::deserialize_toml(raw).unwrap();
    check(&cfg.quality_gate);
    let locked = api(
        &router,
        Method::PUT,
        "/api/mining-arenas/seasonal",
        Some(json!({"min_positive_month_ratio":Value::Null})),
        StatusCode::CONFLICT,
    )
    .await;
    assert!(locked["error"].is_object());
}
