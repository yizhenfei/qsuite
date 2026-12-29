use super::{send, setup};
use axum::http::{Method, StatusCode};
use qsuite_factor_service::{CreateMiningArenaInput, UpdateMiningArenaInput};
use serde_json::json;
use tempfile::tempdir;

#[tokio::test]
async fn proposal_caps_follow_site_and_arena_changes_until_approved() {
    let tmp = tempdir().unwrap();
    let (manager, router) = setup(&tmp.path().join("home"));
    let model_id = manager
        .list_available_llm_models()
        .unwrap()
        .into_iter()
        .find(|model| model.requires_approval)
        .unwrap()
        .id;
    let mut defaults = manager.store().mining_defaults().unwrap();
    defaults
        .config_toml
        .push_str("\n[style_gate]\nmax_corr_size = 0.21\nmax_abs_corr_vol = 0.3\n");
    manager.update_mining_defaults(defaults).unwrap();
    manager
        .factor_service()
        .create_mining_arena(CreateMiningArenaInput {
            market: "cn_a",
            bar_interval: "1d",
            name: "style",
            universe: "all-stock",
            benchmark: "000300.SH",
            min_list_days: 60,
            neutralize: "industry",
            exec_price: "open",
            start_date: "2022-01-01",
            end_date: "2023-12-31",
            min_corr_size: Some(-0.2),
            max_corr_vol: Some(0.05),
            max_abs_corr_size: Some(0.25),
            ..Default::default()
        })
        .unwrap();

    let path = "/api/mining-arenas/style/llm-proposals";
    for (field, value) in [
        ("min_corr_vol", 0.06),
        ("max_corr_size", -0.21),
        ("max_abs_corr_vol", -0.01),
        ("max_abs_corr_size", 1.01),
    ] {
        let (status, message, _) = send(
            &router,
            Method::POST,
            path,
            "research-token",
            Some(json!({
                "topic": "invalid limits", "requested_model_id": model_id, (field): value,
            })),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{message}");
        assert!(message.contains(field), "{message}");
    }
    let (_, _, rows) = send(
        &router,
        Method::GET,
        "/api/llm-proposals",
        "admin-token",
        None,
    )
    .await;
    assert_eq!(rows, json!([]));

    let (status, raw, created) = send(
        &router,
        Method::POST,
        path,
        "research-token",
        Some(json!({
            "topic": "limits", "requested_model_id": model_id,
            "min_corr_size": -0.4, "max_corr_size": 0.4, "max_abs_corr_size": 0.21345,
            "min_corr_vol": -0.1, "max_corr_vol": 0.2, "max_abs_corr_vol": 0.5
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{raw}");
    assert_eq!(created["max_corr_size"], 0.4);
    assert_eq!(created["effective_min_corr_size"], -0.2);
    assert_eq!(created["effective_max_corr_size"], 0.21);
    assert_eq!(created["effective_max_abs_corr_size"], 0.21345);
    assert_eq!(created["effective_max_corr_vol"], 0.05);
    assert_eq!(created["effective_max_abs_corr_vol"], 0.3);
    let path = format!("/api/llm-proposals/{}", created["id"]);
    manager
        .update_mining_arena(
            "style",
            UpdateMiningArenaInput {
                max_corr_vol: Some(Some(-0.01)),
                ..Default::default()
            },
        )
        .unwrap();
    let (status, message, _) = send(
        &router,
        Method::POST,
        &format!("{path}/approve"),
        "admin-token",
        Some(json!({"expected_config_hash": created["effective_config_hash"]})),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{message}");
    let (_, _, pending) = send(&router, Method::GET, &path, "admin-token", None).await;
    assert_eq!(pending["status"], "pending");
    assert!(pending["job_id"].is_null());
    assert_eq!(pending["effective_max_corr_vol"], -0.01);
    assert_ne!(
        pending["effective_config_hash"],
        created["effective_config_hash"]
    );
    let (status, message, approved) = send(
        &router,
        Method::POST,
        &format!("{path}/approve"),
        "admin-token",
        Some(json!({"expected_config_hash": pending["effective_config_hash"]})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{message}");
    let job = manager
        .store()
        .get_job(approved["job_id"].as_i64().unwrap())
        .unwrap();
    let config = qsuite_mining::MineConfig::deserialize_toml(&job.config_toml).unwrap();
    let prompt = config.llm.extra_prompt.unwrap();
    for condition in [
        "corr_vol >= -0.1",
        "corr_vol <= -0.01",
        "|corr_vol| <= 0.3",
        "corr_size >= -0.2",
        "corr_size <= 0.21",
        "|corr_size| <= 0.21345",
    ] {
        assert!(prompt.contains(condition), "{prompt}");
    }
    let mut defaults = manager.store().mining_defaults().unwrap();
    defaults.config_toml = defaults.config_toml.replace("0.21", "0.19");
    manager.update_mining_defaults(defaults).unwrap();
    let (_, _, reread) = send(&router, Method::GET, &path, "admin-token", None).await;
    for field in [
        "max_corr_vol",
        "max_corr_size",
        "max_abs_corr_vol",
        "max_abs_corr_size",
    ] {
        let effective = format!("effective_{field}");
        assert_eq!(reread[field], created[field]);
        assert_eq!(reread[&effective], pending[&effective]);
    }
}
