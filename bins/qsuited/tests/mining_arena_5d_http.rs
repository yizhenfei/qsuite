use axum::{
    body::{Body, to_bytes},
    http::{Method, Request, StatusCode, header},
};
use qsuite_factor_service::{
    CreateFactorCmd, CreateFactorOutcome, DuplicatePolicy, FactorCreateOrigin, FactorDefinition,
};
use qsuite_jobs::{JobManager, JobsConfig};
use qsuite_storage::{
    PathSource, StorageLayout,
    config::{ApiTokenConfig, ApiTokenRole, AuthConfig},
    tasks::TaskStatus,
};
use qsuited::{auth::AuthService, http::build_router_with_auth};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tempfile::{TempDir, tempdir};
use tower::ServiceExt;

async fn send(
    router: &axum::Router,
    method: Method,
    uri: &str,
    token: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::AUTHORIZATION, format!("Bearer {token}"));
    let req = match body {
        Some(val) => builder
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(val.to_string()))
            .unwrap(),
        None => {
            builder = builder.header(header::ACCEPT, "application/json");
            builder.body(Body::empty()).unwrap()
        }
    };
    let resp = router.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = to_bytes(resp.into_body(), 1024 * 1024).await.unwrap();
    let json = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, json)
}

fn control_plane_manager(tmp: &TempDir) -> JobManager {
    let layout = StorageLayout::new(tmp.path().join("home"), PathSource::Cli);
    layout.ensure_dirs().unwrap();
    let mut cfg = JobsConfig::new(layout);
    cfg.llm_api_keys
        .insert("deepseek".into(), "test-key".into());
    let manager = JobManager::new(cfg).unwrap();
    // These tests inspect persisted submissions. A detached dispatcher could
    // still be waiting for a worker when the test drops its Tokio runtime.
    manager.disable_auto_dispatch();
    manager
}

fn assert_still_queued(manager: &JobManager, ids: &[i64]) {
    for &id in ids {
        let task = manager.task(id).unwrap();
        assert_eq!(task.status, TaskStatus::Queued, "{task:?}");
        assert_eq!(task.run_epoch, 0, "{task:?}");
    }
}

#[tokio::test]
async fn mining_arena_5d_http_rbac_capabilities_and_pipeline_inheritance() {
    let tmp = tempdir().unwrap();
    let manager = control_plane_manager(&tmp);

    let mk_token = |name: &str, role| ApiTokenConfig {
        name: name.into(),
        role,
        enabled: true,
        token_hash: format!("sha256:{:x}", Sha256::digest(name)),
    };
    let auth = AuthService::from_config(
        AuthConfig {
            api_tokens: vec![
                mk_token("research-key", ApiTokenRole::Research),
                mk_token("readonly-key", ApiTokenRole::ReadOnly),
                mk_token("admin-key", ApiTokenRole::Admin),
            ],
            ..Default::default()
        },
        &manager.layout().home_dir,
    )
    .unwrap();
    let router = build_router_with_auth(manager.clone(), tmp.path().join("web"), auth);

    // 1. GET /api/capabilities exposes mining_arenas metadata cleanly alongside current protocol_version.
    let (st, caps) = send(
        &router,
        Method::GET,
        "/api/capabilities",
        "research-key",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{caps}");
    assert_eq!(
        caps["protocol_version"],
        qsuite_worker_proto::PROTOCOL_VERSION
    );
    assert_eq!(
        caps["mining_arenas"]["supported_ic_horizons"],
        json!([1, 5])
    );
    assert_eq!(caps["mining_arenas"]["default_ic_horizon"], 1);
    assert!(
        caps["mining_arenas"]["rank_ic_ir_definition"]
            .as_str()
            .unwrap()
            .contains("sqrt(242 / ic_horizon)"),
        "{caps}"
    );
    let fields = caps["mining_arenas"]["admission_gate_fields"]
        .as_array()
        .unwrap();
    for expected in [
        "max_two_sided_turnover",
        "min_margin_bps",
        "min_rank_autocorr_1d",
        "ic_horizon",
        "min_rank_ic",
        "min_rank_ic_ann_ir",
    ] {
        assert!(
            fields.iter().any(|f| f == expected),
            "missing {expected} in {fields:?}"
        );
    }

    // 2. Research role can POST a 5d arena with Arena 5 calibrated parameters.
    let (st, created) = send(
        &router,
        Method::POST,
        "/api/mining-arenas",
        "research-key",
        Some(json!({
            "name": "arena_5d_http",
            "universe": "all-stock",
            "benchmark": "000300.SH",
            "start_date": "2019-01-02",
            "end_date": "2022-12-30",
            "fee_bps": 15.0,
            "ic_horizon": 5,
            "max_two_sided_turnover": 0.25,
            "min_margin_bps": 15.0,
            "min_rank_autocorr_1d": 0.80,
            "min_rank_ic": 0.009,
            "min_rank_ic_ann_ir": 1.531
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "{created}");
    let arena_id = created["id"].as_i64().unwrap();
    assert_eq!(created["ic_horizon"], 5);
    assert_eq!(created["min_rank_ic"], 0.009);
    assert_eq!(created["min_rank_ic_ann_ir"], 1.531);

    // 3. Research cannot PUT (403); Admin can PUT & clear when unlocked.
    let (st, _) = send(
        &router,
        Method::PUT,
        &format!("/api/mining-arenas/{arena_id}"),
        "research-key",
        Some(json!({ "min_rank_ic": 0.012 })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    let (st, updated) = send(
        &router,
        Method::PUT,
        &format!("/api/mining-arenas/{arena_id}"),
        "admin-key",
        Some(json!({ "min_rank_ic": null, "min_rank_ic_ann_ir": 1.6 })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{updated}");
    assert!(updated["arena"]["min_rank_ic"].is_null());
    assert_eq!(updated["arena"]["min_rank_ic_ann_ir"], 1.6);

    // Restore 0.009 / 1.531 before pipeline tests.
    let (st, restored) = send(
        &router,
        Method::PUT,
        &format!("/api/mining-arenas/{arena_id}"),
        "admin-key",
        Some(json!({ "min_rank_ic": 0.009, "min_rank_ic_ann_ir": 1.531 })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{restored}");

    // 4. Crypto arena strictly rejects ic_horizon=5 or min_rank_ic with 400.
    let (st, bad_crypto) = send(
        &router,
        Method::POST,
        "/api/mining-arenas",
        "research-key",
        Some(json!({
            "market": "crypto",
            "bar_interval": "1h",
            "name": "crypto_5d_bad",
            "universe": "BTCUSDT-PERP.BINANCE",
            "benchmark": "BTCUSDT-PERP.BINANCE",
            "min_list_days": 0,
            "neutralize": "none",
            "start_date": "2023-01-01",
            "end_date": "2024-12-31",
            "ic_horizon": 5,
            "min_rank_ic": 0.009
        })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "{bad_crypto}");

    // 5. Parallel pipeline inheritance verification:
    // 5a. GP run inherits ic_horizon=5 period scaling (40 / 24) and min_rank_ic* baselines.
    let (st, gp_run) = send(
        &router,
        Method::POST,
        &format!("/api/mining-arenas/{arena_id}/gp-runs"),
        "research-key",
        Some(json!({
            "name": "gp-5d-smoke",
            "config": {
                "name": "gp-5d-smoke"
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "{gp_run}");
    let gp_cfg: Value = serde_json::from_str(gp_run["config_json"].as_str().unwrap()).unwrap();
    assert_eq!(gp_cfg["quality_gate"]["min_ic_periods"], 40);
    assert_eq!(gp_cfg["quality_gate"]["min_rank_ic_mean"], 0.009);
    assert_eq!(gp_cfg["quality_gate"]["min_rank_ic_ann_ir"], 1.531);
    assert_eq!(gp_cfg["quality_gate"]["min_margin_bps"], 15.0);
    assert_eq!(gp_cfg["quality_gate"]["max_two_sided_turnover"], 0.25);
    assert_eq!(gp_cfg["quality_gate"]["min_rank_autocorr_1d"], 0.80);
    assert_eq!(gp_cfg["fitness"]["min_ic_periods"], 24);
    assert_eq!(gp_cfg["fitness"]["min_rank_autocorr"], 0.80);

    // Arena is now locked -> PUT changing ic_horizon / min_rank_ic returns 409 Conflict.
    let (st, locked_err) = send(
        &router,
        Method::PUT,
        &format!("/api/mining-arenas/{arena_id}"),
        "admin-key",
        Some(json!({ "ic_horizon": 1 })),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT, "{locked_err}");

    // 5b. GRU train & mine runs inherit eval.ic_horizon = 5 and admission gates.
    let (st, gru_train) = send(
        &router,
        Method::POST,
        &format!("/api/mining-arenas/{arena_id}/gru-runs"),
        "admin-key",
        Some(json!({
            "mode": "train",
            "gru_config": {
                "feature_set": "ohlcv_basic"
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "{gru_train}");
    let gru_train_toml: toml::Value =
        toml::from_str(gru_train["config_toml"].as_str().unwrap()).unwrap();
    assert_eq!(gru_train_toml["eval"]["ic_horizon"].as_integer(), Some(5));
    assert_eq!(
        gru_train_toml["arena_admission_gate"]["min_rank_ic"].as_float(),
        Some(0.009)
    );
    assert_eq!(
        gru_train_toml["arena_admission_gate"]["min_rank_ic_ann_ir"].as_float(),
        Some(1.531)
    );

    // 5c. LLM job inherits eval.ic_horizon = 5, min_ic_periods = 40, min_rank_ic_mean = 0.009, min_rank_ic_ann_ir = 1.531.
    let (st, models) = send(&router, Method::GET, "/api/llm/models", "admin-key", None).await;
    assert_eq!(st, StatusCode::OK, "{models}");
    let model_id = models[0]["id"].as_i64().unwrap();
    let (st, llm_job) = send(
        &router,
        Method::POST,
        "/api/jobs",
        "admin-key",
        Some(json!({
            "mining_arena_id": arena_id,
            "model_id": model_id,
            "config_toml": "[llm]\n[budget]\nmax_rounds = 1\n"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "{llm_job}");
    let job_id = llm_job["id"].as_i64().unwrap();
    let (st, job_detail) = send(
        &router,
        Method::GET,
        &format!("/api/jobs/{job_id}"),
        "admin-key",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{job_detail}");
    let job_toml: toml::Value = toml::from_str(
        job_detail["config_toml"]
            .as_str()
            .or_else(|| job_detail["job"]["config_toml"].as_str())
            .expect("job config_toml"),
    )
    .unwrap();
    assert_eq!(job_toml["eval"]["ic_horizon"].as_integer(), Some(5));
    assert_eq!(
        job_toml["quality_gate"]["min_ic_periods"].as_integer(),
        Some(40)
    );
    assert_eq!(
        job_toml["quality_gate"]["min_rank_ic_mean"].as_float(),
        Some(0.009)
    );
    assert_eq!(
        job_toml["quality_gate"]["min_rank_ic_ann_ir"].as_float(),
        Some(1.531)
    );

    // 5d. LLM proposal synthesizes snapshot with eval.ic_horizon = 5 and scaled gates.
    let (st, prop) = send(
        &router,
        Method::POST,
        &format!("/api/mining-arenas/{arena_id}/llm-proposals"),
        "research-key",
        Some(json!({
            "topic": "5d mid-low freq momentum",
            "requested_model_id": model_id,
            "max_candidates": 4,
            "max_rounds": 1
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "{prop}");
    let prop_id = prop["id"].as_i64().unwrap();
    let (st, approved) = send(
        &router,
        Method::POST,
        &format!("/api/llm-proposals/{prop_id}/approve"),
        "admin-key",
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{approved}");
    let prop_job_id = approved["job_id"].as_i64().unwrap();
    let (st, prop_job_detail) = send(
        &router,
        Method::GET,
        &format!("/api/jobs/{prop_job_id}"),
        "admin-key",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "{prop_job_detail}");
    let prop_toml: toml::Value = toml::from_str(
        prop_job_detail["config_toml"]
            .as_str()
            .or_else(|| prop_job_detail["job"]["config_toml"].as_str())
            .expect("proposal job config_toml"),
    )
    .unwrap();
    assert_eq!(prop_toml["eval"]["ic_horizon"].as_integer(), Some(5));
    assert_eq!(
        prop_toml["quality_gate"]["min_ic_periods"].as_integer(),
        Some(40)
    );
    assert_eq!(
        prop_toml["quality_gate"]["min_rank_ic_mean"].as_float(),
        Some(0.009)
    );
    assert_eq!(
        prop_toml["quality_gate"]["min_rank_ic_ann_ir"].as_float(),
        Some(1.531)
    );

    // 5e. Single-factor arena eval defaults ic_horizon to 5 and rejects overriding to 1 with 409.
    let checked = qsuite_factor::compile_expr(
        qsuite_core::MarketDomain::CnA,
        "[steps]\noutput = 'ts_mean(close, 20)'",
    )
    .unwrap();
    let created_factor = manager
        .factor_service()
        .create_factor(CreateFactorCmd {
            market: qsuite_core::MarketDomain::CnA,
            name: Some("f_5d_eval_test"),
            description: None,
            definition: FactorDefinition::Expr {
                checked: &checked,
                parents: &[],
            },
            origin: FactorCreateOrigin::Manual { watermark: None },
            on_duplicate: DuplicatePolicy::RejectExisting,
        })
        .unwrap();
    let factor_id = match created_factor {
        CreateFactorOutcome::Created { factor }
        | CreateFactorOutcome::ReusedExisting { factor, .. } => factor.id,
    };
    let (st, conflict_eval) = send(
        &router,
        Method::POST,
        &format!("/api/mining-arenas/{arena_id}/factor-evals"),
        "research-key",
        Some(json!({
            "factor": factor_id.to_string(),
            "overrides": { "ic_horizon": 1 }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT, "{conflict_eval}");

    let (st, ok_eval) = send(
        &router,
        Method::POST,
        &format!("/api/mining-arenas/{arena_id}/factor-evals"),
        "research-key",
        Some(json!({
            "factor": factor_id.to_string()
        })),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "{ok_eval}");
    let eval_task_id = ok_eval["task_id"].as_i64().unwrap();
    let req_json: String = manager
        .db_pool()
        .read()
        .query_row(
            "SELECT request_json FROM factor_eval_tasks WHERE task_id=?1",
            [eval_task_id],
            |r| r.get(0),
        )
        .unwrap();
    let eval_req: Value = serde_json::from_str(&req_json).unwrap();
    assert_eq!(eval_req["eval_config"]["ic_horizon"], 5);

    assert_still_queued(
        &manager,
        &[
            gp_run["task_id"].as_i64().unwrap(),
            gru_train["task_id"].as_i64().unwrap(),
            job_id,
            prop_job_id,
            eval_task_id,
        ],
    );
}

#[tokio::test]
async fn explicit_default_quality_gate_and_uniform_400_409_ic_horizon_contract() {
    let tmp = tempdir().unwrap();
    let manager = control_plane_manager(&tmp);

    let mk_token = |name: &str, role| ApiTokenConfig {
        name: name.into(),
        role,
        enabled: true,
        token_hash: format!("sha256:{:x}", Sha256::digest(name)),
    };
    let auth = AuthService::from_config(
        AuthConfig {
            api_tokens: vec![
                mk_token("research-key", ApiTokenRole::Research),
                mk_token("admin-key", ApiTokenRole::Admin),
            ],
            ..Default::default()
        },
        &manager.layout().home_dir,
    )
    .unwrap();
    let router = build_router_with_auth(manager.clone(), tmp.path().join("web"), auth);

    // Create a 5d arena with looser baseline (0.009 / 0.75) and a 1d arena.
    let (st, a5) = send(
        &router,
        Method::POST,
        "/api/mining-arenas",
        "research-key",
        Some(json!({
            "name": "a5_explicit_contract",
            "universe": "all-stock",
            "benchmark": "000300.SH",
            "start_date": "2019-01-02",
            "end_date": "2022-12-30",
            "fee_bps": 15.0,
            "ic_horizon": 5,
            "min_rank_ic": 0.009,
            "min_rank_ic_ann_ir": 0.75
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "{a5}");
    let a5_id = a5["id"].as_i64().unwrap();

    let (st, a1) = send(
        &router,
        Method::POST,
        "/api/mining-arenas",
        "research-key",
        Some(json!({
            "name": "a1_explicit_contract",
            "universe": "all-stock",
            "benchmark": "000300.SH",
            "start_date": "2019-01-02",
            "end_date": "2022-12-30"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "{a1}");
    let a1_id = a1["id"].as_i64().unwrap();

    let (st, models) = send(&router, Method::GET, "/api/llm/models", "admin-key", None).await;
    assert_eq!(st, StatusCode::OK);
    let model_id = models[0]["id"].as_i64().unwrap();

    // 1. Direct LLM (POST /api/jobs): explicit defaults 200 / 0.015 / 1.0 are strictly preserved!
    let (st, explicit_job) = send(
        &router,
        Method::POST,
        "/api/jobs",
        "admin-key",
        Some(json!({
            "mining_arena_id": a5_id,
            "model_id": model_id,
            "config_toml": "[llm]\n[budget]\nmax_rounds = 1\n[quality_gate]\nmin_ic_periods = 200\nmin_rank_ic_mean = 0.015\nmin_rank_ic_ann_ir = 1.0\n"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "{explicit_job}");
    let jid = explicit_job["id"].as_i64().unwrap();
    let (st, jdetail) = send(
        &router,
        Method::GET,
        &format!("/api/jobs/{jid}"),
        "admin-key",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let jtoml: toml::Value = toml::from_str(
        jdetail["config_toml"]
            .as_str()
            .or_else(|| jdetail["job"]["config_toml"].as_str())
            .unwrap(),
    )
    .unwrap();
    assert_eq!(jtoml["eval"]["ic_horizon"].as_integer(), Some(5));
    assert_eq!(
        jtoml["quality_gate"]["min_ic_periods"].as_integer(),
        Some(200)
    );
    assert_eq!(
        jtoml["quality_gate"]["min_rank_ic_mean"].as_float(),
        Some(0.015)
    );
    assert_eq!(
        jtoml["quality_gate"]["min_rank_ic_ann_ir"].as_float(),
        Some(1.0)
    );

    // Omitting them resolves arena defaults 40 / 0.009 / 0.75.
    let (st, omitted_job) = send(
        &router,
        Method::POST,
        "/api/jobs",
        "admin-key",
        Some(json!({
            "mining_arena_id": a5_id,
            "model_id": model_id,
            "config_toml": "[llm]\n[budget]\nmax_rounds = 1\n"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "{omitted_job}");
    let jid2 = omitted_job["id"].as_i64().unwrap();
    let (st, jdetail2) = send(
        &router,
        Method::GET,
        &format!("/api/jobs/{jid2}"),
        "admin-key",
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let jtoml2: toml::Value = toml::from_str(
        jdetail2["config_toml"]
            .as_str()
            .or_else(|| jdetail2["job"]["config_toml"].as_str())
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        jtoml2["quality_gate"]["min_ic_periods"].as_integer(),
        Some(40)
    );
    assert_eq!(
        jtoml2["quality_gate"]["min_rank_ic_mean"].as_float(),
        Some(0.009)
    );
    assert_eq!(
        jtoml2["quality_gate"]["min_rank_ic_ann_ir"].as_float(),
        Some(0.75)
    );

    // 2. Direct LLM uniform 400/409 ic_horizon contract (including negative, string, float).
    for bad_h in ["99", "0", "-1", "10", "1.5", "\"5\"", "\"bad\""] {
        let (st, body) = send(
            &router,
            Method::POST,
            "/api/jobs",
            "admin-key",
            Some(json!({
                "mining_arena_id": a5_id,
                "model_id": model_id,
                "config_toml": format!("[llm]\n[budget]\nmax_rounds = 1\n[eval]\nic_horizon = {bad_h}\n")
            })),
        )
        .await;
        assert_eq!(
            st,
            StatusCode::BAD_REQUEST,
            "bad ic_horizon={bad_h}: {body}"
        );
    }
    let (st, body) = send(
        &router,
        Method::POST,
        "/api/jobs",
        "admin-key",
        Some(json!({
            "mining_arena_id": a5_id,
            "model_id": model_id,
            "config_toml": "[llm]\n[budget]\nmax_rounds = 1\n[eval]\nic_horizon = 1\n"
        })),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::CONFLICT,
        "conflicting 1 on 5d arena: {body}"
    );

    let (st, body) = send(
        &router,
        Method::POST,
        "/api/jobs",
        "admin-key",
        Some(json!({
            "mining_arena_id": a1_id,
            "model_id": model_id,
            "config_toml": "[llm]\n[budget]\nmax_rounds = 1\n[eval]\nic_horizon = 5\n"
        })),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::CONFLICT,
        "conflicting 5 on 1d arena: {body}"
    );

    // 3. GP explicit default quality_gate & fitness.min_ic_periods strictly preserved!
    let (st, gp_explicit) = send(
        &router,
        Method::POST,
        &format!("/api/mining-arenas/{a5_id}/gp-runs"),
        "research-key",
        Some(json!({
            "name": "gp-explicit-defaults",
            "config": {
                "name": "gp-explicit-defaults",
                "fitness": { "min_ic_periods": 120 },
                "quality_gate": {
                    "min_ic_periods": 200,
                    "min_rank_ic_mean": 0.015,
                    "min_rank_ic_ann_ir": 1.0
                }
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "{gp_explicit}");
    let gp_cfg: Value = serde_json::from_str(gp_explicit["config_json"].as_str().unwrap()).unwrap();
    assert_eq!(gp_cfg["quality_gate"]["min_ic_periods"], 200);
    assert_eq!(gp_cfg["quality_gate"]["min_rank_ic_mean"], 0.015);
    assert_eq!(gp_cfg["quality_gate"]["min_rank_ic_ann_ir"], 1.0);
    assert_eq!(gp_cfg["fitness"]["min_ic_periods"], 120);

    // 4. GRU mine: explicit defaults preserved + uniform 400/409 ic_horizon contract.
    let base_gru_search = json!({
        "strategy": "grid",
        "max_trials": 1,
        "max_accepted": 1,
        "search_seed": 42,
        "device": "cpu",
        "feature_sets": ["ohlcv_basic"],
        "seq_lens": [20],
        "hidden_sizes": [32],
        "num_layers": [1],
        "dropouts": [0.1],
        "losses": ["ic_loss"],
        "label_horizons": [5],
        "learning_rates": [0.001],
        "epochs": 1,
        "early_stopping_patience": 1,
        "days_per_batch": 16,
        "seeds_groups": [[42]]
    });
    let base_gru_wf = json!({
        "window_mode": "rolling",
        "train_window": 40,
        "valid_window": 10,
        "retrain_every": 20,
        "label_mode": "excess_return",
        "preprocess": "cs_rank"
    });
    for bad_gru_h in [
        json!(0),
        json!(99),
        json!(-1),
        json!("5"),
        json!("bad"),
        json!(1.5),
    ] {
        let (st, gru_bad) = send(
            &router,
            Method::POST,
            &format!("/api/mining-arenas/{a5_id}/gru-runs"),
            "admin-key",
            Some(json!({
                "mode": "mine",
                "mine_config": {
                    "eval": { "ic_horizon": bad_gru_h },
                    "search": base_gru_search,
                    "walk_forward": base_gru_wf
                }
            })),
        )
        .await;
        assert_eq!(
            st,
            StatusCode::BAD_REQUEST,
            "gru bad ic_horizon={bad_gru_h}: {gru_bad}"
        );
    }

    let (st, gru_conflict) = send(
        &router,
        Method::POST,
        &format!("/api/mining-arenas/{a5_id}/gru-runs"),
        "admin-key",
        Some(json!({
            "mode": "mine",
            "mine_config": {
                "eval": { "ic_horizon": 1 },
                "search": base_gru_search,
                "walk_forward": base_gru_wf
            }
        })),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::CONFLICT,
        "gru conflict ic_horizon=1: {gru_conflict}"
    );

    let (st, gru_explicit) = send(
        &router,
        Method::POST,
        &format!("/api/mining-arenas/{a5_id}/gru-runs"),
        "admin-key",
        Some(json!({
            "mode": "mine",
            "mine_config": {
                "search": base_gru_search,
                "walk_forward": base_gru_wf,
                "quality_gate": {
                    "min_ic_periods": 200,
                    "min_rank_ic_mean": 0.015,
                    "min_rank_ic_ann_ir": 1.0
                }
            }
        })),
    )
    .await;
    assert_eq!(st, StatusCode::ACCEPTED, "{gru_explicit}");
    let gru_toml: toml::Value =
        toml::from_str(gru_explicit["config_toml"].as_str().unwrap()).unwrap();
    assert_eq!(gru_toml["eval"]["ic_horizon"].as_integer(), Some(5));
    assert_eq!(
        gru_toml["mine"]["quality_gate"]["min_ic_periods"].as_integer(),
        Some(200)
    );
    assert_eq!(
        gru_toml["mine"]["quality_gate"]["min_rank_ic_mean"].as_float(),
        Some(0.015)
    );
    assert_eq!(
        gru_toml["mine"]["quality_gate"]["min_rank_ic_ann_ir"].as_float(),
        Some(1.0)
    );

    // 5. Factor-evals uniform 400 (invalid 99/0) vs 409 (conflict 1).
    let checked = qsuite_factor::compile_expr(
        qsuite_core::MarketDomain::CnA,
        "[steps]\noutput = 'ts_mean(close, 10)'",
    )
    .unwrap();
    let created = manager
        .factor_service()
        .create_factor(CreateFactorCmd {
            market: qsuite_core::MarketDomain::CnA,
            name: Some("f_uniform_ic_contract"),
            description: None,
            definition: FactorDefinition::Expr {
                checked: &checked,
                parents: &[],
            },
            origin: FactorCreateOrigin::Manual { watermark: None },
            on_duplicate: DuplicatePolicy::RejectExisting,
        })
        .unwrap();
    let fid = match created {
        CreateFactorOutcome::Created { factor }
        | CreateFactorOutcome::ReusedExisting { factor, .. } => factor.id,
    };
    for bad_h in [
        json!(0),
        json!(99),
        json!(-1),
        json!("5"),
        json!("bad"),
        json!(1.5),
    ] {
        let (st, body) = send(
            &router,
            Method::POST,
            &format!("/api/mining-arenas/{a5_id}/factor-evals"),
            "research-key",
            Some(json!({
                "factor": fid.to_string(),
                "overrides": { "ic_horizon": bad_h }
            })),
        )
        .await;
        assert_eq!(
            st,
            StatusCode::BAD_REQUEST,
            "factor-eval bad ic_horizon={bad_h}: {body}"
        );
    }
    let (st, body) = send(
        &router,
        Method::POST,
        &format!("/api/mining-arenas/{a5_id}/factor-evals"),
        "research-key",
        Some(json!({
            "factor": fid.to_string(),
            "overrides": { "ic_horizon": 1 }
        })),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::CONFLICT,
        "factor-eval conflict ic_horizon=1: {body}"
    );

    // 6. Crypto arena: default LLM submit (omitting eval.ic_horizon) succeeds 202,
    //    while explicit eval.ic_horizon override returns 400.
    let (st, crypto_arena) = send(
        &router,
        Method::POST,
        "/api/mining-arenas",
        "research-key",
        Some(json!({
            "market": "crypto",
            "bar_interval": "1h",
            "fee_bps": 6.0,
            "name": "crypto_horizon_reject",
            "universe": "BTCUSDT-PERP.BINANCE",
            "benchmark": "BTCUSDT.BINANCE",
            "min_list_days": 0,
            "neutralize": "none",
            "exec_price": "open",
            "start_date": "2023-01-01",
            "end_date": "2024-12-31"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "{crypto_arena}");
    let crypto_id = crypto_arena["id"].as_i64().unwrap();
    let (st, ok_crypto) = send(
        &router,
        Method::POST,
        "/api/jobs",
        "admin-key",
        Some(json!({
            "mining_arena_id": crypto_id,
            "model_id": model_id,
            "config_toml": "[llm]\n[budget]\nmax_rounds = 1\n"
        })),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::ACCEPTED,
        "crypto default LLM submit without eval.ic_horizon must succeed: {ok_crypto}"
    );
    let (st, body) = send(
        &router,
        Method::POST,
        "/api/jobs",
        "admin-key",
        Some(json!({
            "mining_arena_id": crypto_id,
            "model_id": model_id,
            "config_toml": "[llm]\n[budget]\nmax_rounds = 1\n[eval]\nic_horizon = 5\n"
        })),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::BAD_REQUEST,
        "crypto arena eval.ic_horizon must return 400: {body}"
    );

    assert_still_queued(
        &manager,
        &[
            gp_explicit["task_id"].as_i64().unwrap(),
            gru_explicit["task_id"].as_i64().unwrap(),
            jid,
            jid2,
            ok_crypto["id"].as_i64().unwrap(),
        ],
    );
}
