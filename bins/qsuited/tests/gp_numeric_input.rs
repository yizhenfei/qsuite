mod common;

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Method, Request, StatusCode, header},
};
use qsuite_factor_types::gp::GpMineConfig;
use qsuite_jobs::{JobManager, StartGpRun, SubmitFactorEval};
use serde_json::{Value, json};
use tower::ServiceExt;

const RUNS: &str = "/api/mining-arenas/numeric/gp-runs";

async fn post(router: &Router, body: &str, expected: StatusCode) -> Value {
    // Send the original bytes. Parsing via Value here would mask the input type.
    let request = Request::post(RUNS)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body.to_owned()))
        .unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    let value: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(status, expected, "{body} -> {value}");
    value
}

fn assert_no_work(manager: &JobManager) {
    let db = manager.db_pool().read();
    for table in [
        "tasks",
        "gp_mining_runs",
        "gp_generation_stats",
        "gp_mining_elites",
        "task_checkpoints",
        "task_stats",
        "compute_cost_stats",
        "cloud_instance_ops",
    ] {
        let count: i64 = db
            .query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(count, 0, "{table}");
    }
}

#[tokio::test]
async fn gp_rejects_wrong_numeric_types_and_duplicates_before_creating_work() {
    let (_dir, manager, router) = common::fixture(None);
    manager.disable_auto_dispatch();
    common::api(
        &router,
        Method::POST,
        "/api/mining-arenas",
        Some(json!({
            "name": "numeric", "universe": "all-stock", "benchmark": "000300.SH",
            "start_date": "2022-01-04", "end_date": "2024-12-31", "ic_horizon": 5
        })),
        StatusCode::CREATED,
    )
    .await;

    for (section, field, number) in [
        ("evolution", "crossover_prob", "0.4"),
        ("evolution", "parsimony_prob", "0.4"),
        ("evolution", "generations", "2"),
        ("seed", "seed_ratio", "0.4"),
        ("space", "constants[0]", "0.4"),
        ("split", "evo_train_ratio", "0.7"),
        ("fitness", "min_ic_periods", "120"),
        ("window_probe", "grid[0]", "5"),
        ("quality_gate", "min_rank_ic_mean", "0.4"),
        ("quality_gate", "max_two_sided_turnover", "0.4"),
        ("dedup_gate", "coarse_margin", "0.4"),
    ] {
        for wrong in [
            format!(r#"{{"$serde_json::private::Number":"{number}"}}"#),
            format!(r#"{{"\u0024serde_json::private::Number":"{number}"}}"#),
            format!(r#"{{"$serde_json::private::RawValue":"{number}"}}"#),
            format!(r#""{number}""#),
        ] {
            let (key, value) = match field.strip_suffix("[0]") {
                Some(key) => (key, format!("[{wrong}]")),
                None => (field, wrong),
            };
            let body = format!(r#"{{"config":{{"{section}":{{"{key}":{value}}}}}}}"#);
            let response = post(&router, &body, StatusCode::UNPROCESSABLE_ENTITY).await;
            assert_eq!(response["error"]["code"], "invalid_json");
            assert_eq!(
                response["error"]["field"],
                format!("config.{section}.{field}")
            );
        }
    }

    for body in [
        r#"{"config":{},"config":{}}"#,
        r#"{"config":{"fitness":{},"\u0066itness":{}}}"#,
        r#"{"config":{"evolution":{"crossover_prob":0.4,"\u0063rossover_prob":0.5}}}"#,
        r#"{"config":{"quality_gate":{"min_ic_periods":"200","min_ic_periods":200}}}"#,
        r#"{"config":{"evolution":{"parsimony_prob":null}}}"#,
        r#"{"config":{"evolution":{"parsimony_prob":{"other":0.4}}}}"#,
        r#"{"config":{"fitness":{"min_ic_periods":120.0}}}"#,
        r#"{"config":{"quality_gate":{"min_rank_ic_mean":null}}}"#,
        r#"{"config":{"evolution":{"crossover_probs":0.4}}}"#,
        r#"{"name":"no config"}"#,
    ] {
        let response = post(&router, body, StatusCode::UNPROCESSABLE_ENTITY).await;
        assert_eq!(response["error"]["code"], "invalid_json");
    }
    let trailing = post(&router, r#"{"config":{}} {}"#, StatusCode::BAD_REQUEST).await;
    assert_eq!(trailing["error"]["code"], "invalid_json");
    assert_no_work(&manager);

    let run = post(
        &router,
        r#"{"config":{"evolution":{"crossover_prob":0.4,"parsimony_prob":4e-1}}}"#,
        StatusCode::ACCEPTED,
    )
    .await;
    let config: GpMineConfig = serde_json::from_str(run["config_json"].as_str().unwrap()).unwrap();
    assert_eq!(run["status"], "queued");
    assert_eq!(config.quality_gate.min_ic_periods, Some(40));
    assert_eq!(config.fitness.min_ic_periods, 24);
    assert_eq!(
        json!([
            config.evolution.crossover_prob,
            config.evolution.parsimony_prob
        ]),
        json!([0.4, 0.4])
    );
    assert_eq!(run["config_hash"], config.config_hash());
}

#[test]
fn gp_deserialize_tracks_explicit_defaults_and_preserves_numeric_and_alias_contracts() {
    let body = r#"{
        "name":"$serde_json::private::Number",
        "config":{
            "seed":{"source":"range_accepted","seed_ratio":1},
            "space":{"field_groups":["ohlcv","price_volume"],"constants":[-2,0.4,4e-1]},
            "quality_gate":{"min_rank_ic_mean":0.015,"min_rank_ic_ann_ir":1e0,
                "min_ic_periods":200,"max_two_sided_turnover":null},
            "fitness":{"min_\u0069c_periods":120},
            "evolution":{"parsimony_prob":0.4000000000000001}
        }
    }"#;
    let run: StartGpRun = serde_json::from_str(body).unwrap();
    assert_eq!(run.name.as_deref(), Some("$serde_json::private::Number"));
    assert!(run.explicit_fitness_min_ic_periods);
    assert!(run.explicit_quality_gate.min_rank_ic_mean);
    assert!(run.explicit_quality_gate.min_rank_ic_ann_ir);
    assert!(run.explicit_quality_gate.min_ic_periods);
    let mut expected = GpMineConfig::default();
    expected.seed.seed_ratio = 1.0;
    expected.space.constants = vec![-2.0, 0.4, 0.4];
    expected.quality_gate.max_two_sided_turnover = None;
    expected.evolution.parsimony_prob = 0.4000000000000001;
    assert_eq!(run.config, expected);
    let omitted: StartGpRun = serde_json::from_value(json!({"config": {}})).unwrap();
    assert_eq!(omitted.config, GpMineConfig::default());
    assert!(!omitted.explicit_fitness_min_ic_periods);
    assert!(!omitted.explicit_quality_gate.min_ic_periods);

    let invalid =
        r#"{"config":{"evolution":{"parsimony_prob":{"$serde_json::private::Number":"0.4"}}}}"#;
    let error = serde_json::from_str::<StartGpRun>(invalid).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("config.evolution.parsimony_prob"),
        "{error}"
    );

    // GP has no free-form map. This sibling DTO does, and its keys are ordinary strings.
    let eval: SubmitFactorEval =
        serde_json::from_str(r#"{"factor":"x","params":{"$serde_json::private::Number":"0.4"}}"#)
            .unwrap();
    assert_eq!(eval.params["$serde_json::private::Number"], "0.4");
}
