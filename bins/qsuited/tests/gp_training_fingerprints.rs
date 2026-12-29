mod common;
#[expect(dead_code, reason = "only the offline market fixture is needed")]
#[path = "support/workbench.rs"]
mod workbench;

use axum::{
    Router,
    http::{Method, StatusCode},
};
use common::{api, fixture, get};
use qsuite_core::MarketDomain;
use qsuite_data_engine::DataEngine;
use qsuite_eval::{EvalConfig, EvalContext, FingerprintConfig, NeutralizeMode};
use qsuite_factor::{FactorSpec, FieldSet, compile_expr};
use qsuite_factor_service::{
    CreateFactorCmd, DuplicatePolicy, EvalReportPayload, FactorCreateOrigin, FactorDefinition,
    FactorService, MinedFactorSource, MiningArenaFactorStatus, SaveMinedFactorCmd,
};
use qsuite_jobs::JobManager;
use qsuite_store::DataStore;
use serde_json::{Value, json};
use std::time::Duration;
use tokio::{
    sync::{oneshot, watch},
    time::{sleep, timeout},
};

const START: &str = "2024-01-04";
const END: &str = "2024-06-18";
const RUNS: &str = "/api/mining-arenas/offline/gp-runs";

fn accept(manager: &JobManager, arena_id: i64, expr: &str, horizon: usize) -> i64 {
    let raw = format!("[steps]\noutput = '{expr}'");
    let checked = compile_expr(MarketDomain::CnA, &raw).unwrap();
    let spec = FactorSpec::parse_toml(&raw).unwrap();
    let mut eval = EvalConfig::new(START.parse().unwrap());
    eval.end = Some(END.parse().unwrap());
    eval.universe = "all-stock".parse().unwrap();
    eval.benchmark = Some("000300.SH".parse().unwrap());
    eval.min_list_days = 0;
    eval.neutralize = Some(NeutralizeMode::None);
    eval.ic_horizon = horizon;
    let mut data = DataEngine::new(DataStore::new(manager.layout().market_dir()));
    let context = EvalContext::prepare(
        &mut data,
        &eval,
        checked.warmup_days,
        FieldSet::from_factor(&spec).unwrap(),
    )
    .unwrap();
    let report = context.evaluate(&spec, &eval).unwrap();
    let fp = context
        .extract_fingerprint(
            &spec,
            &eval,
            &FingerprintConfig {
                sample_days: 60,
                ..Default::default()
            },
        )
        .unwrap();
    let store = manager.factor_service();
    let cmd = SaveMinedFactorCmd {
        arena_id,
        job_id: None,
        factor: CreateFactorCmd {
            market: MarketDomain::CnA,
            name: None,
            description: None,
            definition: FactorDefinition::Expr {
                checked: &checked,
                parents: &[],
            },
            origin: FactorCreateOrigin::Mined {
                source: MinedFactorSource::Llm,
                source_model: Some("fixture"),
                arena_id,
            },
            on_duplicate: DuplicatePolicy::RejectExisting,
        },
        eval: EvalReportPayload::CrossSectional(&report),
        fingerprint: None,
        status: MiningArenaFactorStatus::Accepted,
        status_note: None,
    };
    // A legacy one-day admission can coexist with the current five-day contract.
    let saved = store
        .write_tx(|tx| {
            FactorService::save_mined_factor_with_horizon_check_in(tx, cmd, horizon == 5)
        })
        .unwrap();
    store
        .evals()
        .upsert_fingerprints(&[(saved.factor.id, &fp)])
        .unwrap();
    saved.factor.id
}

fn fingerprints(manager: &JobManager, id: i64) -> Vec<(String, String, String)> {
    let conn = manager.db_pool().read();
    conn.prepare(
        "SELECT end_date, fp_config_hash, blob_sha256 FROM factor_fingerprints
         WHERE factor_id=?1 ORDER BY end_date",
    )
    .unwrap()
    .query_map([id], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
    .unwrap()
    .collect::<rusqlite::Result<_>>()
    .unwrap()
}

async fn evolve(router: &Router) -> (Value, Value) {
    // Keep the arena inventory fixed between runs by stopping elites at validation.
    let submitted = api(
        router,
        Method::POST,
        RUNS,
        Some(json!({"config": {
            "seed": {"mode": "random"},
            "space": {"field_groups": ["ohlcv"], "window_grid": [3, 5, 10]},
            "split": {"evo_train_ratio": 0.70, "min_val_icir": 1e9},
            "fitness": {"min_ic_periods": 2, "min_coverage_ratio": 0.2, "max_tie_ratio": 1.0,
                        "corr_threshold": 0.50, "corr_penalty": 0.85},
            "evolution": {"population_size": 48, "generations": 1, "rng_seed": 42}
        }})),
        StatusCode::ACCEPTED,
    )
    .await;
    let id = submitted["task_id"].as_i64().unwrap();
    let path = format!("/api/tasks/{id}");
    let task = timeout(Duration::from_secs(60), async {
        loop {
            let task = get(router, &path).await;
            match task["status"].as_str() {
                Some("queued" | "running") => sleep(Duration::from_millis(20)).await,
                Some("completed") => break task,
                _ => panic!("GP task failed: {task}"),
            }
        }
    })
    .await
    .unwrap();
    let detail = get(router, &format!("{RUNS}/{id}")).await;
    assert_eq!(detail["run"]["total_accepted"], 0);
    assert_eq!(detail["run"]["generations_completed"], 1);
    let counters = &task["biz_counters"];
    let corr = &counters["gp_correlation"];
    let evo = &corr["evolution"];
    assert_eq!(evo["total"], 1, "{task}");
    assert_eq!(evo["available"], 1);
    assert_eq!(evo["failed"], 0);
    assert_eq!(evo["compared"], detail["generations"][0]["viable_count"]);
    assert!(evo["penalized"].as_u64().unwrap() > 0, "{evo}");
    assert_eq!(
        corr["final_review"],
        json!({"total":0,"screened":0,"exact":0})
    );
    for kind in ["EvalGpBatch", "CurateScreen"] {
        assert!(counters["compute"][kind]["attempts"].as_u64().unwrap() > 0);
        assert_eq!(counters["compute"][kind]["failures"], 0);
    }
    (
        counters.clone(),
        detail["generations"][0]["best_fitness"].clone(),
    )
}

#[tokio::test]
async fn gp_worker_backfills_only_matching_horizon_and_exposes_cold_and_hot_task_stats() {
    let (_dir, manager, router) = fixture(None);
    workbench::market_fixture(manager.layout(), 72, true);
    let arena = api(
        &router,
        Method::POST,
        "/api/mining-arenas",
        Some(json!({
            "name": "offline", "universe": "all-stock", "benchmark": "000300.SH",
            "start_date": START, "end_date": END, "neutralize": "none",
            "min_list_days": 0, "ic_horizon": 5
        })),
        StatusCode::CREATED,
    )
    .await;
    let arena_id = arena["id"].as_i64().unwrap();
    // In this market high == close, so a seeded ts_corr(high, amount, 10)
    // candidate has a different expression hash but an identical fingerprint.
    let active = accept(&manager, arena_id, "ts_corr(close, amount, 10)", 5);
    let legacy = accept(&manager, arena_id, "ts_mean(close, 5)", 1);
    let full = fingerprints(&manager, active);
    let other = fingerprints(&manager, legacy);
    assert_eq!(full.len(), 1);
    assert_eq!(full[0].0, END);
    assert_eq!(other.len(), 1);

    let (stop, shutdown) = watch::channel(false);
    let (notify, ready) = oneshot::channel();
    let owner = manager.clone();
    let scheduler =
        tokio::spawn(async move { owner.run_scheduler_with_ready(shutdown, Some(notify)).await });
    ready.await.unwrap();
    let (cold, cold_best) = evolve(&router).await;
    let both = fingerprints(&manager, active);
    let (hot, hot_best) = evolve(&router).await;
    stop.send_replace(true);
    timeout(Duration::from_secs(20), scheduler)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    assert_eq!(both.len(), 2);
    assert_eq!(&both[1..], &full);
    let split = qsuite_research::gp::compute_split_dates(START, END, 0.70).unwrap();
    assert_eq!(both[0].0, split.train_end.to_string());
    assert_ne!(both[0].1, both[1].1);
    assert_eq!(fingerprints(&manager, active), both);
    assert_eq!(fingerprints(&manager, legacy), other);
    assert_eq!(cold["compute"]["ComputeFingerprints"]["attempts"], 1);
    assert!(hot["compute"].get("ComputeFingerprints").is_none());
    let cold = &cold["gp_correlation"]["evolution"];
    let hot = &hot["gp_correlation"]["evolution"];
    assert_eq!(cold["missing"], 1);
    assert_eq!(cold["cache_hits"], 0);
    assert_eq!(cold["backfilled"], 1);
    assert_eq!(hot["missing"], 0);
    assert_eq!(hot["cache_hits"], 1);
    assert_eq!(hot["backfilled"], 0);
    assert_eq!(cold["compared"], hot["compared"]);
    assert_eq!(cold["penalized"], hot["penalized"]);
    assert_eq!(cold_best, hot_best);
}
