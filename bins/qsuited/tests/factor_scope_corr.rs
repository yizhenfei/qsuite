mod common;
#[expect(dead_code, reason = "reuse the offline market without building a CLI")]
#[path = "support/workbench.rs"]
mod workbench;

use axum::{
    Router,
    http::{Method, StatusCode},
};
use common::{api, factor_set_builds::finish_local_task, fixture, get};
use qsuite_jobs::JobManager;
use qsuite_store::DataStore;
use serde_json::{Value, json};
use tokio::time::{Duration, sleep, timeout};

const INDEX: &str = "000300.SH";

async fn finish(
    manager: &JobManager,
    router: &Router,
    task: &Value,
    url: &str,
    status: &str,
) -> Value {
    let id = task["build_task_id"]
        .as_i64()
        .or_else(|| task["task_id"].as_i64())
        .unwrap();
    let result = timeout(Duration::from_secs(60), async {
        loop {
            let state = get(router, url).await;
            if matches!(
                state["status"].as_str(),
                Some("succeeded" | "ready" | "failed" | "cancelled")
            ) {
                break state;
            }
            sleep(Duration::from_millis(30)).await;
        }
    })
    .await;
    let state = finish_local_task(manager, id, result).await;
    assert_eq!(state["status"], status, "{state}");
    state
}

#[tokio::test]
async fn scope_universe_against_set_projects_the_parent_formula_then_correlates_only_index_members()
{
    let (_dir, manager, router) = fixture(None);
    let dates = workbench::market_fixture(manager.layout(), 48, true);
    let market = DataStore::new(manager.layout().market_dir());
    let mut members = market.read_index_constituent().unwrap();
    members.truncate(20);
    market.publish_index_constituent(&members).unwrap();
    let study = api(
        &router,
        Method::POST,
        "/api/studies",
        Some(json!({
            "name":"scoped-corr", "universe":"all-stock", "benchmark":INDEX,
            "min_list_days":0, "neutralize":"none", "exec_price":"open",
            "segments":[{"name":"train","start_date":dates[72],"end_date":dates[110]}],
            "phases":[{"phase_kind":"factor_screening","segment_seq":1}]
        })),
        StatusCode::CREATED,
    )
    .await;
    let study_id = study["id"].as_i64().unwrap();
    let root = format!("/api/studies/{study_id}");
    let mut ids = Vec::new();
    // All 20 index members have ranks below 0.5 on the 48-stock parent axis.
    // Ranking only the members, or including the entire parent in the
    // correlation, would give a V-shaped series instead of a negative line.
    for expr in ["close", "abs(cs_rank(close) - 0.5)"] {
        let factor = api(
            &router,
            Method::POST,
            "/api/factors",
            Some(json!({
                "toml":format!("[steps]\noutput='{expr}'"),
                "study": study_id.to_string(), "watermark":dates[1]
            })),
            StatusCode::CREATED,
        )
        .await;
        ids.push(factor["id"].as_i64().unwrap());
    }
    manager
        .db_pool()
        .write_tx(|tx| {
            tx.execute(
                "UPDATE study_factors SET status='evaluated' WHERE study_id=?",
                [study_id],
            )
        })
        .unwrap();
    let sets = format!("{root}/factor-sets");
    let queued = api(
        &router,
        Method::POST,
        &sets,
        Some(json!({
            "name":"index-members","source_kind":"derived",
            "spec":{"scope_universe":INDEX, "eval_start":dates[72],"exclude_ids":[ids[1]]}
        })),
        StatusCode::ACCEPTED,
    )
    .await;
    let set = finish(
        &manager,
        &router,
        &queued,
        &format!("{sets}/{}", queued["id"]),
        "ready",
    )
    .await;
    assert_eq!(set["spec"]["scope_universe"], INDEX);
    assert_eq!(set["factor_ids"], json!([ids[0]]));
    let corr = format!("{root}/factor-corrs");
    let job = api(
        &router,
        Method::POST,
        &corr,
        Some(json!({
            "factor_ids":[ids[1]],"against_set_id":set["id"]
        })),
        StatusCode::ACCEPTED,
    )
    .await;
    assert_eq!(job["scope_universe"], INDEX);
    let url = format!("{corr}/{}", job["corr_id"].as_str().unwrap());
    let completed = finish(&manager, &router, &job, &url, "succeeded").await;
    assert_eq!(completed["scope_universe"], INDEX);
    let result = &completed["result"];
    assert_eq!(result["scope_universe"], INDEX);
    assert_eq!(result["mode"], "against_set");
    let nearest = &result["neighbors"][0];
    assert_eq!(nearest["nearest_factor_id"], ids[0]);
    assert!(nearest["overlap_days"].as_u64().unwrap() > 30);
    assert!(
        nearest["mean_rank_corr"].as_f64().unwrap() < -0.999999,
        "{result}"
    );
}
