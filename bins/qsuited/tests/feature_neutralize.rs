mod common;
#[expect(
    dead_code,
    reason = "use the isolated market fixture without launching a remote CLI"
)]
#[path = "support/workbench.rs"]
mod workbench;

use axum::http::{Method, StatusCode};
use common::{api, fixture};
use serde_json::{Value, json};

#[tokio::test]
async fn feature_neutralize_validation_preflight_and_frozen_configs() {
    let (_dir, m, router) = fixture(None);
    m.disable_auto_dispatch();
    workbench::market_fixture(m.layout(), 12, true);
    let study=api(&router,Method::POST,"/api/studies",Some(json!({
        "name":"feature", "market":"cn_a","universe":"all-stock","min_list_days":0,
        "neutralize":"none","benchmark":"000300.SH",
        "segments":[{"name":"train","start_date":"2024-03-04","end_date":"2024-05-31"}],
        "phases":[{"phase_kind":"factor_screening","segment_seq":1},{"phase_kind":"factor_combine","segment_seq":1}]
    })),StatusCode::CREATED).await["id"].as_i64().unwrap();
    for field in ["open", "close"] {
        api(&router,Method::POST,"/api/factors",Some(json!({
            "study":study.to_string(),"watermark":"2024-01-03","toml":format!("[steps]\noutput = '{field}'")
        })),StatusCode::CREATED).await;
    }
    let set=m.db_pool().write_tx(|tx|{
        tx.execute("UPDATE study_factors SET status='accepted' WHERE study_id=?",[study])?;
        tx.execute("INSERT INTO study_factor_sets(study_id,name,source_kind,spec_json,created_at,updated_at,factor_count,eval_config_hash)
                    VALUES(?,'input','derived','{}','now','now',2,'eval')",[study])?;
        let set=tx.last_insert_rowid();
        tx.execute("INSERT INTO study_factor_set_items(set_id,factor_id) SELECT ?, factor_id FROM study_factors WHERE study_id=?",[set,study])?;
        Ok::<_,rusqlite::Error>(set)
    }).unwrap();
    let combine = format!("/api/studies/{study}/combine-runs");
    let dry = format!("{combine}/dry-run");
    let gru = format!("/api/studies/{study}/gru-combines");
    let input = |feature: Value| json!({"combine_config":{"linear":{"method":"equal_rank"},"feature_neutralize":feature}});
    let sector = json!({"mode":"sector_size"});
    let preview = api(
        &router,
        Method::POST,
        &dry,
        Some(input(sector.clone())),
        StatusCode::OK,
    )
    .await;
    assert_eq!(preview["resolved_config"]["feature_neutralize"], sector);
    assert_eq!(preview["feature_requirements"]["circ_cap"], true);
    assert!(preview["feature_requirements"]["folds"].is_array());
    for url in [&dry, &combine] {
        for (feature, status, reason) in [
            (
                json!({"mode":"cne5","cne5_styles":["size","size"]}),
                StatusCode::BAD_REQUEST,
                "feature_neutralize",
            ),
            (
                json!({"mode":"sector_size","controls":"sector"}),
                StatusCode::BAD_REQUEST,
                "controls",
            ),
            (
                json!({"mode":"cne5","strength":1}),
                StatusCode::UNPROCESSABLE_ENTITY,
                "strength",
            ),
            (json!({"mode":"cne5"}), StatusCode::CONFLICT, "CNE5"),
        ] {
            let error = api(&router, Method::POST, url, Some(input(feature)), status).await;
            assert!(error.to_string().contains(reason), "{error}");
        }
    }
    let run = api(
        &router,
        Method::POST,
        &combine,
        Some(input(sector.clone())),
        StatusCode::ACCEPTED,
    )
    .await;
    assert_eq!(run["combine_config"]["feature_neutralize"], sector);
    let duplicate = api(
        &router,
        Method::POST,
        &combine,
        Some(input(sector.clone())),
        StatusCode::CONFLICT,
    )
    .await;
    assert!(
        duplicate.to_string().contains("same combination"),
        "{duplicate}"
    );
    let plain = api(
        &router,
        Method::POST,
        &dry,
        Some(input(Value::Null)),
        StatusCode::OK,
    )
    .await;
    assert!(plain["resolved_config"].get("feature_neutralize").is_none());
    assert!(plain.get("feature_requirements").is_none());
    for mut body in [
        json!({"mode":"train","factor_set_id":set,"gru_config":{"train_window":20,"valid_window":5,"seq_len":3}}),
        json!({"mode":"mine","factor_set_id":set,"mine_config":{
            "walk_forward":{"window_mode":"rolling","train_window":20,"valid_window":5,"retrain_every":5,"label_mode":"cs_rank","preprocess":"cs_zscore"},
            "search":{"strategy":"grid","max_trials":2,"max_accepted":1,"search_seed":42,
                "device":"cpu","feature_sets":["ohlcv_basic"],"seq_lens":[3,5],
                "hidden_sizes":[8],"num_layers":[1],"dropouts":[0.0],"losses":["ic_loss"],
                "label_horizons":[1],"learning_rates":[0.001],"epochs":1,
                "early_stopping_patience":1,"days_per_batch":2,"seeds_groups":[[42]]}
        }}),
    ] {
        let path = if body["mode"] == "mine" {
            "/mine_config/walk_forward"
        } else {
            "/gru_config"
        };
        for (feature, status) in [
            (json!({"mode":"bad"}), StatusCode::BAD_REQUEST),
            (json!({"mode":"cne5"}), StatusCode::CONFLICT),
            (sector.clone(), StatusCode::ACCEPTED),
        ] {
            body.pointer_mut(path).unwrap()["feature_neutralize"] = feature;
            let out = api(&router, Method::POST, &gru, Some(body.clone()), status).await;
            if status != StatusCode::ACCEPTED {
                assert!(out.to_string().contains("feature_neutralize"), "{out}");
                continue;
            }
            let (raw, plan): (String, String) = m
                .db_pool()
                .read()
                .query_row(
                    "SELECT config_toml, training_plan_json FROM gru_mining_runs WHERE task_id=?",
                    [out["id"].as_i64().unwrap()],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .unwrap();
            let plan: Value = serde_json::from_str(&plan).unwrap();
            assert_eq!(plan["feature_neutralize"], sector);
            assert_eq!(plan["feature_neutralize_version"], "feature_neutralize_v1");
            let config: qsuite_research::gru::RunConfig = toml::from_str(&raw).unwrap();
            let task_id = out["id"].as_i64().unwrap();
            m.cancel(task_id, m.task(task_id).unwrap().state_version)
                .unwrap();
            let retry = m.retry(task_id, "feature_retry").unwrap();
            let saved: String = m
                .db_pool()
                .read()
                .query_row(
                    "SELECT training_plan_json FROM gru_mining_runs WHERE task_id=?",
                    [retry.task_id],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(serde_json::from_str::<Value>(&saved).unwrap(), plan);
            let candidates = config.candidates().unwrap();
            assert_eq!(candidates.len(), if body["mode"] == "mine" { 2 } else { 1 });
            assert!(
                candidates
                    .iter()
                    .all(|c| json!(c.train_config.feature_neutralize) == sector)
            );
        }
    }
}
