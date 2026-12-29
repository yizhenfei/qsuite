mod common;
#[expect(
    dead_code,
    reason = "reuse the offline market without invoking the remote CLI"
)]
#[path = "support/workbench.rs"]
mod workbench;

use axum::http::{Method, StatusCode};
use common::{api, fixture};
use qsuite_research::gru::RunConfig;
use serde_json::{Value, json};

#[tokio::test]
async fn scoped_gru_train_and_search_freeze_the_inherited_index_in_the_submission() {
    let (_dir, manager, router) = fixture(None);
    manager.disable_auto_dispatch();
    workbench::market_fixture(manager.layout(), 12, true);
    let study = api(
        &router,
        Method::POST,
        "/api/studies",
        Some(json!({
            "name":"gru-scope", "market":"cn_a", "universe":"all-stock", "min_list_days":0,
            "neutralize":"none", "benchmark":"000300.SH",
            "segments":[{"name":"train","start_date":"2024-01-04","end_date":"2024-05-31"}],
            "phases":[{"phase_kind":"factor_screening","segment_seq":1},
                      {"phase_kind":"factor_combine","segment_seq":1}]
        })),
        StatusCode::CREATED,
    )
    .await["id"]
        .as_i64()
        .unwrap();
    let id = api(
        &router,
        Method::POST,
        "/api/factors",
        Some(json!({
            "study":study.to_string(),"watermark":"2024-01-03","toml":"[steps]\noutput = 'open'"
        })),
        StatusCode::CREATED,
    )
    .await["id"]
        .as_i64()
        .unwrap();
    // Supply the result of the asynchronous window evaluation directly.
    let set = manager.db_pool().write_tx(|tx| {
        tx.execute("UPDATE study_factors SET status='accepted' WHERE study_id=? AND factor_id=?", [study,id])?;
        tx.execute(
            "INSERT INTO study_factor_sets(study_id,name,source_kind,spec_json,created_at,updated_at,factor_count,eval_config_hash)
             VALUES(?,'scoped','derived',?,'now','now',1,'eval')",
            rusqlite::params![study,json!({"scope_universe":"000300.SH","eval_start":"2024-01-04"}).to_string()]
        )?;
        let set = tx.last_insert_rowid();
        tx.execute("INSERT INTO study_factor_set_items(set_id,factor_id) VALUES(?,?)",[set,id])?;
        Ok::<_,rusqlite::Error>(set)
    }).unwrap();
    let path = format!("/api/studies/{study}/gru-combines");
    let train = |scope: Value| json!({"mode":"train","factor_set_id":set,"gru_config":{"scope_universe":scope}});
    let bad = api(
        &router,
        Method::POST,
        &path,
        Some(train(json!("000905.SH"))),
        StatusCode::BAD_REQUEST,
    )
    .await;
    let message = bad["error"]["message"].as_str().unwrap();
    assert!(
        message.contains("000300.SH") && message.contains("000905.SH"),
        "{message}"
    );

    let search = json!({"mode":"mine","factor_set_id":set, "mine_config":{
        "walk_forward":{"window_mode":"rolling","train_window":20,"valid_window":5,
            "retrain_every":5,"label_mode":"cs_rank","preprocess":"cs_zscore","predict_scope":"all"},
        "search":{"strategy":"grid","max_trials":2,"max_accepted":1,"search_seed":42,
            "device":"cpu","feature_sets":["ohlcv_basic"],"seq_lens":[3,5],
            "hidden_sizes":[8],"num_layers":[1],"dropouts":[0.0],"losses":["ic_loss"],
            "label_horizons":[1],"learning_rates":[0.001],"epochs":1,
            "early_stopping_patience":1,"days_per_batch":2,"seeds_groups":[[42]]}
    }});
    let mut inherited = None;
    for (body, prediction) in [
        (train(Value::Null), "filtered"),
        (train(json!("000300.SH")), "filtered"),
        (search, "all"),
    ] {
        let run = api(
            &router,
            Method::POST,
            &path,
            Some(body),
            StatusCode::ACCEPTED,
        )
        .await;
        assert_eq!(run["selection_universe"], "000300.SH");
        let (raw, plan): (String, String) = manager
            .db_pool()
            .read()
            .query_row(
                "SELECT config_toml, training_plan_json FROM gru_mining_runs WHERE task_id=?",
                [run["id"].as_i64().unwrap()],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        let config: RunConfig = toml::from_str(&raw).unwrap();
        let plan: Value = serde_json::from_str(&plan).unwrap();
        assert_eq!(plan["universe"], "all-stock");
        assert_eq!(plan["selection_scope"], "000300.SH");
        assert_eq!(plan["sampling"]["scope_universe"], "000300.SH");
        assert_eq!(plan["sampling"]["predict_scope"], prediction);
        let train = if let Some(train) = config.train {
            let pair = (raw, plan.clone());
            assert_eq!(inherited.get_or_insert_with(|| pair.clone()), &pair);
            train
        } else {
            let mine = config.mine.unwrap();
            assert_eq!(mine.trial_count().unwrap(), 2);
            mine.train_config([0; 9])
        };
        assert_eq!(train.scope_universe.as_deref(), Some("000300.SH"));
        assert_eq!(
            serde_json::to_value(train.predict_scope).unwrap(),
            prediction
        );
    }
}
