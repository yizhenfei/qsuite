use super::*;
use qsuite_store::DataStore;

async fn with_mandatory_columns(
    router: &Router,
    manager: &JobManager,
    name: &str,
    ids: &[i64],
) -> i64 {
    let row = api(router,Method::POST,SETS,Some(json!({
        "name":name,"source_kind":"derived","spec":{
            "accepted_only":false,"include_ids":ids,"max_discovery_end_date":"2024-12-31",
            "rolling":{"step_bars":10,"window_bars":40,"auto_import_global":true,"eval_horizon":5}
        }
    })),StatusCode::ACCEPTED).await;
    let set = row["id"].as_i64().unwrap();
    let detail = terminal(
        router,
        manager,
        &format!("{SETS}/{set}"),
        row["build_task_id"].as_i64().unwrap(),
    )
    .await;
    assert_eq!(detail["status"], "ready", "{detail}");
    set
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn first_binding_waits_for_publication_retains_rules_and_reserves_equivalent_tasks() {
    let (_dir, m, r) = fixture(None);
    market(&r, &m).await;
    let a = with_mandatory_columns(&r, &m, "unique", &[1, 3, 4]).await;
    let b = with_mandatory_columns(&r, &m, "repeated", &[1, 3, 1, 4, 1]).await;
    let store = DataStore::new(m.layout().market_dir());
    let publish = store.begin_publish().unwrap();
    let run = api(
        &r,
        Method::POST,
        &format!("{RUNS}?wait=false"),
        Some(rolling(b, "queued")),
        StatusCode::ACCEPTED,
    )
    .await;
    let id = run["id"].as_i64().unwrap();
    timeout(Duration::from_secs(15), async {
        while m.task(id).unwrap().wait_reason.as_deref() != Some("backoff") {
            assert!(m.task(id).unwrap().finished_at.is_none());
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    remove(&r, b).await;
    let count = task_count(&m);
    assert!(
        reject(&r, rolling(a, "collision"))
            .await
            .contains("same combination")
    );
    assert_eq!(task_count(&m), count);
    let pending: bool=m.db_pool().read().query_row(
        "SELECT total_core_secs=0 AND progress_done=0 AND snapshot_ref IS NULL AND factor_set_id IS NULL
           AND json_type(training_plan_json,'$.folds')='null' AND json_type(biz_counters_json,'$.compute') IS NULL
         FROM study_combine_runs JOIN tasks USING(task_id) JOIN task_stats USING(task_id)
         LEFT JOIN task_checkpoints USING(task_id) WHERE task_id=?", [id], |row|row.get(0)).unwrap();
    assert!(pending);
    drop(publish);
    let done = terminal(&r, &m, &format!("{RUNS}/{id}"), id).await;
    assert_eq!(done["status"], "completed", "{done}");
    assert_eq!(done["done_folds"], 8);
    let bound:bool=m.db_pool().read().query_row(
        "SELECT snapshot_ref=? AND total_core_secs>0 AND json_array_length(r.training_plan_json,'$.folds')=8
         AND r.training_plan_json=s.training_plan_json FROM study_combine_runs r
         JOIN factor_combine_specs s ON s.factor_id=r.result_factor_id
         JOIN task_stats USING(task_id) JOIN task_checkpoints USING(task_id) WHERE task_id=?",
         rusqlite::params![store.current_manifest_id().unwrap(),id],|row|row.get(0)).unwrap();
    assert!(bound);
    assert!(
        reject(&r, rolling(a, "post"))
            .await
            .contains("same combination")
    );
    m.db_pool()
        .write_tx(|tx| tx.execute("UPDATE studies SET fee_bps=15", []))
        .unwrap();
    let reuse = train(&r, rolling(a, "new_fee")).await;
    assert_eq!(reuse["result_factor_id"], done["result_factor_id"]);
    let charges: String = m
        .db_pool()
        .read()
        .query_row(
            "SELECT biz_counters_json FROM task_stats WHERE task_id=?",
            [reuse["id"].as_i64().unwrap()],
            |row| row.get(0),
        )
        .unwrap();
    let charges: Value = serde_json::from_str(&charges).unwrap();
    assert_eq!(charges["compute"].as_object().unwrap().len(), 1);
    assert_eq!(charges["compute"]["EvalCombine"]["attempts"], 1);
}

#[tokio::test]
async fn completed_legacy_row_without_source_is_not_a_fixed_retry() {
    let (_dir, m, r) = fixture(None);
    market(&r, &m).await;
    let id=m.db_pool().write_tx(|tx| {
        tx.execute_batch("INSERT INTO tasks(kind,title,study_id,priority,status,created_at,enqueued_at,updated_at)
            VALUES('combine','web_combo',1,2,'completed','old','old','old');
            INSERT INTO study_combine_runs(task_id,study_id,segment_seq,target_name,input_factor_ids_json,combine_config_json)
            VALUES(last_insert_rowid(),1,1,'web_combo','[1,2]','{}');")?;
        tx.query_row("SELECT task_id FROM study_combine_runs", [], |row| row.get::<_,i64>(0))
    }).unwrap();
    let path = format!("/api/tasks/{id}");
    let before = get(&r, &path).await;
    let count = task_count(&m);
    let err = api(
        &r,
        Method::POST,
        &format!("{path}/retry"),
        Some(json!({"op_id":"legacy","expected_state_version":before["state_version"]})),
        StatusCode::CONFLICT,
    )
    .await;
    let msg = err["error"]["message"].as_str().unwrap();
    for expected in ["固定列", "原切片", "续滚选列规则", "按原意", "换名新建"] {
        assert!(msg.contains(expected), "{msg}");
    }
    assert_eq!(task_count(&m), count);
    assert_eq!(
        get(&r, &path).await["state_version"],
        before["state_version"]
    );
}

#[tokio::test]
async fn unversioned_model_keeps_its_rule_after_delete_and_missing_evidence_stops_advance() {
    let (_dir, m, r) = fixture(None);
    market(&r, &m).await;
    let a = with_mandatory_columns(&r, &m, "a", &[1, 3, 4]).await;
    let b = with_mandatory_columns(&r, &m, "b", &[1, 3, 1, 4, 1]).await;
    let first = train(&r, rolling(b, "unversioned")).await;
    let id = first["result_factor_id"].as_i64().unwrap();
    remove(&r, b).await;
    m.db_pool().write_tx(|tx| tx.execute("UPDATE factor_combine_specs SET training_plan_json=json_remove(training_plan_json,'$.key_version') WHERE factor_id=?",[id])).unwrap();
    assert!(
        reject(&r, rolling(a, "equivalent"))
            .await
            .contains("same combination")
    );
    m.db_pool()
        .write_tx(|tx| tx.execute("UPDATE studies SET fee_bps=15", []))
        .unwrap();
    let reused = train(&r, rolling(a, "unversioned")).await;
    assert_eq!(reused["result_factor_id"], id);
    m.db_pool().write_tx(|tx| tx.execute("UPDATE factor_combine_specs SET training_plan_json=json_set(training_plan_json,'$.source.Rolling.spec.rolling',NULL) WHERE factor_id=?",[id])).unwrap();
    let before = task_count(&m);
    let message = reject(&r, rolling(a, "unversioned")).await;
    assert!(message.contains("续滚选列规则"), "{message}");
    accept(&r, id).await;
    let err = api(
        &r,
        Method::POST,
        "/api/studies/1/advance",
        Some(json!({})),
        StatusCode::CONFLICT,
    )
    .await;
    assert!(
        err["error"]["message"]
            .as_str()
            .unwrap()
            .contains("续滚选列规则"),
        "{err}"
    );
    assert_eq!(task_count(&m), before);
    assert_eq!(
        get(&r, "/api/studies/1").await["study"]["current_segment_seq"],
        1
    );
}

#[tokio::test]
async fn changed_key_cannot_authorize_a_retry_even_with_a_live_set() {
    let (_dir, m, r) = fixture(None);
    market(&r, &m).await;
    let set = publish(&r, &m, "31", "original").await;
    let row = train(&r, rolling(set, "trained")).await;
    let id = row["id"].as_i64().unwrap();
    m.db_pool().write_tx(|tx| tx.execute("UPDATE study_combine_runs SET training_plan_json=json_set(training_plan_json,'$.key','invalid') WHERE task_id=?",[id])).unwrap();
    let path = format!("/api/tasks/{id}");
    let done = get(&r, &path).await;
    let before = task_count(&m);
    let err = api(
        &r,
        Method::POST,
        &format!("{path}/retry"),
        Some(json!({"op_id":"bad_key","expected_state_version":done["state_version"]})),
        StatusCode::CONFLICT,
    )
    .await;
    let message = err["error"]["message"].as_str().unwrap();
    assert!(message.contains("与冻结计划一致"), "{message}");
    assert_eq!(task_count(&m), before);
    assert_eq!(
        get(&r, &path).await["total_core_secs"],
        done["total_core_secs"]
    );
}
