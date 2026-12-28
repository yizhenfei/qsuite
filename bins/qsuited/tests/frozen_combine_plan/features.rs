use super::*;

fn request_for(set: Option<i64>, name: &str, extra: &[i64]) -> Value {
    let mut body = rolling(set.unwrap_or_default(), name);
    if set.is_none() {
        body["factor_set_id"] = Value::Null;
        body["input_factor_ids"] = json!([1, 2, 3, 4, 5, 6, 9, 10]);
    }
    body["combine_config"]["extra_factor_ids"] = json!(extra);
    body
}

async fn prepare(m: &JobManager, r: &Router) -> i64 {
    market(r, m).await;
    let set = publish(r, m, "31", "original").await;
    m.db_pool()
        .write_tx(|tx| {
            tx.execute_batch(
                "INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at)
         SELECT 1,id,'evaluated','manual','old','old' FROM factors WHERE id IN (7,8)
         ON CONFLICT(study_id,factor_id) DO UPDATE SET status='evaluated';",
            )
        })
        .unwrap();
    set
}

#[tokio::test]
async fn extras_follow_feature_order_and_reopen_with_their_own_formulas() {
    let (_dir, m, r) = fixture(None);
    let set = prepare(&m, &r).await;
    for (index, (extra, expected)) in [
        ([9, 7], [9, 7]),
        ([9, 3], [3, 9]),
        ([8, 7], [7, 8]),
        ([7, 1], [1, 7]),
    ]
    .into_iter()
    .enumerate()
    {
        for source in [None, Some(set)] {
            let name = format!("columns_{index}_{}", source.is_some());
            let body = request_for(source, &name, &extra);
            api(
                &r,
                Method::POST,
                &format!("{RUNS}/dry-run"),
                Some(body.clone()),
                StatusCode::OK,
            )
            .await;
            let row = train(&r, body).await;
            assert_eq!(row["done_folds"], if source.is_some() { 8 } else { 1 });
            assert_eq!(
                row["combine_config"]["extra_factor_ids"],
                json!([extra[0].min(extra[1]), extra[0].max(extra[1])])
            );
            let fid = row["result_factor_id"].as_i64().unwrap();
            let detail = get(&r, &format!("/api/factors/{fid}?study_id=1")).await;
            assert!(detail.get("input_issue").is_none(), "{detail}");
            let spec = &detail["lgbm_spec"];
            for (snapshot, id) in spec["extra_factors"]
                .as_array()
                .unwrap()
                .iter()
                .zip(expected)
            {
                assert_eq!(snapshot["id"], id);
                let record = m
                    .factor_service()
                    .get_factor_in_study(Some(1), &id.to_string())
                    .unwrap();
                assert_eq!(snapshot["expr_toml"], record.expr_toml.unwrap());
                assert_eq!(snapshot["expr_hash"], record.expr_hash);
                let importance = spec["feature_importance"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|item| item["factor_id"] == id)
                    .unwrap();
                assert_eq!(importance["expr_hash"], record.expr_hash);
            }
            let before = task_count(&m);
            assert!(
                reject(&r, request_for(source, "other", &[extra[1], extra[0]]))
                    .await
                    .contains("same combination")
            );
            assert_eq!(task_count(&m), before);
        }
    }
}

fn replace_extra(m: &JobManager, id: i64, extra: &Value) {
    m.db_pool().write_tx(|tx|tx.execute(
        "UPDATE factor_combine_specs SET training_plan_json=NULL,extra_factors_json=? WHERE factor_id=?",
        rusqlite::params![extra.to_string(),id])).unwrap();
}

#[tokio::test]
async fn legacy_wrong_formulas_stay_visible_but_never_compute_or_accept_again() {
    let (_dir, m, r) = fixture(None);
    prepare(&m, &r).await;
    let source = request_for(None, "legacy", &[9, 7]);
    let trained = train(&r, source.clone()).await;
    let id = trained["result_factor_id"].as_i64().unwrap();
    let url = format!("/api/factors/{id}?study_id=1");
    let clean = get(&r, &url).await;
    let mut extras = clean["lgbm_spec"]["extra_factors"].clone();
    let a = extras[0]["expr_toml"].clone();
    extras[0]["expr_toml"] = extras[1]["expr_toml"].clone();
    extras[1]["expr_toml"] = a;
    replace_extra(&m, id, &extras);
    let before = task_count(&m);
    for endpoint in [url.clone(), format!("/api/factors/{id}")] {
        let data = get(&r, &endpoint).await;
        assert_eq!(data["input_issue"]["kind"], "mismatch");
        assert!(
            data["input_issue"]["message"]
                .as_str()
                .unwrap()
                .contains("换名新建")
        );
    }
    for (method, path, body) in [
        (Method::PUT, url.clone(), json!({"status":"accepted"})),
        (Method::PUT, url.clone(), json!({"description":"edit"})),
        (
            Method::POST,
            "/api/studies/1/factor-evals".into(),
            json!({"factor":id.to_string()}),
        ),
        (
            Method::POST,
            "/api/studies/1/factor-score-exports".into(),
            json!({"factor":id.to_string()}),
        ),
    ] {
        let err = api(&r, method, &path, Some(body), StatusCode::CONFLICT).await;
        assert!(
            err["error"]["message"].as_str().unwrap().contains("错配"),
            "{err}"
        );
    }
    assert!(reject(&r, source).await.contains("错配"));
    m.db_pool()
        .write_tx(|tx| {
            tx.execute(
                "UPDATE study_factors SET status='accepted' WHERE factor_id=?",
                [id],
            )
        })
        .unwrap();
    let blocked = api(
        &r,
        Method::POST,
        "/api/studies/1/advance",
        Some(json!({})),
        StatusCode::CONFLICT,
    )
    .await;
    assert!(
        blocked["error"]["message"]
            .as_str()
            .unwrap()
            .contains("错配")
    );
    assert_eq!(task_count(&m), before);
    let after = get(&r, &url).await;
    assert_eq!(after["factor"]["status"], "accepted");
    assert_eq!(after["lgbm_spec"]["extra_factors"], extras);
    assert_eq!(after["evals"], clean["evals"]);
    assert_eq!(
        after["lgbm_spec"]["model_blob_sha256"],
        clean["lgbm_spec"]["model_blob_sha256"]
    );
    assert_eq!(
        get(&r, "/api/studies/1").await["study"]["current_segment_seq"],
        1
    );
}

#[tokio::test]
async fn insufficient_column_evidence_is_distinct_from_proven_mismatch() {
    let (_dir, m, r) = fixture(None);
    let set = prepare(&m, &r).await;
    let run = train(&r, request_for(Some(set), "unverified", &[9, 7])).await;
    let id = run["result_factor_id"].as_i64().unwrap();
    let url = format!("/api/factors/{id}?study_id=1");
    let good = get(&r, &url).await["lgbm_spec"]["extra_factors"].clone();
    for field in ["id", "expr_hash", "expr_toml"] {
        let mut unknown = good.clone();
        unknown[1][field] = if field == "id" {
            Value::Null
        } else {
            json!("")
        };
        replace_extra(&m, id, &unknown);
        assert_eq!(get(&r, &url).await["input_issue"]["kind"], "unverified");
        let before = task_count(&m);
        api(
            &r,
            Method::POST,
            "/api/studies/1/factor-evals",
            Some(json!({"factor":id.to_string()})),
            StatusCode::CONFLICT,
        )
        .await;
        assert_eq!(task_count(&m), before);
    }
    for malformed in [json!([good[0]]), json!([good[1], good[1]])] {
        replace_extra(&m, id, &malformed);
        assert_eq!(get(&r, &url).await["input_issue"]["kind"], "unverified");
    }
    replace_extra(&m, id, &json!([good[1], good[0]]));
    assert_eq!(get(&r, &url).await["input_issue"]["kind"], "mismatch");
}

#[tokio::test]
async fn archived_input_proof_precedes_cached_score_and_evaluation_retries() {
    let (_dir, m, r) = fixture(None);
    prepare(&m, &r).await;
    let run = train(&r, request_for(None, "archived", &[9, 7])).await;
    let id = run["result_factor_id"].as_i64().unwrap();
    let url = format!("/api/factors/{id}?study_id=1");
    let mut extra = get(&r, &url).await["lgbm_spec"]["extra_factors"].clone();
    let mut tasks = Vec::new();
    for endpoint in ["factor-evals", "factor-score-exports"] {
        let out = api(
            &r,
            Method::POST,
            &format!("/api/studies/1/{endpoint}"),
            Some(json!({"factor":id.to_string()})),
            StatusCode::ACCEPTED,
        )
        .await;
        let task = out["task_id"].as_i64().unwrap();
        let path = format!("/api/tasks/{task}");
        let done = terminal(&r, &m, &path, task).await;
        assert_eq!(done["status"], "completed", "{done}");
        tasks.push((path, done));
    }
    let before = task_count(&m);
    extra[1]["expr_toml"] = extra[0]["expr_toml"].clone();
    replace_extra(&m, id, &extra);
    for (path, done) in tasks {
        let err = api(
            &r,
            Method::POST,
            &format!("{path}/retry"),
            Some(json!({"op_id":"guard_old","expected_state_version":done["state_version"]})),
            StatusCode::CONFLICT,
        )
        .await;
        assert!(
            err["error"]["message"].as_str().unwrap().contains("错配"),
            "{err}"
        );
        let now = get(&r, &path).await;
        assert_eq!(now["total_core_secs"], done["total_core_secs"]);
        assert_eq!(now["status"], "completed");
    }
    let err = api(
        &r,
        Method::PUT,
        &format!("/api/factors/{id}"),
        Some(json!({"name":"changed"})),
        StatusCode::CONFLICT,
    )
    .await;
    assert!(err["error"]["message"].as_str().unwrap().contains("错配"));
    assert_eq!(task_count(&m), before);
}

#[tokio::test]
async fn continuation_keeps_the_original_formula_when_an_extra_becomes_primary() {
    let (_dir, m, r) = fixture(None);
    let set = prepare(&m, &r).await;
    let run = train(&r, request_for(Some(set), "promoted", &[9, 7])).await;
    let id = run["result_factor_id"].as_i64().unwrap();
    let store = m.factor_service();
    let spec = store
        .get_factor_detail_in_study(Some(1), &id.to_string())
        .unwrap()
        .lgbm_spec
        .unwrap();
    assert!(spec.input_factors.iter().all(|f| f.id != Some(7)));
    let archived = spec.extra_factors.iter().find(|f| f.id == Some(7)).unwrap();
    accept(&r, id).await;
    remove(&r, set).await;
    api(
        &r,
        Method::POST,
        "/api/studies/1/advance",
        Some(json!({})),
        StatusCode::OK,
    )
    .await;
    let task: i64 = m
        .db_pool()
        .read()
        .query_row("SELECT task_id FROM study_segment_eval_tasks", [], |row| {
            row.get(0)
        })
        .unwrap();
    let done = terminal(&r, &m, &format!("/api/tasks/{task}"), task).await;
    assert_eq!(done["status"], "completed", "{done}");
    let mut model = store.get_segment_combine_model(id, 1, 2).unwrap().unwrap();
    let ordered = model
        .input_factors
        .iter()
        .map(|f| f.id.unwrap())
        .collect::<Vec<_>>();
    let active = members(&m, &model.model_blob_sha256, &ordered);
    assert_eq!(active.len(), 12);
    let first_columns = spec
        .input_factors
        .iter()
        .map(|f| f.id.unwrap())
        .chain([7])
        .collect::<Vec<_>>();
    assert_eq!(
        &active[..8],
        members(&m, &spec.model_blob_sha256, &first_columns)
    );
    for ids in &active {
        for extra in [7, 9] {
            assert_eq!(ids.iter().filter(|&&id| id == extra).count(), 1);
        }
    }
    assert_eq!(ordered.len(), 10);
    let i = ordered.iter().position(|&id| id == 7).unwrap();
    assert_eq!(model.input_factors[i].expr_toml, archived.expr_toml);
    assert_eq!(model.input_factors[i].expr_hash, archived.expr_hash);
    spec.check_segment_inputs(&model.input_factors, &model.extra_factors)
        .unwrap();
    model.input_factors[i].expr_toml = spec.input_factors[0].expr_toml.clone();
    assert!(
        spec.check_segment_inputs(&model.input_factors, &model.extra_factors)
            .is_err()
    );
    model.input_factors[i] = archived.clone();
    model.extra_factors.swap(0, 1);
    assert!(
        spec.check_segment_inputs(&model.input_factors, &model.extra_factors)
            .is_err()
    );
}

#[tokio::test]
async fn historical_feature_rows_are_matched_by_id_and_must_be_unambiguous() {
    let (_dir, m, r) = fixture(None);
    prepare(&m, &r).await;
    let run = train(&r, request_for(None, "historic", &[9, 7])).await;
    let id = run["result_factor_id"].as_i64().unwrap();
    let url = format!("/api/factors/{id}?study_id=1");
    let clean = get(&r, &url).await;
    let mut rows = clean["lgbm_spec"]["feature_importance"]
        .as_array()
        .unwrap()
        .clone();
    let save = |rows: &[Value]| {
        m.db_pool().write_tx(|tx|tx.execute(
        "UPDATE factor_combine_specs SET training_plan_json=NULL,feature_importance_json=? WHERE factor_id=?",
        rusqlite::params![json!(rows).to_string(),id])).unwrap()
    };
    rows.reverse();
    assert_eq!(save(&rows), 1);
    assert!(get(&r, &url).await.get("input_issue").is_none());
    let saved = rows.pop().unwrap();
    save(&rows);
    assert_eq!(get(&r, &url).await["input_issue"]["kind"], "unverified");
    rows.push(rows[0].clone());
    save(&rows);
    assert_eq!(get(&r, &url).await["input_issue"]["kind"], "unverified");
    *rows.last_mut().unwrap() = saved;
    rows[0]["expr_hash"] = rows[1]["expr_hash"].clone();
    save(&rows);
    assert_eq!(get(&r, &url).await["input_issue"]["kind"], "mismatch");
}
