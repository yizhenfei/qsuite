mod common;

use axum::http::{Method, StatusCode};
use qsuite_factor_service::{FactorService, FactorServiceError};
use rusqlite::{Connection, OpenFlags};
use serde_json::{Value, json};

const SETS: &str = "/api/studies/26/factor-sets";

fn spec(extra: Value) -> Value {
    let mut filters = json!({
        "accepted_only":true, "exclude_sources":["manual"], "max_discovery_end_date":"2024-09-30"
    });
    filters
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    filters
}

struct Fixture {
    router: axum::Router,
    store: FactorService,
    observer: Connection,
    _dir: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Self {
        let (dir, manager, router) = common::fixture(None);
        manager.db_pool().write_tx(|tx| tx.execute_batch(r#"
            INSERT INTO studies(id,name,universe,benchmark,neutralize,exec_price,created_at,updated_at)
            VALUES (26,'screen','all-stock','000300.SH','none','open','d','d');
            INSERT INTO study_segments(study_id,seq,name,start_date,end_date)
            VALUES (26,1,'screen','2024-01-02','2024-12-31');
            INSERT INTO study_phases(study_id,phase_kind,segment_seq) VALUES (26,'factor_screening',1);
            WITH seed(id,src,wm) AS (VALUES
                (70825,'llm','2024-09-30'), (70835,'gp','2024-09-01'), (70828,'gp','2024-09-01'),
                (70831,'manual','2024-09-01'), (70820,'gp','2024-10-01'), (70821,'llm',NULL),
                (70840,'manual',NULL))
            INSERT INTO factors(id,kind,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,
                source,discovery_end_date,field_groups_json,created_at,updated_at)
            SELECT id,'expr','[steps]
output="open + '||id||'"','x'||id,'x'||id,'x'||id,src,wm,
                CASE id WHEN 70831 THEN '["fundamental"]' ELSE '["ohlcv"]' END,'d','d' FROM seed;
            INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at)
            SELECT 26,id,CASE id WHEN 70828 THEN 'evaluated' ELSE 'accepted' END,'manual','d','d'
            FROM factors WHERE id != 70840;
            INSERT INTO factor_evals(factor_id,eval_config_hash,data_latest_date,start_date,end_date,trading_days,
                universe,benchmark,min_list_days,neutralize,exec_price,truncation,decay,booksize,ic_horizon,
                param_overrides_json,ic_periods,excess_pnl,total_excess_return,ann_excess_return,ann_raw_return,
                max_drawdown,max_dd_days,win_days_ratio,fitness,ir,avg_long_count,avg_pool_count,two_sided_turnover,
                limit_up_blocked_count,limit_up_blocked_ratio,limit_down_blocked_count,suspended_blocked_count,
                detail_json,evaluated_at)
            SELECT id,'stub','2024-12-31','2024-01-02','2024-12-31',240,'all-stock','000300.SH',60,'none','open',
                0.05,0,1.0,1,'{}',240,0.1,0.1,0.1,0.1,0.1,10,0.5,CASE WHEN id IN (70825,70835) THEN 2 ELSE 4 END,
                CASE id WHEN 70835 THEN 2 ELSE 1 END,50,100,CASE id WHEN 70835 THEN 0.1 ELSE 0.3 END,0,0,0,0,'{}','d'
            FROM factors WHERE id NOT IN (70820,70840);
            INSERT INTO study_segment_evals(study_id,factor_id,segment_seq,eval_id)
            SELECT 26,factor_id,1,id FROM factor_evals;
            INSERT INTO study_factor_sets(id,study_id,name,source_kind,spec_json,factor_count,created_at,updated_at)
            VALUES (1,26,'legacy','derived','{"max_factors":1}',2,'d','d');
            INSERT INTO study_factor_set_items(set_id,factor_id) VALUES (1,70825),(1,70835);
        "#)).unwrap();
        let store = manager.factor_service();
        let observer =
            Connection::open_with_flags(store.path(), OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        Self {
            router,
            store,
            observer,
            _dir: dir,
        }
    }

    fn version(&self) -> i64 {
        self.observer
            .query_row("PRAGMA data_version", [], |r| r.get(0))
            .unwrap()
    }

    async fn ready(&self, body: Value, ids: &[i64]) -> Value {
        let result = common::api(
            &self.router,
            Method::POST,
            SETS,
            Some(body),
            StatusCode::CREATED,
        )
        .await;
        assert_eq!(result["status"], "ready");
        assert_eq!(result["factor_ids"], json!(ids));
        assert_eq!(result["factor_count"], ids.len());
        let id = result["id"].as_i64().unwrap();
        assert_eq!(
            common::get(&self.router, &format!("{SETS}/{id}")).await,
            result
        );
        let (count, members, tasks): (usize, String, usize) = self
            .observer
            .query_row(
                "SELECT factor_count, (SELECT json_group_array(factor_id ORDER BY factor_id)
             FROM study_factor_set_items WHERE set_id=?1), (SELECT count(*) FROM tasks)
             FROM study_factor_sets WHERE id=?1",
                [id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        let mut sorted = ids.to_vec();
        sorted.sort_unstable();
        assert_eq!((count, tasks), (ids.len(), 0));
        assert_eq!(serde_json::from_str::<Vec<i64>>(&members).unwrap(), sorted);
        result
    }

    async fn reject(&self, body: Value, field: &str) -> String {
        // This separate SQLite connection observes every commit, including unrelated table writes.
        let before = self.version();
        let result = common::api(
            &self.router,
            Method::POST,
            SETS,
            Some(body.clone()),
            StatusCode::BAD_REQUEST,
        )
        .await;
        assert_eq!(result["error"]["code"], "invalid_request");
        let message = result["error"]["message"].as_str().unwrap();
        assert!(message.contains(field), "{body} -> {message}");
        let err = self
            .store
            .create_study_factor_set(Some("26"), &serde_json::from_value(body).unwrap())
            .unwrap_err();
        assert!(
            matches!(&err, FactorServiceError::InvalidInput(msg) if msg.contains(field)),
            "{err}"
        );
        assert_eq!(self.version(), before);
        message.to_owned()
    }

    fn reopen(self, sets: &[Value]) {
        let path = self.store.path().to_owned();
        drop((self.router, self.store, self.observer));
        let reader = FactorService::open_read_only_if_exists(&path, &Default::default())
            .unwrap()
            .unwrap();
        for set in sets {
            let detail = reader
                .get_study_factor_set(Some("26"), set["id"].as_i64().unwrap())
                .unwrap();
            assert_eq!(json!(detail), *set);
        }
        let db = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        assert_eq!(
            db.query_row("PRAGMA quick_check", [], |r| r.get::<_, String>(0))
                .unwrap(),
            "ok"
        );
        assert!(
            !db.prepare("PRAGMA foreign_key_check")
                .unwrap()
                .exists([])
                .unwrap()
        );
    }
}

#[tokio::test]
async fn static_cap_limits_published_members_but_not_preview_or_prior_sets() {
    let f = Fixture::new();
    let legacy = common::get(&f.router, &format!("{SETS}/1")).await;
    assert_eq!(legacy["spec"]["max_factors"], 1);
    assert_eq!(legacy["factor_ids"], json!([70825, 70835]));
    let mut saved = vec![legacy];
    for (name, extra, ids) in [
        ("control", json!({}), &[70825, 70835][..]),
        ("unbounded", json!({"max_factors":null}), &[70825, 70835]),
        ("raw", json!({"max_factors":1}), &[70825]),
        (
            "empty",
            json!({"max_factors":1,"field_group_quotas":{}}),
            &[70825],
        ),
        (
            "ordinary",
            json!({"max_factors":1,"exact_orthogonal":false}),
            &[70825],
        ),
        (
            "exact",
            json!({"max_factors":1,"exact_orthogonal":true}),
            &[70825],
        ),
        (
            "soft",
            json!({"max_factors":1,"field_group_quotas":{"fundamental":{"min":1}}}),
            &[70825],
        ),
        (
            "equal",
            json!({"max_factors":2,"priority":"ir"}),
            &[70835, 70825],
        ),
        ("large", json!({"max_factors":usize::MAX}), &[70825, 70835]),
        ("ir", json!({"max_factors":1,"sort_by":"ir"}), &[70835]),
        ("larger", json!({"max_factors":3}), &[70825, 70835]),
        (
            "turnover",
            json!({"max_factors":1,"sort_by":"low_turnover"}),
            &[70835],
        ),
    ] {
        let filters = spec(extra);
        let before = f.version();
        let preview = common::api(
            &f.router,
            Method::POST,
            &format!("{SETS}/preview"),
            Some(filters.clone()),
            StatusCode::OK,
        )
        .await;
        assert_eq!(f.version(), before);
        for field in ["source_count", "metric_passed_count", "selected_count"] {
            assert_eq!(preview[field], 2);
        }
        assert_eq!(preview["items"][0]["factor_id"], ids[0]);
        assert_eq!(preview["field_group_counts"], json!({"ohlcv":2}));
        let created = f.ready(json!({"name":name,"spec":filters}), ids).await;
        assert_eq!(created["spec"]["max_factors"], filters["max_factors"]);
        assert_eq!(created["field_group_counts"], json!({"ohlcv":ids.len()}));
        let gaps = if name == "soft" {
            json!([{"field_group":"fundamental","required_min":1,"actual_count":0}])
        } else {
            json!([])
        };
        assert_eq!(created["quota_shortfalls"], gaps);
        saved.push(created);
    }
    f.reopen(&saved);
}

#[tokio::test]
async fn static_selection_can_lock_a_candidate_beyond_the_preview_page() {
    let f = Fixture::new();
    f.store
        .write_tx(|tx| {
            tx.execute_batch(
                r#"
            WITH RECURSIVE more(id) AS (SELECT 71000 UNION ALL SELECT id+1 FROM more WHERE id<71500)
            INSERT INTO factors(id,kind,expr_toml,expr_hash,canonical_hash,oriented_canonical_hash,
                source,discovery_end_date,field_groups_json,created_at,updated_at)
            SELECT id,'expr','[steps]
output="high + '||id||'"','x'||id,'x'||id,'x'||id,'gp','2024-09-01','["ohlcv"]','d','d' FROM more;
            INSERT INTO study_factors(study_id,factor_id,status,origin,added_at,updated_at)
            SELECT 26,id,'accepted','manual','d','d' FROM factors WHERE id >= 71000;
        "#,
            )?;
            Ok(())
        })
        .unwrap();
    let filters = spec(json!({"max_factors":1,"include_ids":[71500]}));
    let preview = f
        .store
        .preview_study_factor_set(
            Some("26"),
            &serde_json::from_value(filters.clone()).unwrap(),
        )
        .unwrap();
    assert_eq!(preview.selected_count, 503);
    assert!(preview.items_truncated);
    assert_eq!(preview.items.len(), 500);
    assert!(preview.items.iter().all(|item| item.factor_id != 71500));
    let saved = f
        .ready(json!({"name":"outside","spec":filters}), &[71500])
        .await;
    assert_eq!(saved["items"][0]["fitness"], Value::Null);
    f.reopen(&[saved]);
}

#[tokio::test]
async fn eligible_includes_lock_distinct_seats_only_in_non_exact_mode() {
    let f = Fixture::new();
    for (name, extra, want) in [
        ("lock", json!({}), 70835),
        ("empty", json!({"field_group_quotas":{}}), 70835),
        (
            "quota",
            json!({"field_group_quotas":{"ohlcv":{"max":2}}}),
            70835,
        ),
        ("exact", json!({"exact_orthogonal":true}), 70825),
        (
            "exact-quota",
            json!({"exact_orthogonal":true,"field_group_quotas":{"ohlcv":{"max":2}}}),
            70825,
        ),
    ] {
        let mut filters = spec(extra);
        filters["include_ids"] = json!([70828, 70835, 70835]);
        filters["max_factors"] = json!(1);
        let result = f.ready(json!({"name":name,"spec":filters}), &[want]).await;
        assert_eq!(result["spec"]["include_ids"], filters["include_ids"]);
    }
    // The lower-ranked include is outside the scalar pass. The other seat goes to the top eligible factor.
    let selected = f
        .ready(
            json!({"name":"backfill","spec":{
                "accepted_only":true,"min_fitness":3,"include_ids":[70835,70835],"max_factors":2,
                "max_discovery_end_date":"2024-09-30","field_group_quotas":{"ohlcv":{"max":1}}
            }}),
            &[70831, 70835],
        )
        .await;
    assert_eq!(
        selected["field_group_counts"],
        json!({"fundamental":1,"ohlcv":1})
    );
    let reserved = f
        .ready(
            json!({"name":"reserved","spec":{
                "accepted_only":true,"max_factors":1,"max_discovery_end_date":"2024-09-30",
                "field_group_quotas":{"ohlcv":{"min":1}}
            }}),
            &[70825],
        )
        .await;
    assert_eq!(reserved["quota_shortfalls"], json!([]));
    f.reopen(&[selected, reserved]);
}

#[tokio::test]
async fn invalid_locks_and_manual_overflow_reject_before_writing() {
    let f = Fixture::new();
    for (extra, field) in [
        (json!({"max_factors":0}), "max_factors"),
        (json!({"include_ids":[70825,70835,70825]}), "max_factors"),
        (
            json!({"include_ids":[70835,70825],"field_group_quotas":{"ohlcv":{"max":2}}}),
            "max_factors",
        ),
        (
            json!({"include_ids":[70825],"exclude_ids":[70825]}),
            "include_ids",
        ),
        (
            json!({"include_ids":[70825],"exclude_set_ids":[1]}),
            "include_ids",
        ),
        (
            json!({"include_ids":[70825],"field_group_quotas":{"ohlcv":{"max":0}}}),
            "field_group_quotas",
        ),
        (json!({"include_ids":[70831]}), "source"),
        (json!({"include_ids":[70820]}), "max_discovery_end_date"),
        (json!({"include_ids":[70821]}), "max_discovery_end_date"),
        (
            json!({"include_ids":[70835],"exclude_field_groups":["ohlcv"]}),
            "field group",
        ),
        (json!({"exclude_ids":[70825,70835]}), "at least one"),
        (
            json!({"field_group_quotas":{"ohlcv":{"min":2}}}),
            "max_factors",
        ),
    ] {
        let mut filters = spec(extra);
        if filters.get("max_factors").is_none() {
            filters["max_factors"] = json!(1);
        }
        f.reject(json!({"name":"invalid","spec":filters}), field)
            .await;
    }
    let mut errors = Vec::new();
    for id in [70840, 99999] {
        let msg = f
            .reject(
                json!({"name":"hidden","spec":spec(json!({"max_factors":1,"include_ids":[id]}))}),
                "include_ids",
            )
            .await;
        errors.push(msg.replace(&id.to_string(), "#"));
    }
    assert_eq!(errors[0], errors[1]);
    for filters in [
        json!({"max_factors":1}),
        json!({"max_factors":1,"field_group_quotas":{}}),
        json!({"max_factors":1,"field_group_quotas":{"ohlcv":{"max":2}}}),
    ] {
        f.reject(
            json!({"name":"manual-over","factor_ids":[70835,70825,70835],"spec":filters}),
            "max_factors",
        )
        .await;
    }
    let saved = f
        .ready(
            json!({"name":"manual","factor_ids":[70835,70835],"spec":{"max_factors":1}}),
            &[70835],
        )
        .await;
    assert_eq!(saved["factor_count"], 1);
    f.reopen(&[saved]);
}

#[tokio::test]
async fn derived_sets_rank_after_membership_filters_and_before_cap() {
    let f = Fixture::new();
    let other = f
        .ready(
            json!({"name":"other","factor_ids":[70835,70831]}),
            &[70831, 70835],
        )
        .await;
    let mut saved = Vec::new();
    for (op, want) in [("union", 70831), ("intersect", 70835), ("subtract", 70825)] {
        let filters = json!({"parent_set_id":1,"secondary_set_id":other["id"],"combine_op":op,"max_factors":1});
        let set = f.ready(json!({"name":op,"spec":filters}), &[want]).await;
        assert_eq!(set["parent_set_id"], 1);
        saved.push(set);
    }
    for kind in ["manual", "model_prune", "seed_import", "derived"] {
        let filters = spec(json!({"exclude_ids":[70825],"max_factors":1}));
        let set = f
            .ready(
                json!({"name":kind,"source_kind":kind,"spec":filters}),
                &[70835],
            )
            .await;
        assert_eq!(set["source_kind"], kind);
    }
    // Missing IR sorts after measured values even for a lower ID. Missing required metrics fail screening.
    for (name, extra) in [("missing", json!({})), ("required", json!({"min_ir":1}))] {
        let mut filters = extra;
        filters["max_factors"] = json!(1);
        filters["sort_by"] = json!("ir");
        let set = f.ready(json!({"name":name,"spec":filters}), &[70835]).await;
        assert_eq!(set["items"][0]["ir"], 2.0);
    }
    f.reopen(&saved);
}

#[tokio::test]
async fn correlation_builds_freeze_candidates_without_applying_the_static_cap() {
    let f = Fixture::new();
    for (name, extra) in [
        ("plain", json!({})),
        ("exact", json!({"exact_orthogonal":true})),
        ("quota", json!({"field_group_quotas":{"ohlcv":{"max":1}}})),
    ] {
        let mut filters = spec(extra);
        filters["max_factors"] = json!(1);
        filters["max_abs_rank_corr"] = json!(0.7);
        let created = f
            .store
            .create_study_factor_set(
                Some("26"),
                &serde_json::from_value(json!({"name":name,"spec":filters})).unwrap(),
            )
            .unwrap();
        assert_eq!(created.set.factor_count, 0);
        let plan = f
            .store
            .prepare_factor_set_build(created.set.build_task_id.unwrap())
            .unwrap();
        assert_eq!(
            plan.candidates
                .iter()
                .map(|c| c.factor_id)
                .collect::<Vec<_>>(),
            [70825, 70835]
        );
    }
}
